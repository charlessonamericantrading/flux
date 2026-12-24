<?php

declare(strict_types=1);

namespace Flux\Tests\Integration;

use Flux\Metrics\InMemoryMetrics;
use Flux\Signing\Keys;
use Flux\Signing\SigningKeyException;
use Flux\Signing\SigningOptions;
use Flux\Signing\VerificationMode;
use PHPUnit\Framework\Attributes\Group;

#[Group('integration')]
final class CorreccionesFirmaTest extends CorreccionesTestCase
{
    public function testConnectConLaClaveDeOtroServicioNoLlegaADialar(): void
    {
        $par = Keys::generateKeyPair();
        $t0 = microtime(true);
        try {
            // Un puerto donde no escucha nadie: si dialara, esperaría al broker y fallaría con otra cosa.
            $this->bus('pagos-api', [
                'servers' => 'nats://127.0.0.1:1',
                'waitForBrokerMs' => 3_000,
                'signing' => new SigningOptions(privateKey: $par['privateKeyPem'], keyId: 'pedidos-api-1'),
            ]);
            self::fail('no lanzó');
        } catch (SigningKeyException $e) {
            self::assertLessThan(1.0, microtime(true) - $t0);
        }
    }

    /** A-296: lo firmó otro lenguaje, que escribe `2.0`. PHP lo reescribía como `2`: firma inválida y otros bytes en la DLQ. */
    public function testUnEventoFirmadoPorOtroLenguajeSeVerificaYLlegaALaDlqConLosMismosBytes(): void
    {
        $this->crearStream('EVT_PEDIDOS', ['pedidos.>']);
        $this->crearStream('DLQ_PEDIDOS', ['dlq.pedidos.>']);
        $par = Keys::generateKeyPair();
        $data = '{"pesoKg":2.0,"b":1,"10":1E5,"largo":12345678901234567890}';
        $firmado = static function (int $n, string $enviado) use ($par, $data): string {
            $sobre = '{"specversion":"1.0","id":"019f0000-0000-7000-8000-00000000000' . $n . '","source":"/produccion/pedidos-api",'
                . '"type":"com.flux.pedidos.pedido.creado.v1","time":"2026-08-20T10:25:39.412Z","datacontenttype":"application/json",'
                . '"dataschema":"https://schemas.internal/pedidos/pedido/creado/1.0.0.json","correlationid":"c","tenantid":"system",'
                . '"producerversion":"1.0.0","dataclassification":"internal","signkeyid":"pedidos-api-1"';
            $firma = sodium_crypto_sign_detached($sobre . ',"data":' . $data . '}', Keys::secretKeyFromSeed(Keys::privateKeySeed($par['privateKeyPem'])));

            return $sobre . ',"signature":"' . rtrim(strtr(base64_encode($firma), '+/', '-_'), '=') . '","data":' . $enviado . '}';
        };

        $metricas = new InMemoryMetrics();
        $bus = $this->bus('facturacion-api', [
            'metrics' => $metricas,
            'signing' => new SigningOptions(publicKeys: ['pedidos-api-1' => $par['publicKeyPem']], verify: VerificationMode::Require),
        ]);
        $bus->subscribe('pedidos.pedido.v1.creado', static function (): void {
            throw new \Flux\PermanentError('no', 'DEL_HANDLER');
        });
        $this->ops->publish('pedidos.pedido.v1.creado', $firmado(1, $data));
        $this->ops->publish('pedidos.pedido.v1.creado', $firmado(2, str_replace('2.0', '2', $data)));
        $bus->run(maxMessages: 2, maxSeconds: 10, idleTimeoutMs: 500);

        $texto = $metricas->render();
        self::assertStringContainsString('code="DEL_HANDLER"', $texto);
        self::assertStringContainsString('code="INVALID_SIGNATURE"', $texto);
        $crudo = (string) base64_decode($this->ops->api('$JS.API.STREAM.MSG.GET.DLQ_PEDIDOS', ['seq' => 1])['message']['data']);
        self::assertSame($firmado(1, $data), preg_replace('/"dlqreason".*?"dlqtime":"[^"]*",/', '', $crudo), 'sin las dlq*, el original byte a byte');
    }

    /** Un dueño firma con la clave de OTRO: `signkeyid` de `pedidos-api` en un `source` de `crm-api`. */
    public function testEnEstadoLaClaveAjenaEsSigningKeyMismatchYCuentaUnaVez(): void
    {
        $this->crearStream('STATE_CLIENTES', ['state.clientes.>'], ['max_msgs_per_subject' => 1]);
        $this->crearStream('DLQ_CLIENTES', ['dlq.clientes.>', 'dlq.state.clientes.>']);

        $par = Keys::generateKeyPair();
        $firmante = \Flux\Signing\Signer::fromOptions(new SigningOptions(privateKey: $par['privateKeyPem'], keyId: 'pedidos-api-1'));
        $limpio = $this->bus('crm-api', ['tenantId' => 'acme']);
        $limpio->state->put('clientes.cliente.v1', 'cli-1', ['clienteId' => 'cli-1', 'aggregateVersion' => 1]);
        // Se vuelve a escribir el mismo sobre, firmado a bajo nivel: es lo que haría quien tiene una clave válida ajena.
        $m = $this->guardado('STATE_CLIENTES', 1);
        $evento = \Flux\Envelope::parse((string) json_encode($m['data']));
        $this->ops->publish($m['subject'], \Flux\Envelope::serialize($firmante->sign($evento)));

        foreach ([VerificationMode::Warn, VerificationMode::Require] as $i => $modo) {
            $metricas = new InMemoryMetrics();
            $lector = $this->bus("tienda-{$i}", [
                'tenantId' => 'acme',
                'metrics' => $metricas,
                'signing' => new SigningOptions(publicKeys: ['pedidos-api-1' => $par['publicKeyPem']], verify: $modo),
            ]);
            $vistos = 0;
            $lector->state->watch('clientes.cliente.v1', function () use (&$vistos): void {
                $vistos++;
            });
            $lector->run(maxSeconds: 3, stopWhenIdle: true, idleTimeoutMs: 500);

            $texto = $metricas->render();
            self::assertStringContainsString('outcome="invalid_signature"} 1', $texto, $modo->name);
            self::assertStringNotContainsString('outcome="ok"', $texto, 'cada entrada cuenta UNA vez');
            self::assertStringNotContainsString('outcome="poison"', $texto);
            self::assertSame($modo === VerificationMode::Warn ? 1 : 0, $vistos);
            if ($modo === VerificationMode::Require) {
                $muerto = $this->guardado('DLQ_CLIENTES', 1);
                // La entrada de estado lleva la revisión en su `Nats-Msg-Id`.
                self::assertMatchesRegularExpression('/Nats-Msg-Id: dlq-\S+-tienda-1__state_clientes_cliente_v1__acme-2\b/', $muerto['headers']);
                self::assertStringNotContainsString('Nats-TTL', $muerto['headers']);
                self::assertStringContainsString('code="SIGNING_KEY_MISMATCH"', $texto);
            }
        }
    }
}
