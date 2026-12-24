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
