<?php

declare(strict_types=1);

namespace Flux\Tests\Integration;

use Flux\PermanentError;
use PHPUnit\Framework\Attributes\Group;

/** 04-errors.md §3.1: la DLQ no pierde nada. */
#[Group('integration')]
final class CorreccionesDlqTest extends CorreccionesTestCase
{
    private const SUBJECT = 'pedidos.pedido.v1.creado';
    private const DURABLE = 'facturacion-api__pedidos_pedido_v1_creado';

    private static function rechaza(): \Closure
    {
        return static function (): void {
            throw new PermanentError('no', 'NO');
        };
    }

    /** Recrea la DLQ al segundo aviso: PHP es un proceso, y el log es lo que se ejecuta entre dos intentos. */
    private function recrearLaDlqAlFallar(): HookLogger
    {
        return new HookLogger(function (string $m): void {
            if (str_contains($m, 'no se pudo publicar en la DLQ')) {
                $this->crearStream('DLQ_PEDIDOS', ['dlq.pedidos.>']);
            }
        });
    }

    private function sinConfirmar(): int
    {
        return (int) $this->ops->api('$JS.API.CONSUMER.INFO.EVT_PEDIDOS.' . self::DURABLE)['num_ack_pending'];
    }

    public function testLaUltimaEntregaInsisteHastaGuardarlo(): void
    {
        $log = $this->recrearLaDlqAlFallar();
        $bus = $this->bus('facturacion-api', ['logger' => $log]);
        $bus->subscribe(self::SUBJECT, self::rechaza());
        $evento = $bus->publish(self::SUBJECT, ['x' => 1]);
        // Cinco entregas gastadas a mano (un `nak` sin espera reentrega al momento): la siguiente es la sexta.
        $pull = $this->ops;
        for ($i = 0; $i < 5; $i++) {
            $m = $pull->fetch('EVT_PEDIDOS', self::DURABLE, 1, 2_000);
            self::assertCount(1, $m);
            $pull->respond((string) $m[0]->replyTo, '-NAK');
        }
        $this->ops->api('$JS.API.STREAM.DELETE.DLQ_PEDIDOS');

        $bus->run(maxMessages: 1, maxSeconds: 20, idleTimeoutMs: 500);

        self::assertSame(1, $this->mensajes('DLQ_PEDIDOS'));
        $muerto = $this->guardado('DLQ_PEDIDOS', 1);
        self::assertSame(6, $muerto['data']['dlqattempts']);
        self::assertStringContainsString('Nats-Msg-Id: dlq-' . $evento->id . '-' . self::DURABLE . '-1', $muerto['headers']);
        self::assertTrue($log->contains('Es la ÚLTIMA entrega', 'error'));
        self::assertFalse($log->contains('se reentregará'), 'en la última no se promete lo que no va a pasar');
        self::assertSame(0, $this->sinConfirmar());
    }

    public function testEnUnaEntregaQueNoEsLaUltimaTambienReintentaYDiceQueSeReentrega(): void
    {
        $log = $this->recrearLaDlqAlFallar();
        $bus = $this->bus('facturacion-api', ['logger' => $log]);
        $bus->subscribe(self::SUBJECT, self::rechaza());
        $bus->publish(self::SUBJECT, ['x' => 1]);
        $this->ops->api('$JS.API.STREAM.DELETE.DLQ_PEDIDOS');

        $bus->run(maxMessages: 1, maxSeconds: 20, idleTimeoutMs: 500);

        self::assertSame(1, $this->mensajes('DLQ_PEDIDOS'));
        self::assertTrue($log->contains('se reentregará', 'error'));
    }

    public function testLaParadaCortaLaInsistencia(): void
    {
        $parar = false;
        $log = new HookLogger(function (string $m) use (&$parar): void {
            $parar = $parar || str_contains($m, 'no se pudo publicar en la DLQ');
        });
        $bus = $this->bus('facturacion-api', ['logger' => $log]);
        $bus->subscribe(self::SUBJECT, self::rechaza());
        $bus->publish(self::SUBJECT, ['x' => 1]);
        $this->ops->api('$JS.API.STREAM.DELETE.DLQ_PEDIDOS');

        $t0 = microtime(true);
        $bus->run(shouldStop: function () use (&$parar): bool {
            return $parar;
        }, maxSeconds: 30, idleTimeoutMs: 500);

        self::assertLessThan(5, microtime(true) - $t0);
        self::assertSame(1, $this->sinConfirmar(), 'sin guardar no hay term');
    }

    public function testElCodigoDelUsuarioQueLanzaNoDecideQuePasaConElEvento(): void
    {
        $lanza = static function (): never {
            throw new \RuntimeException('roto');
        };
        $rotas = new class () implements \Flux\Metrics\MetricsSink, \Flux\Metrics\StateRpcMetrics {
            use MetricasRotas;
        };
        $this->crearStream('STATE_CLIENTES', ['state.clientes.>'], ['max_msgs_per_subject' => 1]);
        $this->crearStream('DLQ_CLIENTES', ['dlq.clientes.>', 'dlq.state.clientes.>']);
        $this->bus('crm-api', ['tenantId' => 'acme', 'metrics' => $rotas])
            ->state->put('clientes.cliente.v1', 'cli-1', ['aggregateVersion' => 1]);
        $bus = $this->bus('facturacion-api', [
            'tenantId' => 'acme',
            'metrics' => $rotas,
            'onPoison' => $lanza,
            'onDlq' => $lanza,
            'classifier' => new \Flux\ClassifierOptions(unknownErrorPolicy: 'permanent', rules: [$lanza]),
        ]);
        $veces = [];
        $bus->subscribe(self::SUBJECT, static function (\Flux\FluxEvent $e) use (&$veces): void {
            $caso = $e->data['caso'];
            $veces[$caso] = ($veces[$caso] ?? 0) + 1;
            match (true) {
                $caso === 'permanente' => throw new PermanentError('no'),
                $caso === 'desconocido' => throw new \LogicException('sin código'),
                $caso === 'reintento' && $veces[$caso] === 1 => throw new \Flux\RetryableError('ocupado', retryAfterMs: 500),
                default => null,
            };
        });
        $bus->state->watch('clientes.cliente.v1', self::rechaza());
        foreach (['bien', 'permanente', 'desconocido', 'reintento'] as $caso) {
            $bus->publish(self::SUBJECT, ['caso' => $caso]); // una métrica rota no hace fallar a la publicación
        }
        $this->ops->publish(self::SUBJECT, 'esto no es un evento', []);

        $bus->run(maxMessages: 7, maxSeconds: 20, idleTimeoutMs: 300);

        ksort($veces);
        self::assertSame(['bien' => 1, 'desconocido' => 1, 'permanente' => 1, 'reintento' => 2], $veces);
        self::assertSame(3, $this->mensajes('DLQ_PEDIDOS'));
        self::assertSame(1, $this->mensajes('DLQ_CLIENTES'));
        self::assertSame(0, (int) $this->ops->api('$JS.API.CONSUMER.INFO.EVT_PEDIDOS.' . self::DURABLE . '__acme')['num_ack_pending']);
        self::assertTrue($this->logger->contains('la regla 0 del clasificador lanzó', 'error'));
    }

    public function testFueraDeLaUltimaSeRindeALosQuinceSegundos(): void
    {
        $t0 = microtime(true);
        $guardado = \Flux\DlqStore::store(
            static function (): void {
                throw new \RuntimeException('no');
            },
            static function (): void {},
            static fn (): bool => false,
            1,
            'algo',
            null,
        );
        self::assertFalse($guardado);
        self::assertEqualsWithDelta(17.5, microtime(true) - $t0, 2.6);
    }

    /** De otro productor: cabe en el stream y no con las extensiones `dlq*`. */
    public function testUnEventoQueNoCabeEnLaDlqSeGuardaSinSuData(): void
    {
        $bus = $this->bus('facturacion-api');
        $bus->subscribe(self::SUBJECT, self::rechaza());
        $modelo = $bus->publish(self::SUBJECT, ['x' => '']);
        $grande = $modelo->withData(['x' => str_repeat('a', 1_047_900)]);
        $this->ops->publish(self::SUBJECT, \Flux\Envelope::encode($grande));

        $bus->run(maxMessages: 2, maxSeconds: 20, idleTimeoutMs: 500);

        $muerto = $this->guardado('DLQ_PEDIDOS', 2)['data'];
        self::assertSame(['omitido' => 'data', 'stream' => 'EVT_PEDIDOS', 'seq' => 2, 'bytes' => 1_047_908], $muerto['data']);
        self::assertSame('data', array_key_last($muerto), '`data` sigue siendo el último');
        self::assertSame(0, $this->sinConfirmar());
    }

    /** A-278: las cabeceras cuentan en `max_payload`, así que una copia de 1 MiB justo no entra nunca. */
    public function testUnaCopiaDeUnMibJustoSeGuardaSinSuData(): void
    {
        $bus = $this->bus('facturacion-api');
        $bus->subscribe(self::SUBJECT, self::rechaza());
        $modelo = $bus->publish(self::SUBJECT, ['x' => '']);
        $bus->run(maxMessages: 1, maxSeconds: 10, idleTimeoutMs: 500);
        $sinRelleno = strlen((string) base64_decode($this->ops->api('$JS.API.STREAM.MSG.GET.DLQ_PEDIDOS', ['seq' => 1])['message']['data']));

        $justo = $modelo->withData(['x' => str_repeat('a', 1_048_576 - $sinRelleno)]);
        // Otro `id` de la misma longitud: si no, la copia se descarta por duplicada.
        $bytes = str_replace($modelo->id, strrev($modelo->id), \Flux\Envelope::encode($justo));
        $this->ops->publish(self::SUBJECT, $bytes);
        $bus->run(maxMessages: 1, maxSeconds: 20, idleTimeoutMs: 500);

        self::assertSame('data', $this->guardado('DLQ_PEDIDOS', 2)['data']['data']['omitido'] ?? null);
        self::assertSame(0, $this->sinConfirmar());
    }
}
