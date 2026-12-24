<?php

declare(strict_types=1);

namespace Flux\Tests\Integration;

use PHPUnit\Framework\Attributes\Group;

/** 03-delivery.md §2.3: pedir solo lo que cabe, y reabrir lo que se interrumpe diciéndolo. */
#[Group('integration')]
final class CorreccionesPullTest extends CorreccionesTestCase
{
    private const SUBJECT = 'pedidos.pedido.v1.creado';
    private const DURABLE = 'facturacion-api__pedidos_pedido_v1_creado';

    private function info(): array
    {
        return $this->ops->api('$JS.API.CONSUMER.INFO.EVT_PEDIDOS.' . self::DURABLE);
    }

    /** Mientras el handler corre, el broker no ha entregado nada más: nada espera turno con `ack_wait` en marcha. */
    public function testNoSeTieneEnLaManoMasQueLoQueSeProcesa(): void
    {
        $bus = $this->bus('facturacion-api');
        $vistos = [];
        $bus->subscribe(self::SUBJECT, function () use (&$vistos): void {
            // `num_ack_pending` no sirve: el ACK anterior va por otra conexión y puede no haber llegado aún.
            $vistos[] = $this->info()['num_pending'];
        });
        for ($i = 0; $i < 3; $i++) {
            $bus->publish(self::SUBJECT, ['i' => $i]);
        }
        $bus->run(maxMessages: 3, maxSeconds: 10, idleTimeoutMs: 500);

        self::assertSame([2, 1, 0], $vistos);
    }

    public function testUnDurableBorradoSeReabreAvisando(): void
    {
        $bus = $this->bus('facturacion-api');
        $vistos = [];
        $bus->subscribe(self::SUBJECT, function ($e) use (&$vistos): void {
            $vistos[] = $e->data['i'];
        });
        $bus->publish(self::SUBJECT, ['i' => 1]);
        $bus->run(maxMessages: 1, maxSeconds: 10, idleTimeoutMs: 500);
        $config = $this->info()['config'];

        $this->ops->api('$JS.API.CONSUMER.DELETE.EVT_PEDIDOS.' . self::DURABLE);
        $bus->run(maxSeconds: 1.5, idleTimeoutMs: 300);
        self::assertTrue($this->logger->contains('se borró', 'warning'), implode(' | ', $this->logger->messages()));
        self::assertTrue($this->logger->contains('no se pudo reabrir', 'warning'));
        self::assertLessThan(10, count($this->logger->messages()), 'con espera creciente y sin inundar el log');

        $this->ops->api('$JS.API.CONSUMER.CREATE.EVT_PEDIDOS.' . self::DURABLE, ['stream_name' => 'EVT_PEDIDOS', 'config' => $config]);
        $bus->publish(self::SUBJECT, ['i' => 2]);
        $bus->run(maxMessages: 2, maxSeconds: 10, idleTimeoutMs: 300);
        self::assertTrue($this->logger->contains('reabierto', 'warning'));
        self::assertSame(2, end($vistos));
    }

    public function testUnDurableRecreadoConOtroFiltroNoSeConsume(): void
    {
        $bus = $this->bus('facturacion-api');
        $vistos = 0;
        $bus->subscribe(self::SUBJECT, function () use (&$vistos): void {
            $vistos++;
        });
        // Una entrega previa: la secuencia del consumidor que no crece es lo que delata al recreado.
        $bus->publish(self::SUBJECT, ['i' => 0]);
        $bus->run(maxMessages: 1, maxSeconds: 10, idleTimeoutMs: 300);
        $config = $this->info()['config'];
        $this->ops->api('$JS.API.CONSUMER.DELETE.EVT_PEDIDOS.' . self::DURABLE);
        $this->ops->api('$JS.API.CONSUMER.CREATE.EVT_PEDIDOS.' . self::DURABLE, [
            'stream_name' => 'EVT_PEDIDOS',
            'config' => ['filter_subject' => 'pedidos.pedido.v1.cancelado'] + $config,
        ]);
        $bus->run(maxSeconds: 0.5, idleTimeoutMs: 300);
        $bus->publish('pedidos.pedido.v1.cancelado', ['x' => 1]);
        $bus->run(maxSeconds: 1.5, idleTimeoutMs: 300);

        self::assertSame(1, $vistos, implode(' | ', $this->logger->messages()));
    }

    /** A-285: un pull sin respuesta se da por perdido pronto, aunque `idleTimeoutMs` sea grande. Se mira en el cable. */
    public function testNingunPullDuraMasDeCincoSegundos(): void
    {
        $bus = $this->bus('facturacion-api');
        $bus->subscribe(self::SUBJECT, static function (): void {});
        $cable = $this->ops->connection();
        $sid = $cable->subscribe('$JS.API.CONSUMER.MSG.NEXT.>');
        $cable->flush();

        $bus->run(maxSeconds: 1, idleTimeoutMs: 11_000);

        $expires = [];
        while (($m = $cable->nextMessage($sid, 200)) !== null) {
            $expires[] = json_decode($m->payload, true)['expires'] / 1e9;
        }
        self::assertGreaterThanOrEqual(3, count($expires), 'se vuelve a pedir: ' . json_encode($expires));
        self::assertLessThanOrEqual(5.0, max($expires), json_encode($expires));
    }

    /** A-274: lo que ya viajaba hacia una copia cuando su pull venció lo toma otra YA, no a los 30 s de `ack_wait`. */
    public function testLoQueLlegaTardeSeDevuelve(): void
    {
        $productor = $this->bus('pedidos-api');
        $s = stream_socket_server('tcp://127.0.0.1:0');
        $puerto = (int) parse_url('tcp://' . stream_socket_get_name($s, false), PHP_URL_PORT);
        fclose($s);
        $proxy = ChildProcess::start('tcp-proxy.php', [
            'listen' => $puerto, 'target' => (int) parse_url(self::$broker->servers()[0], PHP_URL_PORT), 'delayMs' => 700,
        ]);
        $proxy->waitLine('ready');
        try {
            $lenta = $this->bus('facturacion-api', ['servers' => ["nats://127.0.0.1:{$puerto}"]]);
            $vistos = 0;
            $lenta->subscribe(self::SUBJECT, function () use (&$vistos): void {
                $vistos++;
            });
            $productor->publish(self::SUBJECT, ['i' => 1]);
            // El pull se da por terminado a los 550 ms; el mensaje llega a los 700.
            $lenta->run(maxSeconds: 0.2, idleTimeoutMs: 300);

            self::assertSame(0, $vistos);
            self::assertCount(1, $this->ops->fetch('EVT_PEDIDOS', self::DURABLE, 1, 2_000), 'se quedó retenido');
        } finally {
            $proxy->kill();
        }
    }

    /** Un durable que entrega MÁS de lo pedido —varios filtros, o ninguno— no se consume: su handler vería eventos ajenos. */
    #[\PHPUnit\Framework\Attributes\DataProvider('filtrosDeMas')]
    public function testUnDurableQueEntregaDeMasSeRechaza(array $filtro): void
    {
        $this->crearStream('EVT_PEDIDOS', ['pedidos.>']);
        $r = $this->ops->api('$JS.API.CONSUMER.DURABLE.CREATE.EVT_PEDIDOS.' . self::DURABLE, ['stream_name' => 'EVT_PEDIDOS', 'config' => $filtro + [
            'durable_name' => self::DURABLE, 'ack_policy' => 'explicit', 'ack_wait' => 30_000_000_000, 'max_deliver' => 6, 'max_ack_pending' => 256,
            'backoff' => array_map(\Flux\Protocol::nanos(...), \Flux\Protocol::BACKOFF_MS),
        ]]);
        self::assertArrayNotHasKey('error', $r, (string) json_encode($r));
        try {
            $this->bus('facturacion-api')->subscribe(self::SUBJECT, static function (): void {});
            self::fail('aceptó un durable que entrega eventos ajenos');
        } catch (\Flux\ConsumerConfigMismatchException $e) {
            self::assertSame(['filter_subject'], array_column($e->differences, 'field'));
        }
    }

    /** @return iterable<string, array{array<string,mixed>}> */
    public static function filtrosDeMas(): iterable
    {
        yield 'dos filtros' => [['filter_subjects' => [self::SUBJECT, 'pedidos.pedido.v1.cancelado']]];
        yield 'sin filtro' => [[]];
    }
}
