<?php

declare(strict_types=1);

namespace Flux\Tests\Integration;

use Flux\FluxBus;
use Flux\PublishError;
use PHPUnit\Framework\Attributes\Group;

/** 03-delivery.md §2.5 y §6: publicar dice la verdad, parar no deja nada colgado y «conectado» es ahora. */
#[Group('integration')]
final class CorreccionesConexionTest extends CorreccionesTestCase
{
    private const SUBJECT = 'pedidos.pedido.v1.creado';

    private ?ChildProcess $proxy = null;
    private int $puerto = 0;

    protected function tearDown(): void
    {
        parent::tearDown();
        $this->proxy?->kill();
    }

    private function proxy(int $drop = 0): void
    {
        if ($this->puerto === 0) {
            $s = stream_socket_server('tcp://127.0.0.1:0');
            $this->puerto = (int) parse_url('tcp://' . stream_socket_get_name($s, false), PHP_URL_PORT);
            fclose($s);
        }
        $this->proxy = ChildProcess::start('tcp-proxy.php', [
            'listen' => $this->puerto,
            'target' => (int) parse_url(self::$broker->servers()[0], PHP_URL_PORT),
            'drop' => $drop,
        ]);
        $this->proxy->waitLine('ready');
    }

    private function caer(): void
    {
        $this->proxy?->kill();
        usleep(200_000);
    }

    private function porProxy(array $extra = []): FluxBus
    {
        return $this->bus('pedidos-api', $extra + ['servers' => ["nats://127.0.0.1:{$this->puerto}"]]);
    }

    public function testSinConexionFallaYNoSePublicaDespues(): void
    {
        $this->proxy();
        $bus = $this->porProxy();
        $bus->publish(self::SUBJECT, ['i' => 1]);
        $this->caer();

        $t0 = microtime(true);
        try {
            $bus->publish(self::SUBJECT, ['i' => 2]);
            self::fail('publicó sin conexión');
        } catch (PublishError $e) {
            self::assertSame('NOT_CONNECTED', $e->errorCode);
        }
        self::assertEqualsWithDelta(5.5, microtime(true) - $t0, 2.0);
        self::assertFalse($bus->isConnected());

        $this->proxy();
        $bus->publish(self::SUBJECT, ['i' => 3]);
        self::assertTrue($bus->isConnected());
        self::assertSame(2, $this->mensajes('EVT_PEDIDOS'), 'el que falló no aparece al volver');
    }

    public function testLaCaidaYLaVueltaSeVen(): void
    {
        $this->proxy();
        $metrics = new \Flux\Metrics\InMemoryMetrics();
        $bus = $this->porProxy(['metrics' => $metrics]);
        $estado = static fn (): ?float => $metrics->gauge('flux_connection_state');
        self::assertSame([1.0, true], [$estado(), $bus->isConnected()]);
        $this->caer();
        self::assertFalse($bus->isConnected());
        self::assertSame(2.0, $estado());
        self::assertTrue($this->logger->contains('se cayó la conexión', 'warning'));
        $this->proxy();
        $bus->publish(self::SUBJECT, ['i' => 1]);
        self::assertSame([1.0, true], [$estado(), $bus->isConnected()]);
        self::assertTrue($this->logger->contains('recuperada', 'warning'));
        $bus->close();
        self::assertSame(0.0, $estado());
    }

    public function testUnAcusePerdidoSeRepiteConElMismoId(): void
    {
        $this->crearStream('EVT_PEDIDOS', ['pedidos.>']);
        $this->proxy(drop: 1);
        $bus = $this->porProxy(['createStreams' => false]);

        $evento = $bus->publish(self::SUBJECT, ['i' => 1]);

        $this->proxy->waitLine('dropped', 1);
        self::assertTrue($this->logger->contains('se repite', 'warning'));
        self::assertSame(1, $this->mensajes('EVT_PEDIDOS'));
        self::assertStringContainsString($evento->id, $this->guardado('EVT_PEDIDOS', 1)['headers']);
    }

    public function testSiElServicioSeCierraSinAcuseEsUnknown(): void
    {
        $this->crearStream('EVT_PEDIDOS', ['pedidos.>']);
        $this->proxy(drop: 99);
        $bus = $this->porProxy(['createStreams' => false]);
        $error = null;
        $bus->subscribe('pedidos.pedido.v1.cancelado', function () use ($bus, &$error): void {
            $bus->close();
            try {
                $bus->publish(self::SUBJECT, ['i' => 1]);
            } catch (PublishError $e) {
                $error = $e->errorCode;
            }
        });
        $this->ops->publish('pedidos.pedido.v1.cancelado', \Flux\Envelope::encode($this->modelo('pedidos.pedido.v1.cancelado')));
        $bus->run(maxSeconds: 30, idleTimeoutMs: 300);

        self::assertSame('PUBLISH_UNKNOWN', $error);
        self::assertSame(3, $this->mensajes('EVT_PEDIDOS'), 'sí estaba guardado: modelo, su copia cruda y el dudoso');
    }

    /** Un evento bien formado, sacado de una publicación real. */
    private function modelo(string $subject): \Flux\FluxEvent
    {
        return $this->bus('tienda-web', ['createStreams' => false])->publish($subject, ['x' => 1]);
    }

    public function testCerrarDesdeElHandlerTerminaYConfirmaAntes(): void
    {
        $bus = $this->bus('facturacion-api');
        $hechos = 0;
        $bus->subscribe(self::SUBJECT, function () use ($bus, &$hechos): void {
            $bus->close();
            self::assertTrue($bus->isConnected(), 'todavía no se ha cerrado: el handler está en curso');
            $hechos++;
        });
        $bus->publish(self::SUBJECT, ['i' => 1]);
        $bus->publish(self::SUBJECT, ['i' => 2]);
        $bus->run(maxSeconds: 10, idleTimeoutMs: 500);

        self::assertSame(1, $hechos);
        self::assertFalse($bus->isConnected());
        $info = $this->ops->api('$JS.API.CONSUMER.INFO.EVT_PEDIDOS.facturacion-api__pedidos_pedido_v1_creado');
        self::assertSame([0, 1], [$info['num_ack_pending'], $info['num_pending']], 'el primero confirmado y el segundo sin pedir');
    }

    /** La parada llega con un pull en marcha: lo que entregue ese pull se devuelve y otra copia lo tiene en el acto. */
    public function testLoPedidoYSinEmpezarSeDevuelve(): void
    {
        $bus = $this->bus('facturacion-api');
        $parar = false;
        $vistos = 0;
        $bus->subscribe(self::SUBJECT, function () use (&$vistos): void {
            $vistos++;
        });
        $bus->publish(self::SUBJECT, ['i' => 1]);
        $llamadas = 0;
        $bus->run(shouldStop: function () use (&$llamadas): bool {
            return ++$llamadas > 1;
        }, idleTimeoutMs: 500);

        self::assertSame(0, $vistos);
        $copia = $this->bus('facturacion-api');
        $copia->subscribe(self::SUBJECT, function () use (&$vistos): void {
            $vistos++;
        });
        $copia->run(maxMessages: 1, maxSeconds: 5, idleTimeoutMs: 500);
        self::assertSame(1, $vistos, 'sin esperar los 30 s de ack_wait');
    }

    public function testCerrarConElBrokerCaidoTermina(): void
    {
        $this->proxy();
        $bus = $this->porProxy();
        $bus->subscribe(self::SUBJECT, static function (): void {});
        $this->caer();

        $t0 = microtime(true);
        $bus->close();
        self::assertLessThan(3, microtime(true) - $t0);
        self::assertFalse($bus->isConnected());
    }
}
