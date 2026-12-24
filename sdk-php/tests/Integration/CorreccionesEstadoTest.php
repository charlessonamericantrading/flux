<?php

declare(strict_types=1);

namespace Flux\Tests\Integration;

use Flux\FluxBus;
use PHPUnit\Framework\Attributes\Group;

/** 10-state.md §5.2 y §5.5: cada copia con su réplica, y `onSynced` aunque termine otra. */
#[Group('integration')]
final class CorreccionesEstadoTest extends CorreccionesTestCase
{
    private const C = 'clientes.cliente.v1';
    private const DURABLE = 'tienda-web__state_clientes_cliente_v1__acme';

    protected function setUp(): void
    {
        parent::setUp();
        $this->crearStream('STATE_CLIENTES', ['state.clientes.>'], ['max_msgs_per_subject' => 1]);
        $this->crearStream('DLQ_CLIENTES', ['dlq.clientes.>', 'dlq.state.clientes.>']);
        $crm = $this->bus('crm-api', ['tenantId' => 'acme']);
        foreach (['a', 'b', 'c'] as $k) {
            $crm->state->put(self::C, "cli-{$k}", ['aggregateVersion' => 1]);
        }
    }

    private function web(): FluxBus
    {
        return $this->bus('tienda-web', ['tenantId' => 'acme']);
    }

    public function testCadaReplicaRecibeLaFotoEntera(): void
    {
        $vistas = [0 => 0, 1 => 0];
        foreach ([0, 1] as $n) {
            $bus = $this->web();
            $w = $bus->state->watch(self::C, function () use (&$vistas, $n): void {
                $vistas[$n]++;
            }, replica: $n);
            self::assertSame(self::DURABLE . "__R{$n}", $w->durable);
            $bus->run(maxMessages: 3, maxSeconds: 10, idleTimeoutMs: 300);
        }
        self::assertSame([0 => 3, 1 => 3], $vistas);
    }

    public function testUnaReplicaFueraDeRangoEsUnErrorDeConfiguracion(): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->web()->state->watch(self::C, static function (): void {}, replica: 1000);
    }

    public function testOnSyncedSeDisparaCuandoTerminaLaOtraCopia(): void
    {
        $primera = $this->web();
        $primera->state->watch(self::C, static function (): void {});
        // La otra copia tiene las tres en la mano y aún no las ha confirmado.
        $enVuelo = $this->ops->fetch('STATE_CLIENTES', self::DURABLE, 3, 2_000);
        self::assertCount(3, $enVuelo);

        $segunda = $this->web();
        $listo = false;
        $segunda->state->watch(self::C, static function (): void {}, onSynced: function () use (&$listo): void {
            $listo = true;
        });
        $segunda->run(maxSeconds: 3, idleTimeoutMs: 300);
        self::assertFalse($listo, 'con entregas sin confirmar no está al día');

        foreach ($enVuelo as $m) {
            $this->ops->respond((string) $m->replyTo, '+ACK');
        }
        $segunda->run(maxSeconds: 3, idleTimeoutMs: 300);
        self::assertTrue($listo);
    }

    public function testUnAckQueNoSaleNoConvierteUnExitoEnFallo(): void
    {
        $opciones = new \Flux\ConnectOptions(
            service: 'tienda-web', environment: 'test', version: '1.0.0', tenantId: 'acme', schemaBaseUrl: 'https://schemas.internal',
            servers: self::$broker->servers(), logger: $this->logger, pendingPollMs: 0,
        );
        $hook = new HookedStateTransport(\Flux\Transport\SocketTransport::connect($opciones));
        $hook->loseConfirm = true;
        $bus = FluxBus::connect($opciones, $hook);
        $vistas = 0;
        $bus->state->watch(self::C, function () use (&$vistas): void {
            $vistas++;
        });
        $bus->run(maxMessages: 3, maxSeconds: 10, idleTimeoutMs: 300);
        $bus->close();

        self::assertSame(3, $vistas);
        self::assertSame(0, $this->mensajes('DLQ_CLIENTES'));
        // Ni ack ni nak: siguen sin confirmar y se reentregarán al vencer su `ack_wait`.
        $info = $this->ops->api('$JS.API.CONSUMER.INFO.STATE_CLIENTES.' . self::DURABLE);
        self::assertSame(3, $info['num_ack_pending'] ?? null);
    }
}
