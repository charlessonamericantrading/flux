<?php

declare(strict_types=1);

namespace Flux\Tests\Integration;

use Flux\Metrics\InMemoryMetrics;
use PHPUnit\Framework\Attributes\Group;

/** El bus envuelve el sumidero del usuario: las series opcionales de estado y de rpc tienen que llegarle igual. */
#[Group('integration')]
final class CorreccionesMetricasTest extends CorreccionesTestCase
{
    public function testLasSeriesDeEstadoYDeRpcLleganAlSumideroDelUsuario(): void
    {
        $this->crearStream('STATE_CLIENTES', ['state.clientes.>'], ['max_msgs_per_subject' => 1]);
        $estado = new InMemoryMetrics();
        $this->bus('crm-api', ['tenantId' => 'acme', 'metrics' => $estado])->state->put('clientes.cliente.v1', 'cli-1', ['aggregateVersion' => 1]);

        $rpc = new InMemoryMetrics();
        try {
            $this->bus('pedidos-api', ['metrics' => $rpc])->request('clientes.cliente.v1.obtener', ['x' => 1], timeoutMs: 1_000);
        } catch (\Flux\RpcUnavailableException) {
            // nadie atiende: la petición se cuenta igual
        }

        // Con etiquetas: `render()` declara los nombres aunque no haya ninguna muestra.
        self::assertStringContainsString('flux_state_writes_total{', $estado->render());
        self::assertStringContainsString('flux_rpc_client_requests_total{', $rpc->render());
    }
}
