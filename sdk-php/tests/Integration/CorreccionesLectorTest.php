<?php

declare(strict_types=1);

namespace Flux\Tests\Integration;

use Flux\Envelope;
use Flux\Validation\SchemaBundle;
use Flux\Validation\ValidationMode;
use Flux\Validation\ValidationOptions;
use PHPUnit\Framework\Attributes\Group;

/** El modo lector en el camino de consumo, no solo en el validador. */
#[Group('integration')]
final class CorreccionesLectorTest extends CorreccionesTestCase
{
    private const SUBJECT = 'pedidos.pedido.v1.creado';

    public function testUnEventoDeUnMinorPosteriorLlegaAlHandler(): void
    {
        $url = 'https://schemas.internal/pedidos/pedido-creado/';
        $bundle = new SchemaBundle(subjects: [self::SUBJECT => $url . '1.0.0.json'], schemas: [$url . '1.0.0.json' => [
            'type' => 'object', 'additionalProperties' => false, 'properties' => ['x' => ['type' => 'integer']],
        ]]);
        $validation = new ValidationOptions(mode: ValidationMode::Strict, bundle: $bundle, onConsume: true);
        $bus = $this->bus('facturacion-api', ['validation' => $validation]);
        $vistos = [];
        $bus->subscribe(self::SUBJECT, function ($e) use (&$vistos): void {
            $vistos[] = $e->data;
        });
        $modelo = $bus->publish(self::SUBJECT, ['x' => 1]);
        $nuevo = str_replace([$url . '1.0.0.json', '"x":1', $modelo->id], [$url . '1.1.0.json', '"x":2,"nuevo":true', $modelo->id . '-b'], Envelope::serialize($modelo));
        $this->ops->publish(self::SUBJECT, $nuevo);
        $bus->run(maxMessages: 2, maxSeconds: 10, idleTimeoutMs: 300);

        self::assertSame([['x' => 1], ['x' => 2, 'nuevo' => true]], $vistos, implode(' | ', $this->logger->messages()));
    }

    public function testUnEstadoDeUnMinorPosteriorLlegaAGet(): void
    {
        $this->crearStream('STATE_CLIENTES', ['state.clientes.>'], ['max_msgs_per_subject' => 1]);
        $url = 'https://schemas.internal/state/clientes/cliente/';
        $c = 'clientes.cliente.v1';
        $crm = $this->bus('crm-api', ['tenantId' => 'acme', 'schemas' => [$c => $url . '1.1.0.json']]);
        $crm->state->put($c, 'cli-1', ['aggregateVersion' => 1, 'nuevo' => true]);

        $bundle = new SchemaBundle(schemas: [$url . '1.0.0.json' => [
            'type' => 'object', 'additionalProperties' => false, 'properties' => ['aggregateVersion' => ['type' => 'integer']],
        ]], state: [$c => $url . '1.0.0.json']);
        $web = $this->bus('tienda-web', ['tenantId' => 'acme', 'validation' => new ValidationOptions(ValidationMode::Strict, $bundle, onConsume: true)]);

        self::assertTrue($web->state->get($c, 'cli-1')?->data['nuevo']);
    }

    public function testUnaRespuestaDeUnMinorPosteriorLlegaAQuienLlama(): void
    {
        $url = 'https://schemas.internal/rpc/clientes/cliente/obtener/';
        $op = 'clientes.cliente.v1.obtener';
        $paquete = static function (string $v, array $reply) use ($url, $op): array {
            return [
                'schemas' => [$url . 'request/1.0.0.json' => ['type' => 'object'], $url . "reply/{$v}.json" => $reply],
                'rpc' => [$op => ['request' => $url . 'request/1.0.0.json', 'reply' => $url . "reply/{$v}.json"]],
            ];
        };
        $fichero = (string) tempnam(sys_get_temp_dir(), 'flux-bundle');
        file_put_contents($fichero, json_encode($paquete('1.1.0', ['type' => 'object'])));
        $w = ChildProcess::start('RpcWorker.php', [
            'service' => 'crm-api', 'servers' => self::$broker->servers(), 'operations' => [$op => 'echo'], 'bundle' => $fichero,
        ]);
        try {
            $w->waitLine('ready');
            $viejo = $paquete('1.0.0', ['type' => 'object', 'additionalProperties' => false, 'properties' => ['instance' => ['type' => 'string']]]);
            $caller = $this->bus('pedidos-api', ['validation' => new ValidationOptions(ValidationMode::Strict, SchemaBundle::fromArray($viejo))]);

            self::assertArrayHasKey('echo', $caller->request($op, ['x' => 1]));
        } finally {
            $w->kill();
            unlink($fichero);
        }
    }
}
