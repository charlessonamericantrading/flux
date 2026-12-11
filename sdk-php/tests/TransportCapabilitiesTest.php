<?php

declare(strict_types=1);

namespace Flux\Tests;

use Flux\Classifier;
use Flux\ConnectOptions;
use Flux\ErrorClass;
use Flux\FluxBus;
use Flux\InvalidRpcCallException;
use Flux\PermanentError;
use Flux\Transport\InMemoryTransport;
use Flux\Transport\StateTransport;
use PHPUnit\Framework\TestCase;

/**
 * El estado replicado y la petición/respuesta piden un transporte que dé `DIRECT.GET`, la publicación condicional, el buzón único y el aviso de
 * denegaciones por la conexión: el de por defecto (`SocketTransport`). Con otro —el de `basis-company/nats`, el de memoria— **fallan de forma explícita**:
 * no se degradan en silencio a algo que no hace lo que dice.
 */
final class TransportCapabilitiesTest extends TestCase
{
    private function bus(): FluxBus
    {
        return FluxBus::connect(
            new ConnectOptions(service: 'crm-api', environment: 'dev', version: '1.0.0', tenantId: 'acme', schemaBaseUrl: 'https://schemas.internal'),
            new InMemoryTransport(),
        );
    }

    public function testElEstadoConUnTransporteSinDirectGetFallaConUnMensajeQueLoExplica(): void
    {
        $bus = $this->bus();
        self::assertNotInstanceOf(StateTransport::class, new InMemoryTransport());
        foreach ([
            fn () => $bus->state->get('clientes.cliente.v1', 'cli-1'),
            fn () => $bus->state->put('clientes.cliente.v1', 'cli-1', ['aggregateVersion' => 1]),
            fn () => $bus->state->delete('clientes.cliente.v1', 'cli-1', 2),
            fn () => $bus->state->watch('clientes.cliente.v1', static function (): void {}),
        ] as $op) {
            try {
                $op();
                self::fail('debía fallar');
            } catch (\LogicException $e) {
                self::assertStringContainsString('StateTransport', $e->getMessage());
                self::assertStringContainsString('SocketTransport', $e->getMessage());
            }
        }
    }

    public function testLaValidacionDelEstadoGanaAlTransporte(): void
    {
        // Lo que se puede comprobar sin red se comprueba ANTES: con un transporte que no sirve, una clave inválida sigue siendo INVALID_STATE_KEY.
        $this->expectExceptionObject(new \Flux\InvalidStateKeyException('a.b'));
        $this->bus()->state->put('clientes.cliente.v1', 'a.b', ['aggregateVersion' => 1]);
    }

    public function testLaPeticionConUnTransporteSinBuzonUnicoFallaConUnMensajeQueLoExplica(): void
    {
        $this->expectException(\LogicException::class);
        $this->expectExceptionMessage('SocketTransport');
        $this->bus()->request('clientes.cliente.v1.obtener', ['clienteId' => 'cli-1']);
    }

    public function testLaValidacionDeLaPeticionGanaAlTransporte(): void
    {
        $this->expectException(InvalidRpcCallException::class);
        $this->bus()->request('clientes.cliente.v1.obtener_cliente', []);
    }

    public function testRespondConUnTransporteSinConexionFallaDeFormaExplicita(): void
    {
        $this->expectException(\LogicException::class);
        $this->bus()->respond('clientes.cliente.v1.obtener', static fn (): array => []);
    }

    public function testElClasificadorDiceSiReconocioElErrorOCayoEnLoDesconocido(): void
    {
        $c = new Classifier();
        [$tipado, $reconocido] = $c->classifyRecognized(new PermanentError('no', 'X'));
        self::assertTrue($reconocido);
        self::assertSame(ErrorClass::Permanent, $tipado->errorClass);
        [, $http] = $c->classifyRecognized(new FakeHttpException(503));
        self::assertTrue($http, 'un 503 se reconoce');
        [$desconocido, $reconocido] = $c->classifyRecognized(new \RuntimeException('SQL con datos personales'));
        self::assertFalse($reconocido, 'lo desconocido NO se reconoce: de ello no se reenvía ni el texto');
        self::assertSame('UNKNOWN', $desconocido->code);
        // `classify` y `classifyRecognized` dan lo mismo
        self::assertEquals($c->classify(new \RuntimeException('x')), $c->classifyRecognized(new \RuntimeException('x'))[0]);
    }
}
