<?php

declare(strict_types=1);

namespace Flux\Tests\Integration;

use Flux\NotProvisionedException;
use Flux\PermanentError;
use PHPUnit\Framework\Attributes\Group;

/** 06-security.md §5: la retención por clasificación la aplica el broker, por mensaje. */
#[Group('integration')]
final class CorreccionesDatosTest extends CorreccionesTestCase
{
    private const SUBJECT = 'pedidos.pedido.v1.creado';

    private function ttl(string $stream, int $seq): ?string
    {
        return preg_match('/Nats-TTL:\s*(\S+)/', $this->guardado($stream, $seq)['headers'], $m) === 1 ? $m[1] : null;
    }

    public function testConfidentialYRestrictedLlevanTtlTambienEnLaDlq(): void
    {
        $bus = $this->bus('facturacion-api');
        $bus->subscribe(self::SUBJECT, static function (): void {
            throw new PermanentError('no', 'NO');
        });
        foreach (['public', 'internal', 'confidential', 'restricted'] as $c) {
            $bus->publish(self::SUBJECT, ['c' => $c], classification: $c);
        }
        $bus->run(maxMessages: 4, maxSeconds: 10, idleTimeoutMs: 500);

        foreach (['EVT_PEDIDOS', 'DLQ_PEDIDOS'] as $stream) {
            self::assertSame(
                [null, null, '604800', '86400'],
                array_map(fn (int $seq) => $this->ttl($stream, $seq), [1, 2, 3, 4]),
                $stream,
            );
        }
    }

    public function testSinAllowMsgTtlNoSePublicaYDiceComoArreglarlo(): void
    {
        $this->crearStream('EVT_PEDIDOS', ['pedidos.>'], ['allow_msg_ttl' => false]);
        $bus = $this->bus('pedidos-api', ['createStreams' => false]);
        try {
            $bus->publish(self::SUBJECT, ['x' => 1], classification: 'confidential');
            self::fail('publicó');
        } catch (NotProvisionedException $e) {
            self::assertSame('EVT_PEDIDOS', $e->resource);
            self::assertStringContainsString('flux provision', $e->getMessage());
        }
        self::assertSame(0, $this->mensajes('EVT_PEDIDOS'), 'nunca se publica sin la cabecera');
        $bus->publish(self::SUBJECT, ['x' => 1], classification: 'internal');
        self::assertSame(1, $this->mensajes('EVT_PEDIDOS'));
    }

    public function testUnPoisonCaducaSegunLoQueDeclareSuCuerpo(): void
    {
        $bus = $this->bus('facturacion-api');
        $bus->subscribe(self::SUBJECT, static function (): void {});
        foreach (['{"dataclassification":"restricted"}', '{"dataclassification":"internal"}', 'no es json', '{"dataclassification":"secreta"}'] as $cuerpo) {
            $this->ops->publish(self::SUBJECT, $cuerpo);
        }
        $bus->run(maxMessages: 4, maxSeconds: 10, idleTimeoutMs: 500);

        $vistos = [];
        for ($seq = 1; $seq <= 4; $seq++) {
            $vistos[] = [$this->guardado('DLQ_PEDIDOS', $seq)['data']['dataclassification'], $this->ttl('DLQ_PEDIDOS', $seq)];
        }
        self::assertSame([['restricted', '86400'], ['internal', null], ['confidential', '604800'], ['confidential', '604800']], $vistos);
    }

    public function testElEstadoNoLlevaTtl(): void
    {
        $this->crearStream('STATE_CLIENTES', ['state.clientes.>'], ['max_msgs_per_subject' => 1]);
        $this->crearStream('DLQ_CLIENTES', ['dlq.clientes.>', 'dlq.state.clientes.>']);
        $bus = $this->bus('crm-api', ['tenantId' => 'acme']);
        $bus->state->put('clientes.cliente.v1', 'cli-1', ['aggregateVersion' => 1], classification: 'confidential');
        self::assertNull($this->ttl('STATE_CLIENTES', 1));
    }

    public function testPublishDejaSitioParaLaDlq(): void
    {
        $bus = $this->bus('pedidos-api');
        $this->expectExceptionMessage('1040384');
        $bus->publish(self::SUBJECT, ['x' => str_repeat('a', 1_040_384)]);
    }
}
