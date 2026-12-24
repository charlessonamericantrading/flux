<?php

declare(strict_types=1);

/**
 * Un responder EN BRUTO, sobre la conexión sin restricciones de operación: contesta a cada petición como se le indica, incluso mal. Es lo que
 * contesta mal un productor roto, un stream mal puesto o algo hostil, y lo que quien llama debe distinguir de una respuesta (11-request-reply.md §4.3).
 *
 *   php RawResponder.php '{"servers":…,"ca":…,"creds":…,"operation":"…","queue":"crm-api","modes":["ok","causation",…]}'
 *
 * Escribe `ready` y contesta la petición n-ésima con el modo n-ésimo (el último se repite). `stop` por stdin, o SIGTERM, lo termina.
 */

use Flux\ConnectOptions;
use Flux\Envelope;
use Flux\Protocol;
use Flux\Rpc\RpcEnvelope;
use Flux\Rpc\RpcRequestRef;
use Flux\Transport\SocketTransport;

require dirname(__DIR__, 2) . '/vendor/autoload.php';

$a = json_decode($argv[1] ?? '', true, 512, JSON_THROW_ON_ERROR);
$stop = false;
pcntl_async_signals(true);
pcntl_signal(SIGTERM, static function () use (&$stop): void {
    $stop = true;
});
$conn = SocketTransport::connect(new ConnectOptions(
    service: 'raw-responder',
    environment: 'test',
    version: '1.0.0',
    servers: $a['servers'],
    credentials: ['creds' => $a['creds']],
    tls: ['caFile' => $a['ca']],
    waitForBrokerMs: 10_000,
))->connection();
$subject = 'rpc.' . $a['operation'];
$sid = $conn->subscribe($subject, $a['queue'] ?? null);
$conn->flush();
fwrite(STDOUT, "ready\n");
fflush(STDOUT);

$encode = static fn (array $e): string => (string) json_encode($e, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
$n = 0;
while (!$stop) {
    $m = $conn->nextMessage($sid, 200);
    if ($m === null || $m->reply === null) {
        continue;
    }
    $mode = $a['modes'][min($n, count($a['modes']) - 1)];
    $n++;
    $request = Envelope::parse($m->payload);
    $ref = RpcRequestRef::fromEvent($a['operation'], $request);
    $reply = RpcEnvelope::buildReply($ref, Protocol::uuid7(), '/test/raw', Envelope::now(), '1.0.0', 'internal', ['descuentoCents' => 500, 'moneda' => 'EUR']);
    $error = static fn (array $data): array => RpcEnvelope::buildError($ref, Protocol::uuid7(), '/test/raw', Envelope::now(), '1.0.0', $data)->toArray();
    $out = match ($mode) {
        'ok' => $reply->toArray(),
        'causation' => array_replace($reply->toArray(), ['causationid' => 'otra-peticion']),
        'type' => array_replace($reply->toArray(), ['type' => 'com.flux.rpc.clientes.cliente.otra.reply.v1']),
        'correlation' => array_replace($reply->toArray(), ['correlationid' => 'otra-cadena']),
        'tenant' => array_replace($reply->toArray(), ['tenantid' => 'globex']),
        'error-retryable' => $error(['class' => 'retryable', 'code' => 'BACKEND_LENTO', 'message' => 'reintenta', 'retryAfterMs' => 250]),
        'error-malformed' => array_replace($error(['class' => 'permanent', 'code' => 'X', 'message' => 'm']), ['data' => ['class' => 'poison', 'code' => 'x']]),
        // §5.2: el error de una petición ILEGIBLE: `correlationid` = su propio `id`, `tenantid` = system, `causationid` = el `id` de la petición.
        'unreadable' => (static function () use ($ref, $request): array {
            $id = Protocol::uuid7();
            $e = RpcEnvelope::buildError(
                new RpcRequestRef($ref->operation, $request->id, $id, 'system'),
                $id,
                '/test/raw',
                Envelope::now(),
                '1.0.0',
                ['class' => 'permanent', 'code' => 'MALFORMED_JSON', 'message' => 'la petición no se pudo leer'],
            );

            return $e->toArray();
        })(),
        // la excepción es ESTRECHA: `system` con un `correlationid` cualquiera no basta
        'unreadable-wrong' => array_replace((static function () use ($ref, $request): array {
            $id = Protocol::uuid7();

            return RpcEnvelope::buildError(
                new RpcRequestRef($ref->operation, $request->id, $id, 'system'),
                $id,
                '/test/raw',
                Envelope::now(),
                '1.0.0',
                ['class' => 'permanent', 'code' => 'MALFORMED_JSON', 'message' => 'x'],
            )->toArray();
        })(), ['correlationid' => 'otro']),
        default => null,
    };
    $payload = match ($mode) {
        'not-json' => 'esto no es json',
        'stream-ack' => '{"stream":"RPC_TRAMPA","seq":1}',
        default => $encode($out),
    };
    $conn->publish($m->reply, $payload);
}
fwrite(STDOUT, 'stats ' . json_encode(['answered' => $n]) . "\n");
