<?php

declare(strict_types=1);

/**
 * Una instancia de un servicio que ATIENDE operaciones, en SU PROPIO PROCESO: un worker de PHP de verdad (`respond()` + `run()` + SIGTERM).
 * PHP es síncrono: «dos instancias» son dos procesos, y es lo que se mide.
 *
 *   php RpcWorker.php '<json>'
 *
 * Protocolo con quien lo lanza: escribe `ready` cuando todas las operaciones están registradas (o `failed <clase>: <mensaje>` si `respond()` falla),
 * atiende hasta recibir SIGTERM —que solo levanta una bandera: la petición en curso se TERMINA— o hasta que `maxSeconds` pase, cierra el bus
 * (la parada ordenada: dejar de escuchar, atender lo que ya llegó, cerrar) y escribe `stats <json>` con lo que atendió y lo que dijo el log.
 *
 * Los modos de un handler (`operations`: operación → modo): `echo`, `sleep:<ms>`, `retryable`, `permanent`, `unknown`, `poison`, `toobig`,
 * `notobject`, `context`, `nested:<operacion>`.
 */

use Flux\ConnectOptions;
use Flux\FluxBus;
use Flux\PermanentError;
use Flux\PoisonError;
use Flux\RetryableError;
use Flux\Rpc\RpcContext;
use Flux\Signing\SigningOptions;
use Flux\Signing\VerificationMode;
use Flux\Tests\Integration\ArrayLogger;
use Flux\Validation\SchemaBundle;
use Flux\Validation\ValidationMode;
use Flux\Validation\ValidationOptions;

require dirname(__DIR__, 2) . '/vendor/autoload.php';

$a = json_decode($argv[1] ?? '', true, 512, JSON_THROW_ON_ERROR);
$logger = new ArrayLogger();
$metrics = new \Flux\Metrics\InMemoryMetrics();
$bundle = isset($a['bundle']) ? SchemaBundle::fromFile($a['bundle']) : null;
$stop = false;
pcntl_async_signals(true);
pcntl_signal(SIGTERM, static function () use (&$stop): void {
    $stop = true;
});
pcntl_signal(SIGINT, static function () use (&$stop): void {
    $stop = true;
});

$credentials = isset($a['seed']) ? ['nkeySeed' => $a['seed']] : null;
$bus = FluxBus::connect(new ConnectOptions(
    service: $a['service'],
    environment: 'test',
    version: '1.0.0',
    tenantId: $a['tenantId'] ?? null,
    schemaBaseUrl: 'https://schemas.internal',
    servers: $a['servers'],
    credentials: $credentials,
    tls: isset($a['ca']) ? ['caFile' => $a['ca']] : null,
    logger: $logger,
    metrics: $metrics,
    signing: isset($a['signing']) ? new SigningOptions(
        privateKey: $a['signing']['privateKey'] ?? null,
        keyId: $a['signing']['keyId'] ?? null,
        publicKeys: $a['signing']['publicKeys'] ?? [],
        verify: VerificationMode::from($a['signing']['verify'] ?? 'off'),
    ) : null,
    validation: $bundle !== null ? new ValidationOptions(ValidationMode::from($a['validation'] ?? 'strict'), $bundle) : null,
    pendingPollMs: 0,
    waitForBrokerMs: 10_000,
));

$instance = $a['instance'] ?? (string) getmypid();
$served = [];
$running = 0;
$maxRunning = 0;
$ids = [];

foreach ($a['operations'] as $operation => $mode) {
    try {
        $bus->respond($operation, function (array $request, RpcContext $ctx) use ($mode, $instance, &$served, &$running, &$maxRunning, &$ids, $bus): array {
            $running++;
            $maxRunning = max($maxRunning, $running);
            $served[$ctx->operation] = ($served[$ctx->operation] ?? 0) + 1;
            $ids[] = $ctx->id;
            try {
                if (str_starts_with($mode, 'sleep:')) {
                    // `usleep` NO se reanuda tras una señal (vuelve antes): un handler real de PHP que espera E/S ve lo mismo. Se espera en trozos hasta
                    // el instante, para que un SIGTERM a mitad no acorte el trabajo (el SIGTERM solo levanta una bandera: la petición en curso se termina).
                    $until = microtime(true) + (int) substr($mode, 6) / 1_000;
                    while (microtime(true) < $until) {
                        usleep(10_000);
                    }

                    return ['instance' => $instance, 'id' => $ctx->id];
                }
                if (str_starts_with($mode, 'nested:')) {
                    // Una llamada hecha DENTRO de un handler continúa la cadena: hereda `correlationid` y `tenantid`, y su `causationid` es el `id`
                    // de la petición que se está atendiendo.
                    return ['instance' => $instance, 'nested' => $bus->request(substr($mode, 7), $request, timeoutMs: 3_000)];
                }

                return match ($mode) {
                    'echo' => ['instance' => $instance, 'echo' => $request, 'id' => $ctx->id, 'tenantId' => $ctx->tenantId, 'aggregateId' => $ctx->aggregateId],
                    'retryable' => throw new RetryableError('el proveedor de descuentos no responde', 'PROVEEDOR_CAIDO', 1_500),
                    'permanent' => throw new PermanentError('el cliente no existe', 'CLIENTE_NO_ENCONTRADO'),
                    'poison' => throw new PoisonError('un veneno que no viaja', 'ENVENENADO'),
                    'unknown' => throw new \RuntimeException('SQLSTATE[23505]: duplicate key (email=ana.secreta@example.com)'),
                    'toobig' => ['blob' => str_repeat('x', 2 * 1_048_576)],
                    'notobject' => ['a', 'b'],
                    'context' => [
                        'instance' => $instance,
                        'ctxCorrelation' => $ctx->correlationId,
                        'current' => \Flux\EventContext::current()?->causationid,
                        'currentCorrelation' => \Flux\EventContext::current()?->correlationid,
                        'currentTenant' => \Flux\EventContext::current()?->tenantid,
                    ],
                    default => ['instance' => $instance],
                };
            } finally {
                $running--;
            }
        });
    } catch (\Throwable $e) {
        fwrite(STDOUT, 'failed ' . get_class($e) . ': ' . $e->getMessage() . "\n");
        $bus->close();
        exit(0);
    }
}
fwrite(STDOUT, "ready\n");
fflush(STDOUT);

$bus->run(maxSeconds: $a['maxSeconds'] ?? 120, shouldStop: static function () use (&$stop): bool {
    return $stop;
}, idleTimeoutMs: 200);
$bus->close();
fwrite(STDOUT, 'stats ' . json_encode([
    'instance' => $instance,
    'served' => $served,
    'maxConcurrent' => $maxRunning,
    'ids' => $ids,
    'log' => $logger->messages(),
    'metrics' => $metrics->render(),
], JSON_UNESCAPED_UNICODE) . "\n");
