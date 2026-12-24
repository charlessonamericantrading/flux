<?php

declare(strict_types=1);

namespace Flux\Rpc;

use Flux\FluxEvent;

/** @internal Una petición ya validada y construida: sus bytes son los mismos en todos los intentos. */
final readonly class RpcPrepared
{
    public function __construct(
        public string $operation,
        public string $subject,
        public string $bytes,
        public FluxEvent $event,
        public string $replyUri,
        public int $timeoutMs,
        public int $retries,
        /** En `warn`, la petición incumple su esquema: la llamada cuenta `invalid_schema` en vez de `ok`. */
        public bool $schemaWarned,
    ) {
    }
}
