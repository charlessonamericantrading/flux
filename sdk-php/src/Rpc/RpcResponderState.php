<?php

declare(strict_types=1);

namespace Flux\Rpc;

/** @internal Una operación registrada con `respond()`. */
final class RpcResponderState
{
    public bool $draining = false;

    public function __construct(
        public readonly string $operation,
        public readonly string $subject,
        public readonly \Closure $handler,
        public readonly ?string $classification,
        public readonly string $requestUri,
        public readonly string $replyUri,
        public readonly int $sid,
        public readonly Responder $handle,
    ) {
    }
}
