<?php

declare(strict_types=1);

namespace Flux\Transport;

/** El stream no tiene `allow_msg_ttl` y el broker no guardó el mensaje (err 10166). @internal */
final class TtlRejectedException extends \RuntimeException
{
    public function __construct(public readonly string $subject, string $description = 'per-message TTL is disabled')
    {
        parent::__construct("JetStream rechazó la publicación en \"{$subject}\": {$description} (10166)");
    }
}
