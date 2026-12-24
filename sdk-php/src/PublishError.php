<?php

declare(strict_types=1);

namespace Flux;

/**
 * `publish()` no pudo afirmar que publicó — 03-delivery.md §6. Con `NOT_CONNECTED` no se ha publicado nada; con
 * `PUBLISH_UNKNOWN` PUEDE haberse publicado, y quien quiera repetirlo publica con `externalKey` y `time` (mismo `id`).
 */
final class PublishError extends CodedError
{
    public static function notConnected(string $subject, ?\Throwable $previous = null): self
    {
        return new self(
            'NOT_CONNECTED',
            ErrorClass::Retryable,
            "sin conexión con el broker tras " . (Protocol::PUBLISH_CONNECT_WAIT_MS / 1000) . " s: \"{$subject}\" NO se ha publicado",
            $previous,
        );
    }

    public static function unknown(string $subject, string $id, \Throwable $previous): self
    {
        return new self(
            'PUBLISH_UNKNOWN',
            ErrorClass::Retryable,
            "no llegó el acuse de \"{$subject}\" (id {$id}): PUEDE haberse publicado. {$previous->getMessage()}",
            $previous,
        );
    }
}
