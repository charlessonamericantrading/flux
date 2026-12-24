<?php

declare(strict_types=1);

namespace Flux\Rpc;

use Flux\Validation\SchemaValidationError;

/**
 * `INVALID_SCHEMA` de una petición o de una respuesta. El mensaje DICE cuál: quien llama recibe el mismo `INVALID_SCHEMA` en los dos casos, y debe
 * saber a quién arreglar (11-request-reply.md §5.2). Cita rutas, nunca valores.
 */
final class RpcSchemaException extends SchemaValidationError
{
    /** @param 'petición'|'respuesta' $side @param list<string> $errors */
    public function __construct(public readonly string $side, string $operation, string $dataschema, array $errors)
    {
        parent::__construct($operation, $dataschema, $errors);
        $this->message = "la {$side} de \"{$operation}\" no cumple {$dataschema}: " . implode(', ', $errors) . '. '
            . ($side === 'petición'
                ? 'El fallo es de quien llama: arregla los datos de la petición, o actualiza su bundle de esquemas.'
                : 'El fallo es de quien responde (o los dos tienen bundles de esquemas distintos): el orden de despliegue es primero quien responde.');
    }
}
