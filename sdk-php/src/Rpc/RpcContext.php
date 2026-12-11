<?php

declare(strict_types=1);

namespace Flux\Rpc;

use Flux\FluxEvent;

/** Lo que recibe un handler de `respond()` junto a los datos: el sobre de la petición y lo que más se usa de él. */
final readonly class RpcContext
{
    public function __construct(
        /** `clientes.cliente.v1.calcular-descuento`. */
        public string $operation,
        /** El sobre COMPLETO de la petición. */
        public FluxEvent $event,
        /** El `id` de la petición: **la clave de deduplicación** (una orden puede llegar dos veces: 11-request-reply.md §4.5). */
        public string $id,
        public string $correlationId,
        /** El tenant de la petición. **Es del handler autorizarlo**: quien responde no filtra por el tenant de `connect()` (§5.6). */
        public string $tenantId,
        /** El atributo `subject` del sobre (`cli-1`), si la petición lo traía. */
        public ?string $aggregateId,
        public string $time,
    ) {
    }
}
