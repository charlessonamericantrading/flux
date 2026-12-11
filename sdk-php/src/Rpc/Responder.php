<?php

declare(strict_types=1);

namespace Flux\Rpc;

/**
 * Una operación atendida: lo que devuelve `FluxBus::respond()`.
 *
 * En PHP no hay bucle de eventos que atienda en segundo plano: la operación **se atiende dentro de `FluxBus::run()`**, en un proceso de larga
 * vida (un worker CLI, Swoole/RoadRunner). `respond()` solo REGISTRA —se suscribe al subject exacto y comprueba que el broker lo permite—: un
 * script web que lo llame no atenderá nada. En hosting compartido, sin worker, el camino es el gateway (`12-edge.md`).
 */
final class Responder
{
    /** @internal */
    public bool $active = true;

    /**
     * @internal
     *
     * @param \Closure(float):void $stopper
     */
    public function __construct(
        /** `clientes.cliente.v1.calcular-descuento`. */
        public readonly string $operation,
        /** El subject EXACTO al que se suscribió: `rpc.clientes.cliente.v1.calcular-descuento`. Nunca `rpc.<dominio>.>`. */
        public readonly string $subject,
        private readonly \Closure $stopper,
    ) {
    }

    /**
     * Parada ordenada de esta operación (11-request-reply.md §5.5): **deja de escuchar** (`UNSUB` y espera a lo que ya viaja: las peticiones
     * nuevas dan `no responders` al instante), **atiende lo que ya llegó** —con un tope de 25 s— y retorna. Cerrar la conexión de golpe pierde
     * lo que se atiende (A-62).
     *
     * @param float $timeoutSeconds Cuánto esperar como máximo a lo que ya estaba en la cola local.
     */
    public function stop(float $timeoutSeconds = 25.0): void
    {
        ($this->stopper)($timeoutSeconds);
    }
}
