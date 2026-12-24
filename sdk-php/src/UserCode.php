<?php

declare(strict_types=1);

namespace Flux;

use Psr\Log\LoggerInterface;

/**
 * Llama al código del usuario mientras se resuelve un evento —métricas, avisos y reglas del clasificador— sin que decida qué pasa con ese
 * evento: si lanza, se dice en el log y el evento sigue su curso — 04-errors.md §3.2.
 *
 * @internal
 */
final class UserCode
{
    /** @var array<string,int> */
    private array $failures = [];

    public function __construct(private readonly ?LoggerInterface $logger)
    {
    }

    /** Devuelve `null` si `$f` lanzó: para una regla del clasificador, eso es ceder a la siguiente. */
    public function run(string $name, callable $f): mixed
    {
        try {
            return $f();
        } catch (\Throwable $e) {
            $n = $this->failures[$name] = ($this->failures[$name] ?? 0) + 1;
            // Una métrica rota lanza en cada evento: el primer aviso basta, y uno de cada mil recuerda que sigue rota.
            if ($n % 1000 === 1) {
                $this->logger?->error("[flux] {$name} lanzó y se ignora (el evento sigue su curso): " . $e->getMessage());
            }

            return null;
        }
    }
}
