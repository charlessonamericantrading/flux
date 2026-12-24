<?php

declare(strict_types=1);

namespace Flux\Tests\Integration;

use Psr\Log\AbstractLogger;

/** Guarda lo que se le escribe y ejecuta algo con cada línea: la forma de actuar MIENTRAS el SDK espera, en un solo proceso. */
final class HookLogger extends AbstractLogger
{
    /** @var list<array{level:string,message:string}> */
    public array $records = [];

    public function __construct(private readonly \Closure $hook)
    {
    }

    public function log($level, string|\Stringable $message, array $context = []): void
    {
        $this->records[] = ['level' => (string) $level, 'message' => (string) $message];
        ($this->hook)((string) $message);
    }

    public function contains(string $needle, ?string $level = null): bool
    {
        foreach ($this->records as $r) {
            if (($level === null || $r['level'] === $level) && str_contains($r['message'], $needle)) {
                return true;
            }
        }

        return false;
    }
}
