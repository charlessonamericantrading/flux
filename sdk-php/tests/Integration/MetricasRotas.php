<?php

declare(strict_types=1);

namespace Flux\Tests\Integration;

use Flux\ErrorClass;
use Flux\Metrics\ConnectionState;
use Flux\Metrics\ConsumeOutcome;
use Flux\Metrics\PublishOutcome;

/** Un sumidero que lanza en todos sus métodos. */
trait MetricasRotas
{
    public function eventPublished(string $subject, PublishOutcome $outcome): void
    {
        throw new \RuntimeException('métricas rotas');
    }

    public function eventConsumed(string $subject, string $consumer, ConsumeOutcome $outcome): void
    {
        throw new \RuntimeException('métricas rotas');
    }

    public function handlerDuration(string $subject, string $consumer, float $seconds): void
    {
        throw new \RuntimeException('métricas rotas');
    }

    public function eventDlq(string $subject, string $consumer, ErrorClass $reason, string $code): void
    {
        throw new \RuntimeException('métricas rotas');
    }

    public function eventRetried(string $subject, string $consumer, int $attempt): void
    {
        throw new \RuntimeException('métricas rotas');
    }

    public function consumerPending(string $subject, string $consumer, int $pending): void
    {
        throw new \RuntimeException('métricas rotas');
    }

    public function connectionState(ConnectionState $state): void
    {
        throw new \RuntimeException('métricas rotas');
    }

    public function stateWrite(string $contract, string $outcome): void
    {
        throw new \RuntimeException('métricas rotas');
    }

    public function rpcClientRequest(string $operation, string $outcome): void
    {
        throw new \RuntimeException('métricas rotas');
    }

    public function rpcServerRequest(string $operation, string $outcome): void
    {
        throw new \RuntimeException('métricas rotas');
    }

    public function rpcDuration(string $operation, string $role, float $seconds): void
    {
        throw new \RuntimeException('métricas rotas');
    }
}
