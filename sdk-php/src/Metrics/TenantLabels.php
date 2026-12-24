<?php

declare(strict_types=1);

namespace Flux\Metrics;

use Flux\ErrorClass;

/**
 * El sumidero del bus: quita el tenant de la etiqueta `consumer`.
 *
 * Cada tenant tiene su durable, pero cada tenant nuevo NO debe crear series nuevas
 * — 08-observability.md §2.2. Los pendientes de los durables que comparten etiqueta se SUMAN:
 * si no, cada uno pisaría el gauge de los demás.
 *
 * @internal
 */
final class TenantLabels implements MetricsSink, StateRpcMetrics
{
    /** @var array<string,string> durable → etiqueta */
    private array $labels = [];

    /** @var array<string,array<string,int>> etiqueta → durable → pendientes */
    private array $pending = [];

    public function __construct(private readonly MetricsSink $sink)
    {
    }

    public function set(string $durable, string $label): void
    {
        $this->labels[$durable] = $label;
    }

    /** Olvida los pendientes de una suscripción que ya no está activa. */
    public function forget(string $durable): void
    {
        unset($this->pending[$this->label($durable)][$durable]);
    }

    private function label(string $durable): string
    {
        return $this->labels[$durable] ?? $durable;
    }

    public function eventPublished(string $subject, PublishOutcome $outcome): void
    {
        $this->sink->eventPublished($subject, $outcome);
    }

    public function eventConsumed(string $subject, string $consumer, ConsumeOutcome $outcome): void
    {
        $this->sink->eventConsumed($subject, $this->label($consumer), $outcome);
    }

    public function handlerDuration(string $subject, string $consumer, float $seconds): void
    {
        $this->sink->handlerDuration($subject, $this->label($consumer), $seconds);
    }

    public function eventDlq(string $subject, string $consumer, ErrorClass $reason, string $code): void
    {
        $this->sink->eventDlq($subject, $this->label($consumer), $reason, $code);
    }

    public function eventRetried(string $subject, string $consumer, int $attempt): void
    {
        $this->sink->eventRetried($subject, $this->label($consumer), $attempt);
    }

    public function consumerPending(string $subject, string $consumer, int $pending): void
    {
        $label = $this->label($consumer);
        $this->pending[$label][$consumer] = $pending;
        $this->sink->consumerPending($subject, $label, array_sum($this->pending[$label]));
    }

    public function stateWrite(string $contract, string $outcome): void
    {
        if ($this->sink instanceof StateRpcMetrics) {
            $this->sink->stateWrite($contract, $outcome);
        }
    }

    public function rpcClientRequest(string $operation, string $outcome): void
    {
        if ($this->sink instanceof StateRpcMetrics) {
            $this->sink->rpcClientRequest($operation, $outcome);
        }
    }

    public function rpcServerRequest(string $operation, string $outcome): void
    {
        if ($this->sink instanceof StateRpcMetrics) {
            $this->sink->rpcServerRequest($operation, $outcome);
        }
    }

    public function rpcDuration(string $operation, string $role, float $seconds): void
    {
        if ($this->sink instanceof StateRpcMetrics) {
            $this->sink->rpcDuration($operation, $role, $seconds);
        }
    }

    public function connectionState(ConnectionState $state): void
    {
        $this->sink->connectionState($state);
    }
}
