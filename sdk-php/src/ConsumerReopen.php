<?php

declare(strict_types=1);

namespace Flux;

use Psr\Log\LoggerInterface;

/**
 * Reabrir un consumo que se ha interrumpido — 03-delivery.md §2.3. Uno para eventos y para `watch` de estado.
 *
 * Solo usa `CONSUMER.INFO`, que el servicio ya tiene: recrear el durable es cosa de operación (06-security.md §3.6).
 *
 * @internal
 */
final class ConsumerReopen
{
    private const MIN_MS = 100;
    private const MAX_MS = 5_000;

    private bool $reopening = false;
    private int $attempt = 0;
    private float $nextAt = 0.0;
    private string $lastReason = '';
    /** Interrupciones seguidas sin un pull bueno: sin esto, un fallo que se repite giraría sin pausa. */
    private int $streak = 0;
    private ?int $lastConsumerSeq = null;

    /**
     * @param string $what «el watch de …» o «la suscripción a …», para el log
     * @param \Closure():void $check lanza si el durable no existe o no es el que se pidió
     */
    public function __construct(
        private readonly string $durable,
        private readonly string $what,
        private readonly \Closure $check,
        private readonly ?LoggerInterface $logger,
    ) {
    }

    /** El pull ha fallado: un pull a un consumidor borrado NO es «no hay mensajes». */
    public function lost(\Throwable $cause): void
    {
        $this->logger?->warning(
            $cause instanceof Transport\ConsumerGoneException
                ? "[flux] el durable {$this->durable} se borró con {$this->what} abierto (¿`flux state resync`?): se vuelve a abrir el consumo cuando exista de nuevo."
                : "[flux] se interrumpió el consumo de {$this->what} ({$this->durable}): {$cause->getMessage()}. Se vuelve a abrir."
        );
        $this->reopening = true;
        $this->attempt = 0;
        $this->lastReason = '';
        $this->schedule(min($this->streak++, 6));
    }

    /** El pull ha ido bien. */
    public function ok(): void
    {
        $this->streak = 0;
    }

    /** Si se puede pedir. Reabriendo, comprueba el durable cuando toca, con espera creciente. */
    public function ready(): bool
    {
        if (!$this->reopening) {
            return true;
        }
        if (microtime(true) < $this->nextAt) {
            usleep(10_000);

            return false;
        }
        $this->attempt++;
        $failure = $this->failure();
        if ($failure !== null) {
            // La primera vez, cada 10 intentos y SIEMPRE que la causa cambia: un durable recreado con otra configuración no
            // es «aún no existe».
            if ($this->attempt === 1 || $this->attempt % 10 === 0 || $failure !== $this->lastReason) {
                $this->logger?->warning("[flux] no se pudo reabrir el consumo de {$this->durable} (intento {$this->attempt}): {$failure}. Se reintenta.");
                $this->lastReason = $failure;
            }
            $this->schedule(min($this->attempt - 1, 6));

            return false;
        }
        $this->logger?->warning("[flux] consumo de {$this->durable} reabierto (intento {$this->attempt}).");
        $this->reopening = false;
        $this->lastConsumerSeq = null;

        return true;
    }

    /**
     * Un durable borrado y recreado entre dos pulls no da ningún error. Se nota porque la secuencia del consumidor no crece:
     * antes de entregar nada de él se comprueba que sigue siendo el pedido. `false` = no es de esta suscripción.
     */
    public function accepts(?int $consumerSeq): bool
    {
        if ($consumerSeq === null) {
            return true;
        }
        if ($this->lastConsumerSeq !== null && $consumerSeq <= $this->lastConsumerSeq) {
            $failure = $this->failure();
            if ($failure !== null) {
                $this->reopening = true;
                $this->attempt = 1;
                $this->lastReason = $failure;
                $this->lastConsumerSeq = null;
                $this->schedule(0);
                $this->logger?->warning(
                    "[flux] no se pudo reabrir el consumo de {$this->durable} (intento 1): el durable se recreó y {$failure}. "
                    . 'No se entrega nada de él; se reintenta.'
                );

                return false;
            }
            $this->logger?->warning("[flux] el durable {$this->durable} se recreó con {$this->what} abierto: se entrega otra vez lo suyo.");
        }
        $this->lastConsumerSeq = $consumerSeq;

        return true;
    }

    private function failure(): ?string
    {
        try {
            ($this->check)();
        } catch (\Throwable $e) {
            return $e->getMessage();
        }

        return null;
    }

    private function schedule(int $doublings): void
    {
        $this->nextAt = microtime(true) + min(self::MAX_MS, self::MIN_MS * (2 ** $doublings)) / 1000;
    }
}
