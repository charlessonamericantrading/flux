<?php

declare(strict_types=1);

namespace Flux;

use Psr\Log\LoggerInterface;

/**
 * Guardar un mensaje muerto sin perderlo — 04-errors.md §3.1.
 *
 * @internal
 */
final class DlqStore
{
    public const RETRY_MIN_MS = 250;
    public const RETRY_MAX_MS = 5_000;
    /** En una entrega que no es la última basta con esto: si la DLQ sigue sin contestar, el mensaje se reentrega. */
    public const NOT_LAST_BUDGET_MS = 15_000;

    /** Las cabeceras cuentan en `max_payload` (A-278): el `Nats-Msg-Id` y, de sobra, el resto. */
    private const HEADERS_ROOM = 128;

    /** La secuencia distingue el evento reproducido del original, que si no se descarta por duplicado. */
    public static function msgId(string $id, string $consumer, int $sequence): string
    {
        return "dlq-{$id}-{$consumer}-{$sequence}";
    }

    /**
     * Un evento que con sus extensiones `dlq*` ya no cabe en el broker se guarda sin su `data`, con la referencia a dónde
     * está el original. `publish()` deja sitio para ellas: solo ocurre con un productor que no lo hace.
     */
    public static function fit(FluxEvent $dead, string $stream, int $sequence, string $msgId, int $maxPayload): FluxEvent
    {
        if (strlen(Envelope::encode($dead)) <= min(Protocol::MAX_MESSAGE_BYTES, $maxPayload) - self::HEADERS_ROOM - strlen($msgId)) {
            return $dead;
        }

        return $dead->withData([
            'omitido' => 'data',
            'stream' => $stream,
            'seq' => $sequence,
            'bytes' => strlen(Json::encode($dead->data)),
        ]);
    }

    /**
     * Publica en la DLQ insistiendo, con `WIP` entre intentos para no perder el mensaje. En la ÚLTIMA entrega JetStream no
     * va a repetir: se insiste hasta conseguirlo o hasta que el servicio se pare (A-268). Devuelve si lo consiguió.
     *
     * @param \Closure():void $send un intento de publicación
     * @param \Closure():void $wip
     * @param \Closure():bool $stopping
     * @param string $que qué se guarda, para el log: sin valores de `data`
     */
    public static function store(
        \Closure $send,
        \Closure $wip,
        \Closure $stopping,
        int $attempt,
        string $que,
        ?LoggerInterface $logger,
        int $notLastBudgetMs = self::NOT_LAST_BUDGET_MS,
    ): bool {
        $last = $attempt >= Protocol::MAX_DELIVER;
        $start = microtime(true);
        for ($try = 1;; $try++) {
            try {
                $send();
                if ($try > 1) {
                    $logger?->warning("[flux] guardado en la DLQ al intento {$try}: {$que}.");
                }

                return true;
            } catch (\Throwable $e) {
                $giveUp = $stopping() || (!$last && (microtime(true) - $start) * 1000 >= $notLastBudgetMs);
                if ($try === 1 || $try % 10 === 0 || $giveUp) {
                    $logger?->error(
                        "[flux] no se pudo publicar en la DLQ {$que} (intento {$try}): {$e->getMessage()}. " . match (true) {
                            !$last => 'El mensaje NO se termina; se reentregará.',
                            $giveUp => 'Era la ÚLTIMA entrega y el servicio se está parando: JetStream no lo repetirá. Recupéralo con `flux dlq rescue`.',
                            default => 'Es la ÚLTIMA entrega y JetStream no lo repetirá: se sigue intentando, y este consumo no avanza hasta conseguirlo.',
                        }
                    );
                }
                if ($giveUp) {
                    return false;
                }
                $until = microtime(true) + min(self::RETRY_MAX_MS, self::RETRY_MIN_MS * (2 ** min($try - 1, 5))) / 1000;
                try {
                    $wip();
                } catch (\Throwable) {
                    // sin conexión no hay plazo que extender
                }
                // A trozos: una señal de parada no espera los 5 s.
                while (microtime(true) < $until && !$stopping()) {
                    usleep(50_000);
                }
            }
        }
    }
}
