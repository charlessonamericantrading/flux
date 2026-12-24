/*
 * Guardar un mensaje muerto sin perderlo.
 * Contrato normativo: specification/04-errors.md §3.1
 */
package com.flux;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;

final class Dlq {

    /** Lo que ocupan las cabeceras sin el {@code Nats-Msg-Id}: cuentan para el {@code max_payload} del broker (A-278). */
    private static final int HEADERS_BYTES = 128;
    static final long RETRY_MIN_MILLIS = 250;
    static final long RETRY_MAX_MILLIS = 5_000;
    /** En una entrega que no es la ultima basta con esto: si la DLQ sigue sin contestar, el mensaje se reentrega. */
    static final long NOT_LAST_BUDGET_MILLIS = 15_000;

    private Dlq() {
    }

    @FunctionalInterface
    interface Store {
        void store() throws Exception;
    }

    /**
     * El {@code Nats-Msg-Id} de una entrada. Lleva la secuencia: sin ella, un evento reproducido que vuelve a fallar en
     * menos de 2 minutos se descarta por duplicado y su segundo fallo no queda en ninguna parte.
     */
    static String msgId(String id, String consumer, long streamSequence) {
        return "dlq-" + id + "-" + consumer + "-" + streamSequence;
    }

    /**
     * Los bytes de la entrada. Si con las extensiones {@code dlq*} ya no cabe en el broker (un productor que no deja
     * sitio), se guarda sin su {@code data} y con la referencia a donde esta el original.
     */
    static byte[] fit(FluxEvent event, String stream, long seq, String msgId, long maxPayload) {
        byte[] bytes = Envelope.serializeUnbounded(event);
        if (bytes.length <= limit(msgId, maxPayload)) {
            return bytes;
        }
        ObjectNode ref = Envelope.mapper().createObjectNode();
        ref.put("omitido", "data");
        ref.put("stream", stream);
        ref.put("seq", seq);
        ref.put("bytes", event.data().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8).length);
        return Envelope.serialize(event.withData(ref));
    }

    /** Lo que puede medir la copia: {@code min(1 MiB, max_payload) − 128 − bytes(Nats-Msg-Id)}. */
    static long limit(String msgId, long maxPayload) {
        long max = maxPayload > 0 ? Math.min(Protocol.MAX_MESSAGE_BYTES, maxPayload) : Protocol.MAX_MESSAGE_BYTES;
        return max - HEADERS_BYTES - msgId.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
    }

    /**
     * Publica en la DLQ insistiendo, mientras quien consume mantiene vivo el mensaje con {@code WIP}.
     *
     * <p>En la ULTIMA entrega JetStream no repite: se insiste hasta conseguirlo o hasta que el servicio se pare, y ese
     * consumo no avanza mientras tanto, a proposito (A-268).
     *
     * @return si se guardo. Si no, el mensaje NO se termina.
     */
    static boolean store(Store store, String what, int attempt, BooleanSupplier stopped,
                         BiConsumer<System.Logger.Level, String> log) {
        return store(store, what, attempt, stopped, log, NOT_LAST_BUDGET_MILLIS);
    }

    static boolean store(Store store, String what, int attempt, BooleanSupplier stopped,
                         BiConsumer<System.Logger.Level, String> log, long budgetMillis) {
        boolean last = attempt >= Protocol.DEFAULT_MAX_DELIVER;
        long start = System.nanoTime();
        for (int i = 1; ; i++) {
            try {
                store.store();
                if (i > 1) {
                    log.accept(System.Logger.Level.WARNING, what + ": guardado en la DLQ al intento " + i + ".");
                }
                return true;
            } catch (Exception e) {
                boolean giveUp = stopped.getAsBoolean()
                        || (!last && (System.nanoTime() - start) / 1_000_000 >= budgetMillis);
                // Una parada corta la espera y deja un ultimo intento; una interrupcion lo deja ya.
                if (!giveUp && !pause(Math.min(RETRY_MAX_MILLIS, RETRY_MIN_MILLIS << Math.min(i - 1, 5)), stopped)) {
                    giveUp = Thread.currentThread().isInterrupted();
                }
                if (i == 1 || i % 10 == 0 || giveUp) {
                    log.accept(System.Logger.Level.ERROR, "no se pudo publicar en la DLQ " + what + " (intento " + i + "): "
                            + e + ". " + (!last
                            ? "El mensaje NO se termina; se reentregara."
                            : giveUp
                                    ? "Era la ULTIMA entrega y el servicio se esta parando: JetStream no lo repetira. "
                                            + "Recuperalo con `flux dlq rescue`."
                                    : "Es la ULTIMA entrega y JetStream no lo repetira: se sigue intentando, y este consumo "
                                            + "no avanza hasta conseguirlo."));
                }
                if (giveUp) {
                    return false;
                }
            }
        }
    }

    /** Espera a trozos; {@code false} si mientras tanto se pidio parar. */
    private static boolean pause(long millis, BooleanSupplier stopped) {
        long end = System.nanoTime() + millis * 1_000_000;
        while (System.nanoTime() < end) {
            if (stopped.getAsBoolean()) {
                return false;
            }
            try {
                Thread.sleep(25);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return true;
    }
}
