/*
 * Publicar sin dejar la duda a quien llama.
 * Contrato normativo: specification/03-delivery.md §6
 */
package com.flux;

import io.nats.client.JetStreamApiException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

final class Publishing {

    static final long CONNECT_WAIT_MILLIS = 5_000;
    /** La mitad de {@code duplicate_window}: dentro de ella el broker descarta la segunda copia; mas alla, podria guardar dos. */
    static final long REPEAT_MAX_MILLIS = 60_000;
    static final long ACK_TIMEOUT_MILLIS = 5_000;

    static final String CODE_NOT_CONNECTED = "NOT_CONNECTED";
    static final String CODE_PUBLISH_UNKNOWN = "PUBLISH_UNKNOWN";

    private Publishing() {
    }

    /** Un intento, SIEMPRE con los mismos bytes y el mismo {@code Nats-Msg-Id}. */
    @FunctionalInterface
    interface Send {
        void send(long timeoutMillis) throws Exception;
    }

    /**
     * Un {@code publish()} que falla significa «no se ha publicado». La excepcion es un acuse que se pierde: el evento puede
     * estar guardado, y repetido por la aplicacion saldria con otro {@code id}, un segundo hecho que nadie puede deduplicar
     * (A-267). Por eso lo repite el SDK, y solo si al cabo de un minuto el broker sigue sin contestar dice que no lo sabe.
     *
     * <p>Sin conexion no se le entrega nada a jnats: lo guardaria para enviarlo al volver.
     */
    static void untilKnown(Send send, String subject, BooleanSupplier connected, BooleanSupplier closing,
                           long connectWaitMillis, long repeatMaxMillis, Consumer<String> warn) throws Exception {
        long start = System.nanoTime();
        if (!await(connected, closing, start + connectWaitMillis * 1_000_000)) {
            throw new FluxErrors.RetryableException("flux: sin conexion con el broker: NO se ha publicado nada en \""
                    + subject + "\". Se puede repetir sin riesgo (03-delivery.md §6).", CODE_NOT_CONNECTED);
        }
        long deadline = start + repeatMaxMillis * 1_000_000;
        for (int attempt = 0; ; attempt++) {
            try {
                long left = (deadline - System.nanoTime()) / 1_000_000;
                send.send(Math.max(1, Math.min(ACK_TIMEOUT_MILLIS, left)));
                return;
            } catch (InterruptedException | SecurityErrors.PermissionDeniedException e) {
                throw e;
            } catch (Exception e) {
                // «Nadie contesta» en el primer intento es que ningun stream captura el subject. Despues puede ser el
                // broker todavia arrancando: no dice nada del primero.
                if (rejected(e) || (attempt == 0 && notDelivered(e))) {
                    throw e;
                }
                if (attempt == 0) {
                    warn.accept("publicacion en \"" + subject + "\" sin acuse (" + e
                            + "): se repite con el mismo id hasta que el broker conteste");
                }
                pause(Math.min(100L << Math.min(attempt, 6), 5_000) + ThreadLocalRandom.current().nextInt(250),
                        deadline, closing);
                if (!await(connected, closing, deadline) || closing.getAsBoolean() || System.nanoTime() >= deadline) {
                    throw new FluxErrors.RetryableException("flux: la publicacion en \"" + subject + "\" se quedo sin "
                            + "acuse: PUEDE haberse publicado o no. Para poder repetirla sin crear un segundo hecho, "
                            + "publica con `externalKey` y `time`: el id sera el mismo (01-envelope.md §2.6.1).",
                            CODE_PUBLISH_UNKNOWN, e);
                }
            }
        }
    }

    /** El broker contesto que NO lo guardo. Un 503 de la API no lo dice: es «ahora no puedo». */
    private static boolean rejected(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof JetStreamApiException api) {
                return api.getErrorCode() != 503;
            }
        }
        return false;
    }

    private static boolean notDelivered(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof TimeoutException) {
                return false;
            }
            if (t instanceof JetStreamApiException || t instanceof IllegalStateException
                    || t.getMessage() != null && t.getMessage().contains("503 No Responders")) {
                return true;
            }
        }
        return false;
    }

    private static boolean await(BooleanSupplier connected, BooleanSupplier closing, long deadlineNanos)
            throws InterruptedException {
        while (!connected.getAsBoolean() && !closing.getAsBoolean() && System.nanoTime() < deadlineNanos) {
            Thread.sleep(25);
        }
        return connected.getAsBoolean();
    }

    private static void pause(long millis, long deadlineNanos, BooleanSupplier closing) throws InterruptedException {
        long end = Math.min(deadlineNanos, System.nanoTime() + millis * 1_000_000);
        while (System.nanoTime() < end && !closing.getAsBoolean()) {
            Thread.sleep(25);
        }
    }
}
