/*
 * El bucle de consumo, uno para eventos y estado.
 * Contrato normativo: specification/03-delivery.md §2.3 y §2.5
 *
 * No se usa `ConsumerContext.consume()` de jnats 2.20.5 (A-290): pide 500 mensajes de golpe y los guarda en el cliente, con
 * `ack_wait` corriendo; `stop()` no los devuelve; y si el durable se borra deja de recibir sin decirlo ni recuperarse. Aqui
 * se pide por lotes que quepan en ~1 s de trabajo, TODO lo que se tiene en la mano recibe `WIP`, y al parar se devuelve.
 */
package com.flux;

import io.nats.client.Connection;
import io.nats.client.Dispatcher;
import io.nats.client.Message;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

final class PullLoop {

    static final int MAX_BATCH = 100;
    static final double TARGET_BATCH_MILLIS = 1_000;
    static final long EXPIRES_MILLIS = 30_000;
    /** A los tres que faltan se da la peticion por perdida: 12 s, dentro de los 15 s de 03-delivery.md §2.3 (A-285). */
    static final long HEARTBEAT_MILLIS = 4_000;
    static final long SHUTDOWN_WAIT_MILLIS = 25_000;
    /** Lo que se espera a lo que ya viaja cuando se deja de pedir: un viaje de ida y vuelta, con tope. */
    private static final long IN_FLIGHT_WAIT_MILLIS = 2_000;

    /** Comprueba el durable al reabrir: uno recreado con otro filtro entregaria lo que no se pidio, sin error. */
    @FunctionalInterface
    interface Verify {
        void verify() throws Exception;
    }

    private final Connection nc;
    private final String stream;
    private final String durable;
    private final String what;
    private final Consumer<Message> dispatch;
    private final Verify verify;
    private final ScheduledExecutorService scheduler;
    private final long ackWaitMillis;
    private final BiConsumer<System.Logger.Level, String> log;

    /** Lo entregado y sin empezar, y los avisos de la peticion en curso. */
    private final LinkedBlockingDeque<Message> queue = new LinkedBlockingDeque<>();
    private final Object lock = new Object();
    private volatile Message active;
    private volatile boolean stopped;
    private Dispatcher dispatcher;
    private String inbox;
    private Thread worker;
    private ScheduledFuture<?> wip;
    private double averageMillis = -1;
    private long pull;

    PullLoop(Connection nc, String stream, String durable, String what, Consumer<Message> dispatch, Verify verify,
             ScheduledExecutorService scheduler, BiConsumer<System.Logger.Level, String> log) {
        this.nc = nc;
        this.stream = stream;
        this.durable = durable;
        this.what = what;
        this.dispatch = dispatch;
        this.verify = verify;
        this.scheduler = scheduler;
        this.ackWaitMillis = Protocol.DEFAULT_ACK_WAIT.toMillis();
        this.log = log;
    }

    /** El siguiente lote: lo que cabe en ~1 s. 1 mientras no se sabe cuanto tarda el handler. */
    static int nextBatch(double averageMillis) {
        if (averageMillis < 0) {
            return 1;
        }
        return (int) Math.min(MAX_BATCH, Math.max(1, Math.floor(TARGET_BATCH_MILLIS / Math.max(averageMillis, 0.001))));
    }

    boolean isStopped() {
        return stopped;
    }

    /** Si hay un handler en curso. */
    boolean isBusy() {
        return active != null;
    }

    void start() {
        inbox = nc.createInbox();
        dispatcher = nc.createDispatcher(m -> {
            synchronized (lock) {
                queue.add(m);
                lock.notifyAll();
            }
        });
        dispatcher.setPendingLimits(-1, -1);
        dispatcher.subscribe(inbox + ".*");
        // Cada ack_wait/2 y por TODO lo que hay en la mano.
        wip = scheduler.scheduleAtFixedRate(this::extend, ackWaitMillis / 2, ackWaitMillis / 2, TimeUnit.MILLISECONDS);
        worker = new Thread(this::run, "flux-pull-" + durable);
        worker.setDaemon(true);
        worker.start();
    }

    private void extend() {
        List<Message> held;
        synchronized (lock) { // un mensaje pasa de la cola a `active` bajo el cerrojo: sin el, no se veria en ninguno
            held = new ArrayList<>(queue);
            if (active != null) {
                held.add(active);
            }
        }
        for (Message m : held) {
            if (!m.isStatusMessage()) {
                try {
                    m.inProgress();
                } catch (RuntimeException ignored) {
                    // ya esta resuelto, o no hay conexion
                }
            }
        }
    }

    private void run() {
        while (!stopped) {
            try {
                if (nc.getStatus() == Connection.Status.CLOSED) {
                    log.accept(System.Logger.Level.ERROR, "la conexion se cerro sin pedirlo: " + what + " deja de consumir.");
                    return;
                }
                if (nc.getStatus() != Connection.Status.CONNECTED) {
                    sleep(100);
                    continue;
                }
                String cause = batch();
                if (cause != null && !stopped) {
                    reopen(cause);
                }
            } catch (InterruptedException e) {
                // El SDK no interrumpe este hilo: es un plazo del usuario que llega tarde. Se para con `stopped` (A-294).
            } catch (RuntimeException e) {
                log.accept(System.Logger.Level.ERROR, "fallo inesperado en el consumo con " + what + ": " + e + ". Se sigue.");
                pause();
            }
        }
    }

    /** Pide un lote y lo procesa. Devuelve por que se interrumpio el consumo, o {@code null} si no se interrumpio. */
    private String batch() throws InterruptedException {
        int size = nextBatch(averageMillis);
        String reply = inbox + "." + (++pull);
        long reconnects = nc.getStatistics().getReconnects();
        String body = "{\"batch\":" + size + ",\"expires\":" + Duration.ofMillis(EXPIRES_MILLIS).toNanos()
                + ",\"idle_heartbeat\":" + Duration.ofMillis(HEARTBEAT_MILLIS).toNanos() + "}";
        nc.publish("$JS.API.CONSUMER.MSG.NEXT." + stream + "." + durable, reply, body.getBytes(StandardCharsets.UTF_8));
        int received = 0;
        long heard = System.nanoTime();
        while (!stopped && received < size) {
            Message m;
            synchronized (lock) {
                if (stopped) {
                    return null;
                }
                if (queue.isEmpty()) {
                    lock.wait(100);
                }
                // Solo se saca bajo el cerrojo y sin haber pedido la parada: lo demas lo devuelve `beginStop`.
                m = stopped ? null : queue.poll();
                if (m != null && !m.isStatusMessage()) {
                    active = m;
                }
            }
            if (m == null) {
                if (nc.getStatus() != Connection.Status.CONNECTED || nc.getStatistics().getReconnects() != reconnects) {
                    return null; // el broker olvido la peticion: se pide otra
                }
                if (System.nanoTime() - heard > TimeUnit.MILLISECONDS.toNanos(3 * HEARTBEAT_MILLIS)) {
                    return "no llegan los latidos del broker";
                }
                continue;
            }
            heard = System.nanoTime();
            if (m.isStatusMessage()) {
                int code = m.getStatus().getCode();
                if (code == 100 || !reply.equals(m.getSubject())) {
                    continue; // latido, o el final de una peticion anterior
                }
                String text = code + " " + m.getStatus().getMessage();
                if (code == 404 || code == 503 || code == 409 && text.contains("Deleted")) {
                    return text;
                }
                if (code != 408) {
                    log.accept(System.Logger.Level.WARNING, "el consumo con " + what + " recibio " + text);
                    sleep(250);
                }
                return null;
            }
            received++;
            process(m);
            heard = System.nanoTime();
        }
        return null;
    }

    private void process(Message m) {
        long start = System.nanoTime();
        try {
            dispatch.accept(m);
        } catch (Throwable t) {
            // Un consumidor muerto con la conexion viva parece sano. El mensaje no se confirma: se deja reentregar.
            log.accept(System.Logger.Level.ERROR, "fallo inesperado despachando " + what + ": " + t
                    + ". Si no llego a confirmarse, sera reentregado.");
        } finally {
            active = null;
            Thread.interrupted();
        }
        double millis = (System.nanoTime() - start) / 1e6;
        averageMillis = averageMillis < 0 ? millis : averageMillis * 0.7 + millis * 0.3;
    }

    /** El durable se borro, el stream cambio de lider, JetStream no contesta… Se reabre con espera creciente, diciendolo. */
    private void reopen(String cause) throws InterruptedException {
        boolean deleted = cause.startsWith("503") || cause.contains("Deleted") || cause.startsWith("404");
        log.accept(System.Logger.Level.WARNING, deleted
                ? "el durable " + durable + " se borro con " + what + " abierto (¿`flux state resync`?; el broker contesto "
                        + cause + "): se vuelve a abrir el consumo cuando exista de nuevo."
                : "se interrumpio el consumo con " + what + " (" + durable + "): " + cause + ". Se vuelve a abrir.");
        String last = cause;
        for (int attempt = 1; !stopped && nc.getStatus() != Connection.Status.CLOSED; attempt++) {
            sleep(Math.min(5_000, 100L << Math.min(attempt - 1, 6)));
            if (stopped) {
                break;
            }
            try {
                verify.verify();
                log.accept(System.Logger.Level.WARNING, "consumo de " + durable + " reabierto (intento " + attempt + ").");
                return;
            } catch (Exception e) {
                // La primera vez, cada 10 y SIEMPRE que cambia la causa: un durable recreado con otra config no es «aun no existe».
                String reason = e.getMessage() == null ? e.toString() : e.getMessage();
                if (attempt == 1 || attempt % 10 == 0 || !reason.equals(last)) {
                    log.accept(System.Logger.Level.WARNING, "no se pudo reabrir el consumo de " + durable + " (intento "
                            + attempt + "): " + reason + ". Se reintenta.");
                    last = reason;
                }
            }
        }
        if (stopped) {
            log.accept(System.Logger.Level.WARNING, what + " se cerro sin haber podido reabrir el consumo de " + durable);
        }
    }

    private static void pause() {
        try {
            Thread.sleep(500);
        } catch (InterruptedException e) {
            // se sigue igual
        }
    }

    /** Duerme a trozos para que la parada no espere. */
    private void sleep(long millis) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        while (!stopped && System.nanoTime() < end) {
            Thread.sleep(Math.min(50, millis));
        }
    }

    /**
     * Deja de pedir y devuelve lo que se tenia sin empezar, para que otra copia lo tome ya (03-delivery.md §2.5). No
     * espera al handler en curso: eso es {@link #await}.
     */
    void beginStop() {
        synchronized (lock) {
            if (stopped) {
                return;
            }
            stopped = true;
            lock.notifyAll();
        }
        if (dispatcher != null) {
            // La baja ANTES de los `nak`: al reves, el broker nos devolveria lo que soltamos. `drain` sigue escuchando un
            // viaje de ida y vuelta, asi que recoge lo que aun viajaba (A-274, A-291).
            try {
                if (nc.getStatus() == Connection.Status.CONNECTED) {
                    dispatcher.drain(Duration.ofMillis(IN_FLIGHT_WAIT_MILLIS))
                            .get(IN_FLIGHT_WAIT_MILLIS, TimeUnit.MILLISECONDS);
                } else {
                    nc.closeDispatcher(dispatcher);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                log.accept(System.Logger.Level.DEBUG, "al dejar de pedir en " + what + ": " + e);
            }
        }
        for (Message m = queue.poll(); m != null; m = queue.poll()) {
            if (!m.isStatusMessage()) {
                try {
                    m.nak();
                } catch (RuntimeException ignored) {
                    // sin conexion no hay a quien devolverlo: caducara su ack_wait
                }
            }
        }
    }

    /**
     * Espera al handler en curso y a su {@code ack}, hasta {@code deadlineNanos}. Quien para desde su propio handler no
     * se espera a si mismo.
     */
    void await(long deadlineNanos) {
        if (worker != null && worker != Thread.currentThread()) {
            try {
                long left = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
                worker.join(Math.max(1, left));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (worker.isAlive()) {
                log.accept(System.Logger.Level.WARNING, "el handler de " + what + " sigue en marcha despues de pedir la "
                        + "parada: se cierra sin esperarlo. Si no llega a confirmar, el mensaje se reentregara "
                        + "(03-delivery.md §2.5).");
            }
        }
        if (wip != null) {
            wip.cancel(false);
        }
    }

    void stop() {
        beginStop();
        await(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(SHUTDOWN_WAIT_MILLIS));
    }
}
