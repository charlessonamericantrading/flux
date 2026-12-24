/*
 * Utilidades de las pruebas de integracion: un logger que captura, esperas con condicion (no con sleeps a ciegas) y
 * lo que las pruebas comparten.
 */
package com.flux;

import static org.junit.jupiter.api.Assertions.fail;

import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamManagement;
import io.nats.client.api.ConsumerConfiguration;
import java.util.List;
import java.util.ResourceBundle;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

final class TestSupport {

    private TestSupport() {
        throw new AssertionError("clase de utilidad");
    }

    /** Un {@link System.Logger} que guarda lo que se le escribe, para comprobar lo que el SDK DICE. */
    static final class CapturingLogger implements System.Logger {
        final List<String> lines = new CopyOnWriteArrayList<>();

        @Override
        public String getName() {
            return "flux-test";
        }

        @Override
        public boolean isLoggable(Level level) {
            return true;
        }

        @Override
        public void log(Level level, ResourceBundle bundle, String msg, Throwable thrown) {
            lines.add(level + " " + msg);
        }

        @Override
        public void log(Level level, ResourceBundle bundle, String format, Object... params) {
            lines.add(level + " " + format);
        }

        /** Las lineas de nivel ERROR o WARNING que contienen {@code text}. */
        List<String> containing(String text) {
            return lines.stream().filter(l -> l.contains(text)).toList();
        }
    }

    /**
     * Crea un durable que se acaba de borrar. nats-server 2.14.5 contesta al borrado sin esperar a la escritura de estado que tenga a
     * medias, y esa escritura y la del durable nuevo comparten el fichero temporal: una de cada ~10 000 veces la creacion falla con
     * 10012 «rename …o.dat.tmp …: no such file or directory» y el durable NO queda creado (Apendice A, A-328). Se repite SOLO ese
     * error, y pocas veces: cualquier otro sale tal cual. {@code flux state resync} hace lo mismo.
     */
    static void recreateConsumer(JetStreamManagement jsm, String stream, ConsumerConfiguration config) throws Exception {
        for (int attempt = 1; ; attempt++) {
            try {
                jsm.addOrUpdateConsumer(stream, config);
                return;
            } catch (JetStreamApiException e) {
                boolean race = e.getApiErrorCode() == 10012 && String.valueOf(e.getMessage()).contains("no such file or directory");
                if (!race || attempt >= 5) {
                    throw e;
                }
                Thread.sleep(20L * attempt);
            }
        }
    }

    /** Espera a que se cumpla la condicion (hasta {@code millis}); devuelve si se cumplio. */
    static boolean until(long millis, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + millis * 1_000_000;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Thread.sleep(20);
        }
        return condition.getAsBoolean();
    }

    static void await(String what, long millis, BooleanSupplier condition) throws InterruptedException {
        if (!until(millis, condition)) {
            fail("no se cumplio en " + millis + " ms: " + what);
        }
    }

    /** Cuanto tarda algo, en ms. */
    static long timed(Runnable r) {
        long t0 = System.nanoTime();
        r.run();
        return (System.nanoTime() - t0) / 1_000_000;
    }
}
