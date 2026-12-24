/*
 * Un publish() que falla no ha publicado; la unica excepcion dice que no lo sabe: 03-delivery.md §6.
 */
package com.flux;

import static com.flux.TestSupport.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class PublicarIntegrationTest {

    private static final String CREADO = "pedidos.pedido.v1.creado";

    private static final class Entorno implements AutoCloseable {
        final Broker broker = Broker.start();
        final Proxy proxy;
        final FluxBus bus;

        Entorno() throws Exception {
            proxy = new Proxy(Integer.parseInt(broker.url().substring(broker.url().lastIndexOf(':') + 1)));
            bus = FluxBus.connect(broker.options("pedidos-api").servers(proxy.url()));
            bus.publish(CREADO, Map.of("n", 0)); // crea el stream y lo deja comprobado
        }

        @Override
        public void close() throws Exception {
            proxy.up();
            bus.close();
            proxy.close();
            broker.close();
        }
    }

    @Test
    void sinConexionFallaYNoSePublicaDespues() throws Exception {
        try (Entorno e = new Entorno()) {
            e.proxy.down();
            await("se entera del corte", 5_000, () -> !e.bus.isConnected());
            e.bus.publishConnectWaitMillis = 1_000;
            FluxErrors.RetryableException error = assertThrows(FluxErrors.RetryableException.class,
                    () -> e.bus.publish(CREADO, Map.of("n", 1)));
            assertEquals("NOT_CONNECTED", error.code());
            e.proxy.up();
            await("reconecta", 15_000, e.bus::isConnected);
            Thread.sleep(1_000);
            assertEquals(1, e.broker.messages("EVT_PEDIDOS"), "lo que fallo no se envia al volver");
        }
    }

    @Test
    void esperaUnaReconexionRapida() throws Exception {
        try (Entorno e = new Entorno()) {
            e.proxy.down();
            await("se entera del corte", 5_000, () -> !e.bus.isConnected());
            CompletableFuture.delayedExecutor(1, TimeUnit.SECONDS).execute(e.proxy::up);
            e.bus.publish(CREADO, Map.of("n", 1));
            assertEquals(2, e.broker.messages("EVT_PEDIDOS"));
        }
    }

    @Test
    void unAcusePerdidoSeResuelveRepitiendoElMismoId() throws Exception {
        try (Entorno e = new Entorno()) {
            e.proxy.mute();
            CompletableFuture<FluxEvent> publicado = CompletableFuture.supplyAsync(() -> e.bus.publish(CREADO, Map.of("n", 1)));
            await("llego al broker", 5_000, () -> e.broker.messages("EVT_PEDIDOS") == 2);
            e.proxy.cut();
            publicado.get(30, TimeUnit.SECONDS);
            assertEquals(2, e.broker.messages("EVT_PEDIDOS"), "una sola copia");
        }
    }

    @Test
    void siElBrokerNoContestaSeDiceQueNoSeSabe() throws Exception {
        try (Entorno e = new Entorno()) {
            e.proxy.mute();
            e.bus.publishRepeatMaxMillis = 7_000;
            long inicio = System.nanoTime();
            FluxErrors.RetryableException error = assertThrows(FluxErrors.RetryableException.class,
                    () -> e.bus.publish(CREADO, Map.of("n", 1)));
            assertEquals("PUBLISH_UNKNOWN", error.code(), error.getMessage());
            assertTrue(System.nanoTime() - inicio < 12_000_000_000L);
            e.proxy.cut();
        }
    }
}
