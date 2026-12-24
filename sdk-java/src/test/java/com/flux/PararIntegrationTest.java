/*
 * Parar no retiene lo que otra copia puede tomar ya, y «conectado» es ahora: 03-delivery.md §2.5 y §6.
 */
package com.flux;

import static com.flux.TestSupport.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.nats.client.Connection;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class PararIntegrationTest {

    private static final String CREADO = "pedidos.pedido.v1.creado";

    @Test
    void closeEsperaAlHandlerYDevuelveLoNoEmpezado() throws Exception {
        try (Broker b = Broker.start(); FluxBus dueno = FluxBus.connect(b.options("pedidos-api"))) {
            for (int i = 0; i < 40; i++) {
                dueno.publish(CREADO, Map.of("n", i));
            }
            Set<String> uno = ConcurrentHashMap.newKeySet();
            CountDownLatch lento = new CountDownLatch(1);
            AtomicBoolean termino = new AtomicBoolean();
            FluxBus primero = FluxBus.connect(b.options("facturacion-api"));
            primero.subscribe(CREADO, (ctx, e, d) -> {
                uno.add(e.id());
                if (uno.size() == 11) {
                    lento.countDown();
                    Thread.sleep(2_000);
                    termino.set(true);
                }
            });
            assertTrue(lento.await(10, TimeUnit.SECONDS));
            primero.close();
            assertTrue(termino.get(), "close() espera al handler en curso");
            assertEquals(11, uno.size(), "no empieza nada mas");
            Set<String> otro = ConcurrentHashMap.newKeySet();
            try (FluxBus segundo = FluxBus.connect(b.options("facturacion-api"))) {
                segundo.subscribe(CREADO, (ctx, e, d) -> otro.add(e.id()));
                // Antes de ack_wait (30 s): se devolvieron, no caducaron.
                await("los 29 devueltos", 10_000, () -> otro.size() == 29);
                Thread.sleep(500);
                assertEquals(29, otro.size(), "el que estaba en curso se confirmo");
            }
        }
    }

    @Test
    void loQueAunViajabaTambienSeDevuelve() throws Exception {
        try (Broker b = Broker.start(); FluxBus dueno = FluxBus.connect(b.options("pedidos-api"))) {
            for (int i = 0; i < 600; i++) {
                dueno.publish(CREADO, Map.of("n", i));
            }
            Set<String> vistos = ConcurrentHashMap.newKeySet();
            for (int ronda = 0; ronda < 4; ronda++) {
                FluxBus bus = FluxBus.connect(b.options("facturacion-api"));
                AtomicInteger aqui = new AtomicInteger();
                CountDownLatch basta = new CountDownLatch(1);
                bus.subscribe(CREADO, (ctx, e, d) -> {
                    vistos.add(e.id());
                    if (aqui.incrementAndGet() == 2) {
                        basta.countDown(); // justo al pedir el primer lote grande
                    }
                });
                assertTrue(basta.await(10, TimeUnit.SECONDS));
                bus.close();
            }
            try (FluxBus ultimo = FluxBus.connect(b.options("facturacion-api"))) {
                ultimo.subscribe(CREADO, (ctx, e, d) -> vistos.add(e.id()));
                await("los 600, sin esperar a ack_wait", 15_000, () -> vistos.size() == 600);
            }
        }
    }

    /** Lo peor para ver un corte que no se nota al instante: tres PING de 10 s (A-293), y margen. */
    private static final long CORTE_MILLIS = 35_000;

    @Test
    void laCaidaYLaVueltaSeVenYCloseTerminaSinBroker() throws Exception {
        try (Broker b = Broker.start();
             Proxy proxy = new Proxy(Integer.parseInt(b.url().substring(b.url().lastIndexOf(':') + 1)))) {
            InMemoryMetrics m = new InMemoryMetrics();
            FluxBus bus = FluxBus.connect(b.options("facturacion-api").servers(proxy.url()).metrics(m));
            bus.subscribe(CREADO, (ctx, e, d) -> { });
            assertEquals(1, estado(m));
            proxy.down();
            await("reconectando", CORTE_MILLIS, () -> estado(m) == 2);
            assertTrue(!bus.isConnected());
            proxy.up();
            await("conectado", 15_000, () -> estado(m) == 1);
            assertEquals(FluxBus.PING_INTERVAL, bus.connection.getOptions().getPingInterval());
            // Un corte a los pocos ms de reconectar no lo ve jnats hasta el siguiente PING (A-293): aqui se prueba otra cosa.
            Thread.sleep(500);
            proxy.down();
            await("reconectando", CORTE_MILLIS, () -> estado(m) == 2);
            long inicio = System.nanoTime();
            bus.close();
            assertTrue(System.nanoTime() - inicio < 6_000_000_000L, "close() con el broker caido");
            assertEquals(Connection.Status.CLOSED, bus.connection.getStatus(), "deja de reconectar");
            assertEquals(0, estado(m));
        }
    }

    private static int estado(InMemoryMetrics m) {
        for (String line : m.render().split("\n")) {
            if (line.startsWith("flux_connection_state")) {
                return (int) Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1));
            }
        }
        return -1;
    }
}
