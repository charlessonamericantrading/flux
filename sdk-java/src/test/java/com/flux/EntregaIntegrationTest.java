/*
 * El consumo pide lo que procesa y no pierde el plazo de nada de lo que tiene en la mano: 03-delivery.md §2.3.
 */
package com.flux;

import static com.flux.TestSupport.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flux.TestSupport.CapturingLogger;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.ConsumerInfo;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class EntregaIntegrationTest {

    private static final String CREADO = "pedidos.pedido.v1.creado";
    private static final String STREAM = "EVT_PEDIDOS";
    private static final String DURABLE = "facturacion-api__pedidos_pedido_v1_creado";

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    void elLoteCabeEnUnSegundoDeTrabajo() {
        assertEquals(1, PullLoop.nextBatch(-1));
        assertEquals(1, PullLoop.nextBatch(5_000));
        assertEquals(2, PullLoop.nextBatch(500));
        assertEquals(100, PullLoop.nextBatch(10));
        assertEquals(100, PullLoop.nextBatch(0));
    }

    @Test
    void alArrancarPideUnoYNoRetieneLoQueNoEstaProcesando() throws Exception {
        try (Broker b = Broker.start();
             FluxBus dueno = FluxBus.connect(b.options("pedidos-api"));
             FluxBus fact = FluxBus.connect(b.options("facturacion-api"))) {
            for (int i = 0; i < 20; i++) {
                dueno.publish(CREADO, Map.of("n", i));
            }
            CountDownLatch dentro = new CountDownLatch(1);
            CountDownLatch sigue = new CountDownLatch(1);
            AtomicInteger ejecuciones = new AtomicInteger();
            AtomicInteger enVuelo = new AtomicInteger();
            fact.subscribe(CREADO, (ctx, e, d) -> {
                ejecuciones.incrementAndGet();
                dentro.countDown();
                sigue.await();
                enVuelo.accumulateAndGet((int) b.consumer(STREAM, DURABLE).getNumAckPending(), Math::max);
                Thread.sleep(200);
            });
            assertTrue(dentro.await(10, TimeUnit.SECONDS));
            sleep(500);
            assertEquals(1, b.consumer(STREAM, DURABLE).getNumAckPending(), "solo lo que procesa");
            sigue.countDown();
            await("los 20", 20_000, () -> ejecuciones.get() == 20);
            // Con un handler de 200 ms el lote es de unos 5, no los 500 de la libreria.
            assertTrue(enVuelo.get() <= 6, "en vuelo: " + enVuelo.get());
        }
    }

    @Test
    @Timeout(120) // el handler lento dura mas que `ack_wait`
    void elWipCubreTodoLoQueSeTieneEnLaMano() throws Exception {
        try (Broker b = Broker.start();
             FluxBus dueno = FluxBus.connect(b.options("pedidos-api"));
             FluxBus uno = FluxBus.connect(b.options("facturacion-api"));
             FluxBus otro = FluxBus.connect(b.options("facturacion-api"))) {
            for (int i = 0; i < 40; i++) {
                dueno.publish(CREADO, Map.of("n", i));
            }
            Map<String, AtomicInteger> vistos = new ConcurrentHashMap<>();
            CountDownLatch lento = new CountDownLatch(1);
            AtomicInteger enElOtro = new AtomicInteger();
            uno.subscribe(CREADO, (ctx, e, d) -> {
                vistos.computeIfAbsent(e.id(), k -> new AtomicInteger()).incrementAndGet();
                if (vistos.size() == 11) {
                    lento.countDown();
                    Thread.sleep(36_000); // mas que ack_wait (30 s), con 29 ya entregados esperando detras
                }
            });
            assertTrue(lento.await(10, TimeUnit.SECONDS));
            assertEquals(30, b.consumer(STREAM, DURABLE).getNumAckPending(), "la premisa: hay 29 sin empezar en la mano");
            otro.subscribe(CREADO, (ctx, e, d) -> enElOtro.incrementAndGet());
            await("los 40", 60_000, () -> vistos.size() == 40);
            assertEquals(0, enElOtro.get(), "a la otra copia no le llega nada de lo que la primera tiene en la mano");
            assertTrue(vistos.values().stream().allMatch(v -> v.get() == 1), "sin repeticiones");
        }
    }

    @Test
    void unDurableBorradoSeReabreYSeAvisa() throws Exception {
        CapturingLogger log = new CapturingLogger();
        try (Broker b = Broker.start();
             FluxBus dueno = FluxBus.connect(b.options("pedidos-api"));
             FluxBus fact = FluxBus.connect(b.options("facturacion-api").logger(log))) {
            AtomicInteger ejecuciones = new AtomicInteger();
            fact.subscribe(CREADO, (ctx, e, d) -> ejecuciones.incrementAndGet());
            dueno.publish(CREADO, Map.of("n", 1));
            await("el primero", 10_000, () -> ejecuciones.get() == 1);
            ConsumerInfo info = b.consumer(STREAM, DURABLE);
            b.jsm.deleteConsumer(STREAM, DURABLE);
            await("el aviso", 20_000, () -> !log.containing("se borro con la suscripcion").isEmpty());
            sleep(1_000);
            b.jsm.addOrUpdateConsumer(STREAM, ConsumerConfiguration.builder(info.getConsumerConfiguration()).build());
            dueno.publish(CREADO, Map.of("n", 2));
            await("tras reabrir", 20_000, () -> ejecuciones.get() >= 3);
        }
    }
    @Test
    void unDurableRecreadoConOtroFiltroNoSeConsume() throws Exception {
        CapturingLogger log = new CapturingLogger();
        try (Broker b = Broker.start();
             FluxBus dueno = FluxBus.connect(b.options("pedidos-api"));
             FluxBus fact = FluxBus.connect(b.options("facturacion-api").logger(log))) {
            AtomicInteger ejecuciones = new AtomicInteger();
            fact.subscribe(CREADO, (ctx, e, d) -> ejecuciones.incrementAndGet());
            ConsumerInfo info = b.consumer(STREAM, DURABLE);
            b.jsm.deleteConsumer(STREAM, DURABLE);
            await("el aviso", 20_000, () -> !log.containing("se borro con la suscripcion").isEmpty());
            b.jsm.addOrUpdateConsumer(STREAM, ConsumerConfiguration.builder(info.getConsumerConfiguration())
                    .filterSubject("pedidos.pedido.v1.anulado").build());
            dueno.publish("pedidos.pedido.v1.anulado", Map.of("n", 1));
            await("se dice por que", 20_000, () -> !log.containing("filter_subject").isEmpty());
            sleep(1_000);
            assertEquals(0, ejecuciones.get(), "lo que no se pidio no llega al handler");
        }
    }

}
