/*
 * El consumo pide lo que procesa y no pierde el plazo de nada de lo que tiene en la mano: 03-delivery.md §2.3.
 */
package com.flux;

import static com.flux.TestSupport.await;
import static com.flux.TestSupport.recreateConsumer;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flux.TestSupport.CapturingLogger;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.StreamConfiguration;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class EntregaIntegrationTest {

    private static final String CREADO = "pedidos.pedido.v1.creado";
    private static final String STREAM = "EVT_PEDIDOS";
    private static final String DURABLE = "facturacion-api__pedidos_pedido_v1_creado";

    /**
     * El aviso de un durable borrado: casi siempre al instante. Si el borrado coincide con una peticion nueva, nadie la
     * contesta y lo delata el latido, en 12 s y con el otro texto (A-285).
     */
    private static boolean seInterrumpio(CapturingLogger log) {
        return !log.containing("se borro con").isEmpty() || !log.containing("se interrumpio el consumo").isEmpty();
    }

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
            // Ejecuciones por evento, entre las DOS copias: cuantos se lleva cada una depende de la maquina.
            Map<String, AtomicInteger> ejecuciones = new ConcurrentHashMap<>();
            AtomicInteger deUno = new AtomicInteger();
            CountDownLatch lento = new CountDownLatch(1);
            uno.subscribe(CREADO, (ctx, e, d) -> {
                ejecuciones.computeIfAbsent(e.id(), k -> new AtomicInteger()).incrementAndGet();
                if (deUno.incrementAndGet() > 10 && lento.getCount() > 0) {
                    Thread.sleep(100); // que el broker apunte los ack anteriores
                    // Se hace lento cuando tiene otro detras: el ultimo de un lote no tendria ninguno.
                    if (b.consumer(STREAM, DURABLE).getNumAckPending() >= 2) {
                        lento.countDown();
                        Thread.sleep(36_000); // mas que ack_wait (30 s), con lo ya entregado esperando detras
                    }
                }
            });
            assertTrue(lento.await(20, TimeUnit.SECONDS), "la premisa: alguno sin empezar en la mano");
            otro.subscribe(CREADO, (ctx, e, d) ->
                    ejecuciones.computeIfAbsent(e.id(), k -> new AtomicInteger()).incrementAndGet());
            await("todo confirmado", 90_000, () -> {
                try {
                    ConsumerInfo info = b.consumer(STREAM, DURABLE);
                    return info.getNumPending() == 0 && info.getNumAckPending() == 0;
                } catch (Exception e) {
                    return false;
                }
            });
            assertEquals(40, ejecuciones.size(), "se procesan los 40");
            assertTrue(ejecuciones.values().stream().allMatch(v -> v.get() == 1), "ninguno dos veces: " + ejecuciones);
        }
    }

    @Test
    void cadaPeticionLlevaLatidoYUnaPerdidaSeNotaEn15s() throws Exception {
        try (Broker b = Broker.start(); FluxBus fact = FluxBus.connect(b.options("facturacion-api"))) {
            List<String> peticiones = new CopyOnWriteArrayList<>();
            b.nc.createDispatcher(m -> {
                String cuerpo = new String(m.getData(), StandardCharsets.UTF_8);
                if (cuerpo.contains("\"batch\"")) { // no la sonda de permisos
                    peticiones.add(cuerpo);
                }
            }).subscribe("$JS.API.CONSUMER.MSG.NEXT.>");
            b.nc.flush(Duration.ofSeconds(2));
            fact.subscribe(CREADO, (ctx, e, d) -> { });
            await("la peticion", 5_000, () -> !peticiones.isEmpty());
            long latido = Envelope.mapper().readTree(peticiones.get(0)).path("idle_heartbeat").asLong() / 1_000_000;
            // El bucle espera a que falten tres, y lo mira cada 100 ms.
            assertTrue(latido > 0 && 3 * latido + 100 < 15_000, "latido de " + latido + " ms");
        }
    }

    @Test
    void trasUnCorteOUnBrokerQueCallaSeVuelveARecibir() throws Exception {
        CapturingLogger log = new CapturingLogger();
        try (Broker b = Broker.start();
             Proxy proxy = new Proxy(Integer.parseInt(b.url().substring(b.url().lastIndexOf(':') + 1)));
             FluxBus dueno = FluxBus.connect(b.options("pedidos-api"));
             FluxBus fact = FluxBus.connect(b.options("facturacion-api").servers(proxy.url()).logger(log))) {
            AtomicInteger ejecuciones = new AtomicInteger();
            fact.subscribe(CREADO, (ctx, e, d) -> ejecuciones.incrementAndGet());
            dueno.publish(CREADO, Map.of("n", 1));
            await("el primero", 10_000, () -> ejecuciones.get() == 1);

            // El broker olvida la peticion con la conexion: se pide otra al volver, sin esperar a los latidos.
            proxy.cut();
            sleep(500); // lo que tarda en volver
            dueno.publish(CREADO, Map.of("n", 2));
            await("tras el corte", 8_000, () -> ejecuciones.get() == 2);

            // La conexion sigue viva y no llega nada: lo unico que lo delata son los latidos.
            proxy.mute();
            await("el aviso", 15_000, () -> !log.containing("no llegan los latidos").isEmpty());
            assertEquals(2, ejecuciones.get());
            proxy.cut();
            dueno.publish(CREADO, Map.of("n", 3));
            await("vuelve", 20_000, () -> ejecuciones.get() == 3);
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
            await("el aviso", 20_000, () -> seInterrumpio(log));
            sleep(1_000);
            b.jsm.addOrUpdateConsumer(STREAM, ConsumerConfiguration.builder(info.getConsumerConfiguration()).build());
            dueno.publish(CREADO, Map.of("n", 2));
            await("tras reabrir", 20_000, () -> ejecuciones.get() >= 3);
        }
    }
    @Test
    void subscribeRechazaUnDurableConDosFiltrosOSinNinguno() throws Exception {
        try (Broker b = Broker.start(); FluxBus fact = FluxBus.connect(b.options("facturacion-api"))) {
            String durable = "facturacion-api__pedidos_pedido_v1_creado";
            fact.subscribe(CREADO, (ctx, e, d) -> { }).unsubscribe();
            ConsumerConfiguration bueno = b.consumer("EVT_PEDIDOS", durable).getConsumerConfiguration();
            for (List<String> filtros : List.of(List.of(CREADO, "pedidos.pedido.v1.cancelado"), List.<String>of())) {
                b.jsm.deleteConsumer("EVT_PEDIDOS", durable);
                ConsumerConfiguration.Builder c = ConsumerConfiguration.builder(bueno).filterSubject(null);
                if (!filtros.isEmpty()) {
                    c.filterSubjects(filtros);
                }
                recreateConsumer(b.jsm, "EVT_PEDIDOS", c.build());
                assertEquals(filtros.size(), b.consumer("EVT_PEDIDOS", durable).getConsumerConfiguration()
                        .getFilterSubjects() == null ? 0
                        : b.consumer("EVT_PEDIDOS", durable).getConsumerConfiguration().getFilterSubjects().size());
                assertThrows(ConsumerConfigMismatchException.class, () -> fact.subscribe(CREADO, (ctx, e, d) -> { }),
                        "filtros " + filtros);
            }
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
            await("el aviso", 20_000, () -> seInterrumpio(log));
            b.jsm.addOrUpdateConsumer(STREAM, ConsumerConfiguration.builder(info.getConsumerConfiguration())
                    .filterSubject("pedidos.pedido.v1.anulado").build());
            dueno.publish("pedidos.pedido.v1.anulado", Map.of("n", 1));
            await("se dice por que", 20_000, () -> !log.containing("filter_subject").isEmpty());
            sleep(1_000);
            assertEquals(0, ejecuciones.get(), "lo que no se pidio no llega al handler");
        }
    }

    @Test
    void unDurableDeEstadoRecreadoConElFiltroDeOtroTenantNoSeConsume() throws Exception {
        CapturingLogger log = new CapturingLogger();
        try (Broker b = Broker.start()) {
            b.jsm.addStream(StreamConfiguration.builder().name("STATE_CLIENTES")
                    .subjects("state.clientes.>").maxMessagesPerSubject(1).allowDirect(true).build());
            try (FluxBus crm = FluxBus.connect(b.options("crm-api").tenantId("globex"));
                 FluxBus web = FluxBus.connect(b.options("web-api").tenantId("acme").logger(log))) {
                AtomicInteger vistos = new AtomicInteger();
                web.state().watch("clientes.cliente.v1", (ctx, e, d) -> vistos.incrementAndGet());
                String durable = "web-api__state_clientes_cliente_v1__acme";
                ConsumerInfo info = b.consumer("STATE_CLIENTES", durable);
                b.jsm.deleteConsumer("STATE_CLIENTES", durable);
                await("el aviso", 20_000, () -> seInterrumpio(log));
                b.jsm.addOrUpdateConsumer("STATE_CLIENTES", ConsumerConfiguration.builder(info.getConsumerConfiguration())
                        .filterSubject("state.clientes.cliente.v1.globex.*").build());
                crm.state().put("clientes.cliente.v1", "cli-1", Map.of("clienteId", "cli-1", "aggregateVersion", 1));
                await("se dice por que", 20_000, () -> !log.containing("filter_subject").isEmpty());
                sleep(1_000);
                assertEquals(0, vistos.get(), "las claves de otro tenant no llegan al handler");
            }
        }
    }

}
