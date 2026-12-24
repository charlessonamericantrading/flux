/*
 * Cada copia con replica propia tiene su durable, y `onSynced` llega aunque lo pendiente lo tuviera otra: 10-state.md §5.2 y §5.5.
 */
package com.flux;

import static com.flux.TestSupport.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.nats.client.api.StreamConfiguration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class ReplicaIntegrationTest {

    private static final String CONTRACT = "clientes.cliente.v1";

    private static Broker broker() throws Exception {
        Broker b = Broker.start();
        b.jsm.addStream(StreamConfiguration.builder().name("STATE_CLIENTES")
                .subjects("state.clientes.>").maxMessagesPerSubject(1).allowDirect(true).build());
        return b;
    }

    private static void put(FluxBus bus, String key) {
        bus.state().put(CONTRACT, key, Map.of("clienteId", key, "aggregateVersion", 1));
    }

    @Test
    void nombreDelDurableDeUnaCopia() {
        assertEquals("tienda-web__state_clientes_cliente_v1__R0",
                StateEnvelope.durableName("tienda-web", CONTRACT, null, 0));
        assertEquals("tienda-web__state_clientes_cliente_v1__acme__R999",
                StateEnvelope.durableName("tienda-web", CONTRACT, "acme", 999));
        assertThrows(IllegalArgumentException.class, () -> StateEnvelope.durableName("tienda-web", CONTRACT, null, 1000));
        assertThrows(IllegalArgumentException.class, () -> StateEnvelope.durableName("tienda-web", CONTRACT, null, -1));
    }

    @Test
    void cadaCopiaRecibeTodasLasClaves() throws Exception {
        try (Broker b = broker();
             FluxBus dueno = FluxBus.connect(b.options("crm-api").tenantId("acme"));
             FluxBus uno = FluxBus.connect(b.options("web-api"));
             FluxBus otro = FluxBus.connect(b.options("web-api"))) {
            for (int i = 0; i < 20; i++) {
                put(dueno, "cli-" + i);
            }
            Set<String> a = ConcurrentHashMap.newKeySet();
            Set<String> c = ConcurrentHashMap.newKeySet();
            uno.state().watch(CONTRACT, (ctx, e, d) -> a.add(e.key()), new FluxState.WatchOptions().replica(0));
            otro.state().watch(CONTRACT, (ctx, e, d) -> c.add(e.key()), new FluxState.WatchOptions().replica(1));
            await("las dos", 20_000, () -> a.size() == 20 && c.size() == 20);
        }
    }

    @Test
    void onSyncedLlegaAunqueLoPendienteLoTuvieraOtraCopia() throws Exception {
        try (Broker b = broker();
             FluxBus dueno = FluxBus.connect(b.options("crm-api").tenantId("acme"));
             FluxBus uno = FluxBus.connect(b.options("web-api"));
             FluxBus otro = FluxBus.connect(b.options("web-api"))) {
            put(dueno, "cli-1");
            CountDownLatch dentro = new CountDownLatch(1);
            CountDownLatch sigue = new CountDownLatch(1);
            uno.state().watch(CONTRACT, (ctx, e, d) -> {
                dentro.countDown();
                sigue.await();
            });
            assertTrue(dentro.await(10, TimeUnit.SECONDS));
            AtomicBoolean listo = new AtomicBoolean();
            otro.state().watch(CONTRACT, (ctx, e, d) -> { }, new FluxState.WatchOptions().onSynced(() -> listo.set(true)));
            Thread.sleep(3_000);
            assertTrue(!listo.get(), "lo que tiene la otra copia aun no esta procesado");
            sigue.countDown();
            await("onSynced", 10_000, listo::get);
        }
    }
}
