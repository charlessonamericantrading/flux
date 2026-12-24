/*
 * El bus envuelve el sumidero de quien usa el SDK (un durable por tenant): nada de lo que se mide puede quedarse en el
 * envoltorio — 08-observability.md §2.
 */
package com.flux;

import static com.flux.TestSupport.await;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.nats.client.api.StreamConfiguration;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class MetricasBusIntegrationTest {

    @Test
    void lasSeriesDeEstadoYDeRpcLleganAlSumideroDelUsuario() throws Exception {
        try (Broker b = Broker.start()) {
            b.jsm.addStream(StreamConfiguration.builder().name("STATE_CLIENTES")
                    .subjects("state.clientes.>").maxMessagesPerSubject(1).allowDirect(true).build());
            InMemoryMetrics dueno = new InMemoryMetrics();
            InMemoryMetrics cliente = new InMemoryMetrics();
            try (FluxBus crm = FluxBus.connect(b.options("crm-api").tenantId("acme").metrics(dueno));
                 FluxBus web = FluxBus.connect(b.options("web-api").tenantId("acme").metrics(cliente))) {
                crm.state().put("clientes.cliente.v1", "cli-1", Map.of("clienteId", "cli-1", "aggregateVersion", 1));
                AtomicInteger vistos = new AtomicInteger();
                web.state().watch("clientes.cliente.v1", (ctx, e, d) -> vistos.incrementAndGet());
                await("el estado", 10_000, () -> vistos.get() == 1);
                crm.respond("clientes.cliente.v1.obtener", (d, c) -> Map.of("ok", true));
                web.request("clientes.cliente.v1.obtener", Map.of("clienteId", "cli-1"));

                ve(dueno, "flux_state_writes_total");
                ve(cliente, "flux_events_consumed_total{");
                ve(cliente, "flux_rpc_client_requests_total");
                ve(cliente, "flux_rpc_duration_seconds");
                await("la serie del que responde", 5_000, () -> dueno.render().contains("\nflux_rpc_server_requests_total{"));
            }
        }
    }

    private static void ve(InMemoryMetrics m, String serie) {
        assertTrue(m.render().contains("\n" + serie), "falta " + serie + " en:\n" + m.render());
    }

    /** Un metodo nuevo del sumidero con cuerpo {@code default} compilaria sin reenviarse y se perderia en silencio. */
    @Test
    void elEnvoltorioReenviaTodosLosMetodosDelSumidero() throws Exception {
        for (Method m : MetricsSink.class.getMethods()) {
            if (!java.lang.reflect.Modifier.isStatic(m.getModifiers())) {
                TenantLabels.class.getDeclaredMethod(m.getName(), m.getParameterTypes());
            }
        }
    }
}
