/*
 * El bus envuelve el sumidero de quien usa el SDK (un durable por tenant): nada de lo que se mide puede quedarse en el
 * envoltorio — 08-observability.md §2.
 */
package com.flux;

import static com.flux.TestSupport.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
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

    /** El {@code ack} y las metricas van despues del handler: si fallan, la entrada ya esta procesada. */
    @Test
    void unSumideroQueLanzaNoConvierteEnFallidaUnaEntradaYaProcesada() throws Exception {
        try (Broker b = Broker.start()) {
            b.jsm.addStream(StreamConfiguration.builder().name("STATE_CLIENTES")
                    .subjects("state.clientes.>").maxMessagesPerSubject(1).allowDirect(true).build());
            MetricsSink roto = roto();
            try (FluxBus crm = FluxBus.connect(b.options("crm-api").tenantId("acme"));
                 FluxBus web = FluxBus.connect(b.options("web-api").tenantId("acme").metrics(roto))) {
                crm.state().put("clientes.cliente.v1", "cli-1", Map.of("clienteId", "cli-1", "aggregateVersion", 1));
                AtomicInteger vistos = new AtomicInteger();
                web.state().watch("clientes.cliente.v1", (ctx, e, d) -> vistos.incrementAndGet());
                await("el estado", 10_000, () -> vistos.get() == 1);
                Thread.sleep(1_000);
                var durable = b.consumer("STATE_CLIENTES", "web-api__state_clientes_cliente_v1__acme");
                assertEquals(0, durable.getNumAckPending(), "confirmada: no se reentregara");
                assertEquals(0, durable.getRedelivered());
                assertEquals(1, vistos.get());
                assertTrue(b.messages("DLQ_CLIENTES") <= 0, "nada en la DLQ");
            }
        }
    }

    /** Lanza al contar un consumo con exito; todo lo demas lo ignora. PERMANENT: como fallo del handler iria a la DLQ. */
    private static MetricsSink roto() {
        return (MetricsSink) java.lang.reflect.Proxy.newProxyInstance(MetricsSink.class.getClassLoader(),
                new Class<?>[] {MetricsSink.class}, (proxy, metodo, args) -> {
                    if (metodo.getName().equals("eventConsumed") && args[2] == MetricsSink.ConsumeOutcome.OK) {
                        throw new FluxErrors.PermanentException("sumidero roto");
                    }
                    return metodo.getDeclaringClass() == Object.class
                            ? metodo.getName().equals("equals") ? proxy == args[0] : System.identityHashCode(proxy)
                            : null;
                });
    }

    @Test
    void unSumideroQueLanzaNoConvierteEnFallidoUnEventoYaProcesado() throws Exception {
        try (Broker b = Broker.start();
             FluxBus pedidos = FluxBus.connect(b.options("pedidos-api"));
             FluxBus fact = FluxBus.connect(b.options("facturacion-api").metrics(roto()))) {
            AtomicInteger vistos = new AtomicInteger();
            fact.subscribe("pedidos.pedido.v1.creado", (ctx, e, d) -> vistos.incrementAndGet());
            pedidos.publish("pedidos.pedido.v1.creado", Map.of("v", 1));
            pedidos.publish("pedidos.pedido.v1.creado", Map.of("v", 2));
            await("los dos eventos", 10_000, () -> vistos.get() == 2);
            Thread.sleep(1_000);
            var durable = b.consumer("EVT_PEDIDOS", "facturacion-api__pedidos_pedido_v1_creado");
            assertEquals(0, durable.getNumAckPending(), "confirmados antes de contar");
            assertEquals(0, durable.getRedelivered());
            assertEquals(2, vistos.get());
            assertTrue(b.messages("DLQ_PEDIDOS") <= 0, "nada en la DLQ");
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
