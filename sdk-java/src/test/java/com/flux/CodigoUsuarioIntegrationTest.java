package com.flux;

import static com.flux.TestSupport.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flux.TestSupport.CapturingLogger;
import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.StreamConfiguration;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class CodigoUsuarioIntegrationTest {

    private static final String CREADO = "pedidos.pedido.v1.creado";

    private static void revienta() {
        // `Error` y no solo `RuntimeException`: es lo que da una libreria de metricas que falta en el classpath.
        throw new NoClassDefFoundError("el exportador se cayo");
    }

    @Test
    void metricasAvisosYReglasQueLanzanNoCambianQuePasaConUnEvento() throws Exception {
        MetricsSink metricas = (MetricsSink) Proxy.newProxyInstance(MetricsSink.class.getClassLoader(),
                new Class<?>[] {MetricsSink.class}, (p, metodo, args) -> {
                    if (metodo.getDeclaringClass() == Object.class) {
                        return metodo.getName().equals("equals") ? p == args[0] : System.identityHashCode(p);
                    }
                    revienta();
                    return null;
                });
        List<String> avisos = new CopyOnWriteArrayList<>();
        AtomicInteger deFirma = new AtomicInteger();
        CapturingLogger log = new CapturingLogger();
        Classifier.ClassifierOptions reglas = new Classifier.ClassifierOptions()
                .unknownErrorPolicy(Classifier.UnknownErrorPolicy.PERMANENT)
                .addRule(e -> {
                    throw new NullPointerException("e.getMessage() era null");
                });
        Signing.SigningOptions firma = new Signing.SigningOptions()
                .publicKey("pedidos-api-1", Signing.generateKeyPair().publicKeyPem())
                .verify(Signing.VerificationMode.WARN)
                .onWarn(m -> {
                    deFirma.incrementAndGet();
                    revienta();
                });

        try (Broker b = Broker.start()) {
            b.jsm.addStream(StreamConfiguration.builder().name("STATE_CLIENTES")
                    .subjects("state.clientes.>").maxMessagesPerSubject(1).allowDirect(true).build());
            try (FluxBus pedidos = FluxBus.connect(b.options("pedidos-api").tenantId("acme").metrics(metricas));
                 FluxBus crm = FluxBus.connect(b.options("crm-api").tenantId("acme").metrics(metricas));
                 FluxBus fact = FluxBus.connect(b.options("facturacion-api").tenantId("acme").metrics(metricas)
                         .logger(log).signing(firma).classifier(reglas)
                         .onPoison(i -> {
                             avisos.add("poison");
                             revienta();
                         })
                         .onDlq(i -> {
                             avisos.add("dlq");
                             throw new IllegalStateException("aviso roto");
                         }))) {
                Map<String, AtomicInteger> veces = new ConcurrentHashMap<>();
                fact.subscribe(CREADO, (ctx, e, d) -> {
                    String caso = e.data().path("caso").asText();
                    int vez = veces.computeIfAbsent(caso, k -> new AtomicInteger()).incrementAndGet();
                    if (caso.equals("permanente")) {
                        throw new FluxErrors.PermanentException("no existe");
                    }
                    if (caso.equals("desconocido")) {
                        throw new IllegalStateException("sin clasificar");
                    }
                    if (caso.equals("reintento") && vez == 1) {
                        throw new FluxErrors.RetryableException("ocupado", "OCUPADO", Duration.ofMillis(500), null);
                    }
                });
                fact.state().watch("clientes.cliente.v1", (ctx, e, d) -> {
                    throw new FluxErrors.PermanentException("no aplicable");
                });

                // `publish` dice la verdad: si el evento esta en el stream, no falla.
                for (String caso : List.of("bien", "permanente", "desconocido", "reintento")) {
                    pedidos.publish(CREADO, Map.of("caso", caso));
                }
                b.js.publish(CREADO, "esto no es un evento".getBytes(StandardCharsets.UTF_8));
                crm.state().put("clientes.cliente.v1", "cli-1", Map.of("clienteId", "cli-1", "aggregateVersion", 1));

                await("todo resuelto", 20_000, () -> {
                    try {
                        return b.messages("DLQ_PEDIDOS") == 3 && b.messages("DLQ_CLIENTES") == 1 && avisos.size() == 4
                                && pendientes(b, "EVT_PEDIDOS", "facturacion-api__pedidos_pedido_v1_creado__acme") == 0
                                && pendientes(b, "STATE_CLIENTES", "facturacion-api__state_clientes_cliente_v1__acme") == 0;
                    } catch (Exception e) {
                        return false;
                    }
                });
                assertEquals("{bien=1, desconocido=1, permanente=1, reintento=2}",
                        new java.util.TreeMap<>(veces).toString());
                assertEquals(List.of("dlq", "dlq", "dlq", "poison"), avisos.stream().sorted().toList());
                assertTrue(deFirma.get() > 0, "el aviso de la firma tambien lanzo");
                assertTrue(!log.containing("el exportador se cayo").isEmpty(), "se dice en el log");
            }
        }
    }

    private static long pendientes(Broker b, String stream, String durable) throws Exception {
        ConsumerInfo i = b.consumer(stream, durable);
        return i.getNumPending() + i.getNumAckPending();
    }

    @Test
    void unAvisoSeRepiteUnaDeCadaMilYNoSeTragaUnaInterrupcion() {
        List<String> log = new CopyOnWriteArrayList<>();
        UserCode user = new UserCode((nivel, m) -> log.add(m));
        java.util.function.Consumer<String> roto = user.consumer("x", v -> {
            throw new IllegalStateException(v);
        });
        for (int i = 0; i < 1001; i++) {
            roto.accept("y");
        }
        assertEquals(2, log.size(), "el primero y el 1001");

        user.consumer("z", v -> sneaky(new InterruptedException())).accept("y");
        assertTrue(Thread.interrupted(), "la interrupcion sigue puesta");
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void sneaky(Throwable t) throws T {
        throw (T) t;
    }
}
