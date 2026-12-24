/*
 * Un handler que deja su hilo interrumpido no apaga el consumo: 03-delivery.md §2.3.
 */
package com.flux;

import static com.flux.TestSupport.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.StreamConfiguration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class InterrupcionIntegrationTest {

    private static final String CREADO = "pedidos.pedido.v1.creado";
    private static final String CONTRATO = "clientes.cliente.v1";

    @Test
    void unHandlerQueDejaElHiloInterrumpidoNoApagaElConsumo() throws Exception {
        try (Broker b = Broker.start()) {
            b.jsm.addStream(StreamConfiguration.builder().name("STATE_CLIENTES")
                    .subjects("state.clientes.>").maxMessagesPerSubject(1).allowDirect(true).build());
            try (FluxBus dueno = FluxBus.connect(b.options("crm-api").tenantId("acme"));
                 FluxBus bus = FluxBus.connect(b.options("facturacion-api").tenantId("acme")
                         .classifier(new Classifier.ClassifierOptions()
                                 .unknownErrorPolicy(Classifier.UnknownErrorPolicy.PERMANENT)))) {
                Map<String, AtomicInteger> veces = new ConcurrentHashMap<>();
                FluxBus.Subscription sub = bus.subscribe(CREADO, (ctx, e, d) -> {
                    String caso = e.data().path("caso").asText();
                    veces.computeIfAbsent(caso, k -> new AtomicInteger()).incrementAndGet();
                    if (caso.equals("marca")) {
                        Thread.currentThread().interrupt(); // un plazo que interrumpe el hilo y llega tarde
                    }
                    if (caso.equals("tarde")) {
                        Thread hilo = Thread.currentThread();
                        CompletableFuture.delayedExecutor(300, TimeUnit.MILLISECONDS).execute(hilo::interrupt);
                    }
                    if (caso.equals("lanza")) {
                        throw new InterruptedException("una libreria se canso de esperar");
                    }
                });
                bus.respond("clientes.cliente.v1.buscar", (datos, ctx) -> {
                    Thread.currentThread().interrupt();
                    return Map.of("ok", true);
                });
                bus.state().watch(CONTRATO, (ctx, e, d) -> {
                    veces.computeIfAbsent(e.key(), k -> new AtomicInteger()).incrementAndGet();
                    Thread.currentThread().interrupt();
                });
                for (String caso : new String[] {"marca", "despues", "lanza", "tarde"}) {
                    bus.publish(CREADO, Map.of("caso", caso));
                }
                dueno.state().put(CONTRATO, "cli-1", Map.of("aggregateVersion", 1));
                await("la primera clave", 10_000, () -> veces.containsKey("cli-1"));
                dueno.state().put(CONTRATO, "cli-2", Map.of("aggregateVersion", 1));

                await("los cuatro", 10_000, () -> veces.containsKey("tarde"));
                Thread.sleep(600); // la interrupcion le llega al consumo parado, esperando
                bus.publish(CREADO, Map.of("caso", "ultimo"));

                await("todos", 10_000, () -> veces.size() == 7);
                await("todo resuelto", 10_000, () -> {
                    try {
                        ConsumerInfo info = b.consumer("EVT_PEDIDOS", sub.durable());
                        return info.getNumPending() == 0 && info.getNumAckPending() == 0;
                    } catch (Exception e) {
                        return false;
                    }
                });
                assertEquals(true, dueno.request("clientes.cliente.v1.buscar", Map.of("x", 1)).path("ok").asBoolean());
                veces.forEach((caso, n) -> assertEquals(1, n.get(), caso));
                assertEquals(1, b.jsm.getStreamInfo("DLQ_PEDIDOS").getStreamState().getMsgCount(), "el que lanza");
            }
        }
    }
}
