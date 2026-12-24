/*
 * La DLQ no pierde nada: 04-errors.md §3.1 y §4.
 */
package com.flux;

import static com.flux.TestSupport.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.flux.TestSupport.CapturingLogger;
import io.nats.client.api.StreamConfiguration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class DlqIntegrationTest {

    private static final String CREADO = "pedidos.pedido.v1.creado";
    private static final String DLQ = "DLQ_PEDIDOS";

    /** Una DLQ que rechaza todo mensaje: publicar en ella falla hasta que {@link #arregla} le quita el limite. */
    private static StreamConfiguration dlq(int maxMsgSize) {
        return StreamConfiguration.builder().name(DLQ).subjects("dlq.pedidos.>").maxMsgSize(maxMsgSize).build();
    }

    @Test
    void msgIdConLaSecuencia() {
        assertEquals("dlq-ID-svc__x-7", Dlq.msgId("ID", "svc__x", 7));
    }

    @Test
    void laCopiaQueMideUnMiBJustoNoCabePorLasCabeceras() throws Exception {
        try (Broker b = Broker.start();
             FluxBus dueno = FluxBus.connect(b.options("pedidos-api"));
             FluxBus fact = FluxBus.connect(b.options("facturacion-api"))) {
            fact.subscribe(CREADO, (ctx, e, d) -> {
                throw new FluxErrors.PermanentException("no");
            });
            FluxEvent base = dueno.publish(CREADO, Map.of("v", "y"));
            await("el pequeno en la DLQ", 10_000, () -> b.messages(DLQ) == 1);
            int copia = b.jsm.getMessage(DLQ, 1).getData().length;
            String relleno = "x".repeat(Protocol.MAX_MESSAGE_BYTES - copia + 1);
            b.js.publish(CREADO, Envelope.serialize(base.withData(Envelope.mapper().createObjectNode().put("v", relleno))));
            await("el grande en la DLQ", 10_000, () -> b.messages(DLQ) == 2);
            assertEquals("data", Envelope.parseEvent(b.jsm.getMessage(DLQ, 2).getData()).data().path("omitido").asText());
        }
    }

    @Test
    void elLimiteDeLaCopiaDescuentaLasCabeceras() {
        assertEquals(1_048_576 - 128 - 3, Dlq.limit("abc", 8_000_000));
        assertEquals(500_000 - 128 - 3, Dlq.limit("abc", 500_000));
    }

    @Test
    void soloLaUltimaEntregaInsisteSinPlazo() {
        List<String> log = new CopyOnWriteArrayList<>();
        AtomicInteger intentos = new AtomicInteger();
        Dlq.Store falla = () -> {
            intentos.incrementAndGet();
            throw new java.io.IOException("caida");
        };
        assertFalse(Dlq.store(falla, "x", 1, () -> false, (l, m) -> log.add(m), 600));
        assertTrue(intentos.get() >= 2, "insiste hasta agotar el plazo: " + intentos.get());
        assertTrue(log.stream().anyMatch(m -> m.contains("se reentregara")), log.toString());

        intentos.set(0);
        log.clear();
        AtomicInteger parar = new AtomicInteger();
        assertFalse(Dlq.store(falla, "x", Protocol.DEFAULT_MAX_DELIVER, () -> intentos.get() >= 4 && parar.incrementAndGet() > 0,
                (l, m) -> log.add(m), 1));
        assertTrue(intentos.get() >= 4, "en la ultima no hay plazo: " + intentos.get());
        assertTrue(log.stream().anyMatch(m -> m.contains("flux dlq rescue")), log.toString());
        assertTrue(log.stream().noneMatch(m -> m.contains("se reentregara")), log.toString());
    }

    @Test
    void laDlqCaidaUnRatoNoPierdeNada() throws Exception {
        try (Broker b = Broker.start()) {
            b.jsm.addStream(dlq(10));
            CapturingLogger log = new CapturingLogger();
            AtomicInteger entregas = new AtomicInteger();
            try (FluxBus dueno = FluxBus.connect(b.options("pedidos-api"));
                 FluxBus fact = FluxBus.connect(b.options("facturacion-api").logger(log))) {
                fact.subscribe(CREADO, (ctx, e, d) -> {
                    entregas.incrementAndGet();
                    throw new FluxErrors.PermanentException("no");
                });
                dueno.publish(CREADO, Map.of("n", 1));
                await("el primer fallo se dice", 10_000, () -> !log.containing("no se pudo publicar en la DLQ").isEmpty());
                b.jsm.updateStream(dlq(-1));
                await("guardado", 15_000, () -> b.messages(DLQ) == 1);
                await("terminado", 5_000, () -> pendientes(b) == 0);
                assertEquals(1, entregas.get(), "se reintento la publicacion, no el handler");
                String msgId = b.jsm.getMessage(DLQ, 1).getHeaders().getFirst("Nats-Msg-Id");
                assertTrue(msgId.endsWith("-facturacion-api__pedidos_pedido_v1_creado-1"), msgId);
            }
        }
    }

    private static long pendientes(Broker b) {
        try {
            return b.consumer("EVT_PEDIDOS", "facturacion-api__pedidos_pedido_v1_creado").getNumAckPending();
        } catch (Exception e) {
            return -1;
        }
    }

    @Test
    void publishDejaSitioParaLaDlqYUnoAjenoQueNoCabeSeGuardaSinSuData() throws Exception {
        try (Broker b = Broker.start();
             FluxBus dueno = FluxBus.connect(b.options("pedidos-api"));
             FluxBus fact = FluxBus.connect(b.options("facturacion-api"))) {
            fact.subscribe(CREADO, (ctx, e, d) -> {
                throw new FluxErrors.PermanentException("no");
            });
            String grande = "x".repeat(Protocol.MAX_EVENT_BYTES);
            assertThrows(Envelope.EnvelopeException.class, () -> dueno.publish(CREADO, Map.of("v", grande)));

            FluxEvent base = dueno.publish(CREADO, Map.of("v", "y"));
            await("el pequeno en la DLQ", 10_000, () -> b.messages(DLQ) == 1);
            JsonNode data = Envelope.mapper().createObjectNode().put("v", "x".repeat(Protocol.MAX_MESSAGE_BYTES - 700));
            b.js.publish(CREADO, Envelope.serialize(base.withData(data)));
            await("el grande en la DLQ", 10_000, () -> b.messages(DLQ) == 2);
            JsonNode guardado = Envelope.parseEvent(b.jsm.getMessage(DLQ, 2).getData()).data();
            assertEquals("data", guardado.path("omitido").asText(), guardado.toString());
            assertEquals("EVT_PEDIDOS", guardado.path("stream").asText());
            assertEquals(2, guardado.path("seq").asLong());
            assertEquals(data.toString().length(), guardado.path("bytes").asInt());
        }
    }
}
