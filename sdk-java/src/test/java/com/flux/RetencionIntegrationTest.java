/*
 * La retencion por clasificacion la aplica el broker mensaje a mensaje: 06-security.md §5.
 */
package com.flux;

import static com.flux.TestSupport.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.nats.client.api.StreamConfiguration;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;

class RetencionIntegrationTest {

    private static final String CREADO = "pedidos.pedido.v1.creado";

    private static String ttl(Broker b, String stream, long seq) throws Exception {
        var headers = b.jsm.getMessage(stream, seq).getHeaders();
        return headers == null ? null : headers.getFirst("Nats-TTL");
    }

    @Test
    void confidentialYRestrictedLlevanTtlTambienEnLaDlq() throws Exception {
        try (Broker b = Broker.start();
             FluxBus dueno = FluxBus.connect(b.options("pedidos-api"));
             FluxBus fact = FluxBus.connect(b.options("facturacion-api"))) {
            fact.subscribe(CREADO, (ctx, e, d) -> {
                throw new FluxErrors.PermanentException("no");
            });
            String[] esperado = {null, "604800", "86400"};
            FluxEvent.DataClassification[] clases = {FluxEvent.DataClassification.INTERNAL,
                    FluxEvent.DataClassification.CONFIDENTIAL, FluxEvent.DataClassification.RESTRICTED};
            for (int i = 0; i < clases.length; i++) {
                dueno.publish(CREADO, Map.of("n", i), new FluxBus.PublishOptions().classification(clases[i]));
                assertEquals(esperado[i], ttl(b, "EVT_PEDIDOS", i + 1), clases[i].wire());
                long en = i + 1;
                await("en la DLQ", 10_000, () -> b.messages("DLQ_PEDIDOS") == en);
                assertEquals(esperado[i], ttl(b, "DLQ_PEDIDOS", i + 1), clases[i].wire() + " en la DLQ");
            }
        }
    }

    @Test
    void sinAllowMsgTtlNoSePublicaYSeDiceComoArreglarlo() throws Exception {
        try (Broker b = Broker.start()) {
            b.jsm.addStream(StreamConfiguration.builder().name("EVT_PEDIDOS").subjects("pedidos.>").build());
            InMemoryMetrics m = new InMemoryMetrics();
            try (FluxBus dueno = FluxBus.connect(b.options("pedidos-api").metrics(m))) {
                SecurityErrors.NotProvisionedException e = assertThrows(SecurityErrors.NotProvisionedException.class,
                        () -> dueno.publish(CREADO, Map.of("n", 1),
                                new FluxBus.PublishOptions().classification(FluxEvent.DataClassification.CONFIDENTIAL)));
                assertTrue(e.getMessage().contains("flux provision") && e.getMessage().contains("allow_msg_ttl"),
                        e.getMessage());
                assertEquals(0, b.messages("EVT_PEDIDOS"));
                assertEquals(1, Broker.total(m, "flux_events_published_total", "outcome=\"error\""));
                // Sin clasificacion que caduque no hace falta.
                dueno.publish(CREADO, Map.of("n", 2));
                assertEquals(1, b.messages("EVT_PEDIDOS"));
            }
        }
    }

    @Test
    void unPoisonCaducaSegunLoQueDeclareSuCuerpo() throws Exception {
        try (Broker b = Broker.start(); FluxBus fact = FluxBus.connect(b.options("facturacion-api"))) {
            fact.subscribe(CREADO, (ctx, e, d) -> { });
            String[][] casos = {
                {"{\"dataclassification\":\"restricted\"}", "86400"},
                {"{\"dataclassification\":\"internal\"}", null},
                {"{\"dataclassification\":\"otra\"}", "604800"},
                {"esto no es json", "604800"},
            };
            for (int i = 0; i < casos.length; i++) {
                b.js.publish(CREADO, casos[i][0].getBytes(StandardCharsets.UTF_8));
                long n = i + 1;
                await("en la DLQ", 10_000, () -> b.messages("DLQ_PEDIDOS") == n);
                assertEquals(casos[i][1], ttl(b, "DLQ_PEDIDOS", n), casos[i][0]);
            }
        }
    }
}
