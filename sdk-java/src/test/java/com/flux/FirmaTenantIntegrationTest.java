/*
 * Firma y tenants contra un broker real: 07-signing.md §5.2 y §7.1, 02-naming.md §4.
 */
package com.flux;

import static com.flux.TestSupport.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

class FirmaTenantIntegrationTest {

    private static final String CREADO = "pedidos.pedido.v1.creado";
    private static final String CONTRACT = "clientes.cliente.v1";
    private static final Signing.KeyPairPem PAR = Signing.generateKeyPair();

    private static Signing.SigningOptions verifica(Signing.VerificationMode mode) {
        return new Signing.SigningOptions().publicKey("crm-api-1", PAR.publicKeyPem()).verify(mode).onWarn(m -> { });
    }

    private static Map<String, Object> cliente(int version) {
        return Map.of("clienteId", "cli-1", "aggregateVersion", version);
    }

    /** Publica en el estado un sobre firmado con la clave de `crm-api` cuyo `source` es el que se diga. */
    private static void estadoFirmado(Broker b, String key, String source) throws Exception {
        FluxEvent e = StateEnvelope.buildEvent(new StateEnvelope.EventInput()
                .contract(CONTRACT).tenantId("acme").key(key).id(Protocol.uuidV7()).source(source)
                .time(Envelope.formatTime(java.time.Instant.now())).correlationid(Protocol.uuidV7()).producerversion("1.0.0")
                .classification("confidential")
                .data(Envelope.mapper().valueToTree(Map.of("clienteId", key, "aggregateVersion", 1)))
                .dataschema("https://schemas.internal/state/clientes/cliente/1.0.0.json"));
        FluxEvent signed = Signing.createSigner(new Signing.SigningOptions().privateKeyPem(PAR.privateKeyPem())
                .keyId("crm-api-1")).sign(e);
        b.js.publish(StateEnvelope.subject(CONTRACT, "acme", key), Envelope.serialize(signed));
    }

    private static void streamDeEstado(Broker b) throws Exception {
        b.jsm.addStream(io.nats.client.api.StreamConfiguration.builder().name("STATE_CLIENTES")
                .subjects("state.clientes.>").maxMessagesPerSubject(1).allowDirect(true).build());
    }

    @Test
    void enEstadoLaClaveDeOtroServicioEsPoisonYCuentaComoFirma() throws Exception {
        try (Broker b = Broker.start()) {
            streamDeEstado(b);
            estadoFirmado(b, "ajeno", "/produccion/pagos-api");
            InMemoryMetrics m = new InMemoryMetrics();
            List<String> codigos = new CopyOnWriteArrayList<>();
            try (FluxBus bus = FluxBus.connect(b.options("informes-api").metrics(m)
                    .signing(verifica(Signing.VerificationMode.REQUIRE))
                    .onPoison(p -> codigos.add(((FluxErrors.FluxException) p.error()).code())))) {
                bus.state().watch(CONTRACT, (ctx, entry, d) -> { });
                await("a la DLQ", 10_000, () -> b.messages("DLQ_CLIENTES") == 1);
                await("contado", 5_000, () -> Broker.consumed(m, "invalid_signature") == 1);
                assertEquals(List.of(Signing.CODE_SIGNING_KEY_MISMATCH), codigos);
                assertEquals(0, Broker.consumed(m, "poison"));
            }
        }
    }

    @Test
    void enWarnCadaEntradaDeEstadoCuentaUnaSolaVez() throws Exception {
        try (Broker b = Broker.start()) {
            streamDeEstado(b);
            estadoFirmado(b, "ajeno", "/produccion/pagos-api");
            estadoFirmado(b, "rechazado", "/produccion/pagos-api");
            InMemoryMetrics m = new InMemoryMetrics();
            try (FluxBus bus = FluxBus.connect(b.options("informes-api").metrics(m)
                    .signing(verifica(Signing.VerificationMode.WARN)))) {
                bus.state().watch(CONTRACT, (ctx, entry, d) -> {
                    if (entry.key().equals("rechazado")) {
                        throw new FluxErrors.PermanentException("no");
                    }
                });
                await("a la DLQ", 10_000, () -> b.messages("DLQ_CLIENTES") == 1);
                await("contados", 5_000, () -> Broker.consumed(m, "invalid_signature") == 2);
                assertEquals(2, Broker.total(m, "flux_events_consumed_total", "consumer="), m.render());
            }
        }
    }

    @Test
    void enWarnCadaEventoCuentaUnaSolaVez() throws Exception {
        try (Broker b = Broker.start()) {
            InMemoryMetrics m = new InMemoryMetrics();
            try (FluxBus dueno = FluxBus.connect(b.options("pedidos-api"));
                 FluxBus bus = FluxBus.connect(b.options("facturacion-api").metrics(m)
                         .signing(verifica(Signing.VerificationMode.WARN)))) {
                bus.subscribe(CREADO, (ctx, e, d) -> {
                    if (e.aggregateId().equals("malo")) {
                        throw new FluxErrors.PermanentException("no");
                    }
                });
                dueno.publish(CREADO, cliente(1), new FluxBus.PublishOptions().aggregateId("bueno"));
                dueno.publish(CREADO, cliente(1), new FluxBus.PublishOptions().aggregateId("malo"));
                await("a la DLQ", 10_000, () -> b.messages("DLQ_PEDIDOS") == 1);
                await("contados", 5_000, () -> Broker.consumed(m, "invalid_signature") == 2);
                assertEquals(2, Broker.total(m, "flux_events_consumed_total", "consumer="), m.render());
            }
        }
    }

    @Test
    void cadaTenantTieneSuDurableYNoPierdeNada() throws Exception {
        try (Broker b = Broker.start()) {
            Set<String> acme = ConcurrentHashMap.newKeySet();
            Set<String> globex = ConcurrentHashMap.newKeySet();
            try (FluxBus dueno = FluxBus.connect(b.options("pedidos-api"));
                 FluxBus a = FluxBus.connect(b.options("facturacion-api").tenantId("acme"));
                 FluxBus g = FluxBus.connect(b.options("facturacion-api").tenantId("globex"))) {
                a.subscribe(CREADO, (ctx, e, d) -> acme.add(e.id()));
                g.subscribe(CREADO, (ctx, e, d) -> globex.add(e.id()));
                for (int i = 0; i < 50; i++) {
                    for (String t : List.of("acme", "globex")) {
                        dueno.publish(CREADO, cliente(1), new FluxBus.PublishOptions().tenantId(t));
                    }
                }
                await("100 de 100", 15_000, () -> acme.size() == 50 && globex.size() == 50);
                b.consumer("EVT_PEDIDOS", "facturacion-api__pedidos_pedido_v1_creado__acme");
                b.consumer("EVT_PEDIDOS", "facturacion-api__pedidos_pedido_v1_creado__globex");
            }
        }
    }

    @Test
    void unDurableDeOtroSubjectSeRechazaSinTocarlo() throws Exception {
        try (Broker b = Broker.start()) {
            Set<String> creados = ConcurrentHashMap.newKeySet();
            try (FluxBus bus = FluxBus.connect(b.options("pedidos-api"))) {
                bus.subscribe(CREADO, (ctx, e, d) -> creados.add(e.id()), new FluxBus.SubscribeOptions().durable("mio"));
                ConsumerConfigMismatchException e = assertThrows(ConsumerConfigMismatchException.class,
                        () -> bus.subscribe("pedidos.pedido.v1.anulado", (ctx, ev, d) -> { },
                                new FluxBus.SubscribeOptions().durable("mio")));
                assertTrue(e.differences().stream().anyMatch(x -> x.field().equals("filter_subject")), e.getMessage());
                assertEquals(CREADO, b.consumer("EVT_PEDIDOS", "mio").getConsumerConfiguration().getFilterSubject());
                for (int i = 0; i < 10; i++) {
                    bus.publish(CREADO, cliente(i + 1));
                }
                await("el primero sigue recibiendo", 10_000, () -> creados.size() == 10);
            }
        }
    }

    /** A-296: lo firmo otro lenguaje, que escribe `1E5`. Java lo reescribia como `1E+5`: firma invalida y otros bytes en la DLQ. */
    @Test
    void unEventoFirmadoPorOtroLenguajeSeVerificaYLlegaALaDlqConLosMismosBytes() throws Exception {
        String data = "{ \"tarifa\": 1E5, \"b\": 1, \"10\": 2.0, \"nota\": \"\\u00e1\\/\" }";
        try (Broker b = Broker.start()) {
            try (FluxBus bus = FluxBus.connect(b.options("facturacion-api").signing(verifica(Signing.VerificationMode.REQUIRE)))) {
                bus.subscribe(CREADO, (ctx, e, d) -> {
                    ((com.fasterxml.jackson.databind.node.ObjectNode) e.data()).put("tocado", true);
                    throw new FluxErrors.PermanentException("no");
                });
                String original = firmado(data, data);
                b.js.publish(CREADO, original.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                await("a la DLQ", 10_000, () -> b.messages("DLQ_PEDIDOS") == 1);
                String copia = new String(b.jsm.getMessage("DLQ_PEDIDOS", 1).getData(), java.nio.charset.StandardCharsets.UTF_8);
                assertTrue(copia.contains("\"dlqreason\":\"permanent\""), copia);
                assertEquals(original, copia.replaceFirst("\"dlqreason\".*?\"dlqtime\":\"[^\"]*\",", ""));

                b.js.publish(CREADO, firmado(data, data.replace("1E5", "100000")).getBytes(java.nio.charset.StandardCharsets.UTF_8));
                await("el alterado a la DLQ", 10_000, () -> b.messages("DLQ_PEDIDOS") == 2);
                String rechazado = new String(b.jsm.getMessage("DLQ_PEDIDOS", 2).getData(), java.nio.charset.StandardCharsets.UTF_8);
                assertTrue(rechazado.contains("\"dlqerror\":\"INVALID_SIGNATURE"), rechazado);
            }
        }
    }

    /** Un sobre firmado sobre `firmado`, con `enviado` en su sitio: los bytes se escriben a mano, como los escribiria otro SDK. */
    private static String firmado(String firmado, String enviado) throws Exception {
        String sobre = "{\"specversion\":\"1.0\",\"id\":\"" + Protocol.uuidV7() + "\",\"source\":\"/produccion/crm-api\","
                + "\"type\":\"com.flux.pedidos.pedido.creado.v1\",\"time\":\"2026-08-20T10:25:39.412Z\",\"datacontenttype\":\"application/json\","
                + "\"dataschema\":\"https://schemas.internal/pedidos/pedido/creado/1.0.0.json\",\"correlationid\":\"c\",\"tenantid\":\"system\","
                + "\"producerversion\":\"1.0.0\",\"dataclassification\":\"internal\",\"signkeyid\":\"crm-api-1\"";
        byte[] pkcs8 = java.util.Base64.getMimeDecoder().decode(PAR.privateKeyPem().replaceAll("-----[^-]+-----", ""));
        java.security.Signature ed = java.security.Signature.getInstance("Ed25519");
        ed.initSign(java.security.KeyFactory.getInstance("Ed25519").generatePrivate(new java.security.spec.PKCS8EncodedKeySpec(pkcs8)));
        ed.update((sobre + ",\"data\":" + firmado + "}").getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return sobre + ",\"signature\":\"" + java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(ed.sign())
                + "\",\"data\":" + enviado + "}";
    }
}
