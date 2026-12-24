/*
 * Quien valida al leer acepta un MINOR compatible que su bundle no tiene: 05-compatibility.md §2 (A-271).
 */
package com.flux;

import static com.flux.TestSupport.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import io.nats.client.api.StreamConfiguration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

class ModoLectorIntegrationTest {

    private static final String CREADO = "pedidos.pedido.v1.creado";
    private static final String CONTRACT = "clientes.cliente.v1";
    private static final String OPERACION = "clientes.cliente.v1.obtener";
    private static final String BASE = "https://schemas.internal/";

    /** El contrato en 1.0.0 (cerrado) o en 1.1.0, con un campo opcional mas y un valor mas en los dos enums. */
    private static String schema(String uri, boolean nuevo) {
        String estados = nuevo ? "[\"alta\",\"baja\"]" : "[\"alta\"]";
        return "\"" + uri + "\":{\"$schema\":\"https://json-schema.org/draft/2020-12/schema\",\"$id\":\"" + uri + "\","
                + "\"type\":\"object\",\"additionalProperties\":false,\"required\":[\"clienteId\"],\"properties\":{"
                + "\"clienteId\":{\"type\":\"string\"},\"aggregateVersion\":{\"type\":\"integer\"},"
                + "\"estado\":{\"type\":\"string\",\"enum\":" + estados + ",\"x-extensible-enum\":true},"
                + "\"tipo\":{\"type\":\"string\",\"enum\":" + estados + "}"
                + (nuevo ? ",\"nota\":{\"type\":\"string\"}" : "") + "}}";
    }

    private static Validation.Options validacion(String version, boolean onConsume) {
        boolean nuevo = version.equals("1.1.0");
        String evento = BASE + "pedidos/pedido/creado/" + version + ".json";
        String estado = BASE + "state/clientes/cliente/" + version + ".json";
        String peticion = BASE + "rpc/clientes/cliente/obtener/request/" + version + ".json";
        String respuesta = BASE + "rpc/clientes/cliente/obtener/reply/" + version + ".json";
        String bundle = "{\"subjects\":{\"" + CREADO + "\":\"" + evento + "\"},\"state\":{\"" + CONTRACT + "\":\"" + estado
                + "\"},\"rpc\":{\"" + OPERACION + "\":{\"request\":\"" + peticion + "\",\"reply\":\"" + respuesta + "\"}},"
                + "\"schemas\":{" + schema(evento, nuevo) + "," + schema(estado, nuevo) + "," + schema(peticion, nuevo) + ","
                + schema(respuesta, nuevo) + "}}";
        return new Validation.Options().mode(Validation.Mode.STRICT).onConsume(onConsume)
                .bundle(SchemaBundle.fromJson(bundle));
    }

    private static Broker broker() throws Exception {
        Broker b = Broker.start();
        b.jsm.addStream(StreamConfiguration.builder().name("STATE_CLIENTES")
                .subjects("state.clientes.>").maxMessagesPerSubject(1).allowDirect(true).build());
        return b;
    }

    private static final Map<String, Object> NUEVO =
            Map.of("clienteId", "cli-1", "aggregateVersion", 1, "estado", "baja", "nota", "campo nuevo");

    @Test
    void unEventoDeUnMinorPosteriorSeConsumeYElResumenSigueExigiendose() throws Exception {
        try (Broker b = broker();
             FluxBus nuevo = FluxBus.connect(b.options("pedidos-api").validation(validacion("1.1.0", false)));
             FluxBus viejo = FluxBus.connect(b.options("facturacion-api").validation(validacion("1.0.0", true)))) {
            List<JsonNode> vistos = new CopyOnWriteArrayList<>();
            viejo.subscribe(CREADO, (ctx, e, d) -> vistos.add(e.data()));
            nuevo.publish(CREADO, NUEVO);
            await("se consume", 10_000, () -> vistos.size() == 1);
            assertEquals(0, b.messages("DLQ_PEDIDOS"));
            // Un enum CERRADO con un valor nuevo sigue sin valer: a la DLQ.
            nuevo.publish(CREADO, Map.of("clienteId", "cli-1", "tipo", "baja"));
            await("a la DLQ", 10_000, () -> b.messages("DLQ_PEDIDOS") == 1);
            assertEquals(1, vistos.size());
        }
    }

    @Test
    void alPublicarNoHayModoLector() throws Exception {
        Validation.Validator v = Validation.create(validacion("1.0.0", true));
        try (Broker b = broker();
             FluxBus viejo = FluxBus.connect(b.options("pedidos-api").validation(validacion("1.0.0", false)))) {
            assertThrows(SchemaValidationException.class, () -> viejo.publish(CREADO, NUEVO));
            FluxEvent bueno = viejo.publish(CREADO, Map.of("clienteId", "cli-1"));
            FluxEvent posterior = Envelope.parseEvent(new String(Envelope.serialize(bueno),
                    java.nio.charset.StandardCharsets.UTF_8).replace("/1.0.0.json", "/1.1.0.json")
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8));
            assertThrows(SchemaNotFoundException.class, () -> v.check(posterior, CREADO));
            v.read(posterior, CREADO);
            // Otro mayor no es «el mismo contrato».
            FluxEvent otroMayor = Envelope.parseEvent(new String(Envelope.serialize(bueno),
                    java.nio.charset.StandardCharsets.UTF_8).replace("/1.0.0.json", "/2.0.0.json")
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8));
            assertThrows(SchemaNotFoundException.class, () -> v.read(otroMayor, CREADO));
        }
    }

    @Test
    void elEstadoYLaRespuestaTambienSeLeenEnModoLector() throws Exception {
        try (Broker b = broker();
             FluxBus nuevo = FluxBus.connect(b.options("crm-api").tenantId("acme").validation(validacion("1.1.0", false)));
             FluxBus viejo = FluxBus.connect(b.options("web-api").tenantId("acme").validation(validacion("1.0.0", true)))) {
            nuevo.state().put(CONTRACT, "cli-1", NUEVO);
            List<String> claves = new CopyOnWriteArrayList<>();
            viejo.state().watch(CONTRACT, (ctx, e, d) -> claves.add(e.key()));
            await("el estado", 10_000, () -> claves.size() == 1);
            assertEquals(0, b.messages("DLQ_CLIENTES"));

            nuevo.respond(OPERACION, (d, c) -> NUEVO);
            assertEquals("campo nuevo", viejo.request(OPERACION, Map.of("clienteId", "cli-1")).get("nota").asText());
        }
    }
}
