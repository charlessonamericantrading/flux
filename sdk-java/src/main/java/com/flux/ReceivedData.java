package com.flux;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * El {@code data} de un evento recibido, con el mensaje del que salio.
 *
 * <p>De ahi se copia al verificar la firma y al guardarlo en la DLQ: leer y volver a escribir convierte
 * {@code 1E5} en {@code 1E+5} y pierde los espacios, que son otros bytes — 01-envelope.md §2.5, 07-signing.md §5.1.
 */
final class ReceivedData extends ObjectNode {

    private static final long serialVersionUID = 1L;

    private final String message;

    private ReceivedData(Map<String, JsonNode> children, String message) {
        super(JsonNodeFactory.instance, children);
        this.message = message;
    }

    static JsonNode of(JsonNode data, String message) {
        if (!data.isObject()) {
            return data;
        }
        Map<String, JsonNode> children = new LinkedHashMap<>();
        data.fields().forEachRemaining(f -> children.put(f.getKey(), f.getValue()));
        return new ReceivedData(children, message);
    }

    /** Uno recibido que se publica dentro de OTRO evento es un `data` nuevo: quien publica pudo cambiarlo. */
    static JsonNode forget(JsonNode data) {
        return data instanceof ReceivedData r ? r.deepCopy() : data;
    }

    /** El texto del miembro {@code data}. Si se repite, el ultimo: el mismo que elige {@code readTree}. */
    String text() throws IOException {
        try (JsonParser p = Envelope.mapper().createParser(message)) {
            String text = null;
            p.nextToken(); // la `{` de la raiz
            while (p.nextToken() == JsonToken.FIELD_NAME) {
                boolean isData = "data".equals(p.getCurrentName());
                p.nextToken();
                int start = (int) p.getTokenLocation().getCharOffset();
                p.skipChildren();
                if (isData) {
                    text = message.substring(start, (int) p.getCurrentLocation().getCharOffset());
                }
            }
            return text;
        }
    }
}
