/*
 * Un nats-server real y sin permisos para las pruebas de entrega: cada prueba el suyo, con lo que necesita mirar del broker.
 */
package com.flux;

import com.flux.broker.NatsServer;
import io.nats.client.Connection;
import io.nats.client.JetStream;
import io.nats.client.JetStreamManagement;
import io.nats.client.Nats;
import io.nats.client.api.ConsumerInfo;
import java.io.IOException;

final class Broker implements AutoCloseable {
    final NatsServer server;
    final Connection nc;
    final JetStreamManagement jsm;
    final JetStream js;

    private Broker(NatsServer server, Connection nc) throws IOException {
        this.server = server;
        this.nc = nc;
        this.jsm = nc.jetStreamManagement();
        this.js = nc.jetStream();
    }

    static Broker start() throws Exception {
        NatsServer s = NatsServer.start("127.0.0.1", "", true);
        return new Broker(s, Nats.connect("nats://127.0.0.1:" + s.port()));
    }

    String url() {
        return "nats://127.0.0.1:" + server.port();
    }

    FluxBus.ConnectOptions options(String service) {
        return new FluxBus.ConnectOptions().servers(url()).service(service).environment("produccion").version("1.0.0")
                .schemaBaseUrl("https://schemas.internal");
    }

    long messages(String stream) {
        try {
            return jsm.getStreamInfo(stream).getStreamState().getMsgCount();
        } catch (Exception e) {
            return -1;
        }
    }

    ConsumerInfo consumer(String stream, String durable) throws Exception {
        return jsm.getConsumerInfo(stream, durable);
    }

    /** La suma de las series de {@code flux_events_consumed_total} con ese {@code outcome}. */
    static double consumed(InMemoryMetrics m, String outcome) {
        return total(m, "flux_events_consumed_total", "outcome=\"" + outcome + "\"");
    }

    static double total(InMemoryMetrics m, String name, String label) {
        double sum = 0;
        for (String line : m.render().split("\n")) {
            if (line.startsWith(name + "{") && line.contains(label)) {
                sum += Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1));
            }
        }
        return sum;
    }

    @Override
    public void close() {
        try {
            nc.close();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        server.close();
    }
}
