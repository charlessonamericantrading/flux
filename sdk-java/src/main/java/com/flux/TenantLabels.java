package com.flux;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * El {@link MetricsSink} del bus: quita el tenant de la etiqueta {@code consumer}.
 *
 * <p>Cada tenant tiene su durable, pero cada tenant nuevo NO debe crear series nuevas
 * — 08-observability.md §2.2. Los pendientes de los durables que comparten etiqueta se SUMAN: si
 * no, cada uno pisaria el gauge de los demas.
 */
final class TenantLabels implements MetricsSink {
    private final MetricsSink sink;
    private final Map<String, String> labels = new ConcurrentHashMap<>();
    /** Etiqueta → durable → pendientes. Se accede con el monitor de {@code this}. */
    private final Map<String, Map<String, Long>> pending = new HashMap<>();

    TenantLabels(MetricsSink sink) {
        this.sink = sink;
    }

    void set(String durable, String label) {
        labels.put(durable, label);
    }

    /** Olvida los pendientes de una suscripcion que se cierra. */
    synchronized void forget(String durable) {
        Map<String, Long> m = pending.get(label(durable));
        if (m != null) {
            m.remove(durable);
        }
    }

    private String label(String durable) {
        return labels.getOrDefault(durable, durable);
    }

    @Override
    public void eventPublished(String subject, PublishOutcome outcome) {
        sink.eventPublished(subject, outcome);
    }

    @Override
    public void eventConsumed(String subject, String durable, ConsumeOutcome outcome) {
        sink.eventConsumed(subject, label(durable), outcome);
    }

    @Override
    public void handlerDuration(String subject, String durable, double seconds) {
        sink.handlerDuration(subject, label(durable), seconds);
    }

    @Override
    public void eventDlq(String subject, String durable, FluxEvent.DlqReason reason, String code) {
        sink.eventDlq(subject, label(durable), reason, code);
    }

    @Override
    public void eventRetried(String subject, String durable, int attempt) {
        sink.eventRetried(subject, label(durable), attempt);
    }

    @Override
    public void consumerPending(String subject, String durable, long n) {
        String label = label(durable);
        long total;
        synchronized (this) {
            Map<String, Long> m = pending.computeIfAbsent(label, k -> new HashMap<>());
            m.put(durable, n);
            total = m.values().stream().mapToLong(Long::longValue).sum();
        }
        sink.consumerPending(subject, label, total);
    }

    @Override
    public void stateWrite(String contract, StateWriteOutcome outcome) {
        sink.stateWrite(contract, outcome);
    }

    @Override
    public void rpcClientRequest(String operation, RpcClientOutcome outcome) {
        sink.rpcClientRequest(operation, outcome);
    }

    @Override
    public void rpcServerRequest(String operation, RpcServerOutcome outcome) {
        sink.rpcServerRequest(operation, outcome);
    }

    @Override
    public void rpcDuration(String operation, String role, double seconds) {
        sink.rpcDuration(operation, role, seconds);
    }

    @Override
    public void connectionState(ConnectionState state) {
        sink.connectionState(state);
    }
}
