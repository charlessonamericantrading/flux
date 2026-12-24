namespace Flux;

/// <summary>El sumidero del bus: quita el tenant de la etiqueta <c>consumer</c>.</summary>
/// <remarks>
/// Cada tenant tiene su durable, pero cada tenant nuevo NO debe crear series nuevas
/// — 08-observability.md §2.2. Los pendientes de los durables que comparten etiqueta se SUMAN: si no,
/// cada uno pisaría el gauge de los demás.
/// </remarks>
internal sealed class TenantLabels : IMetricsSink
{
    private readonly IMetricsSink _sink;
    private readonly object _lock = new();
    private readonly Dictionary<string, string> _labels = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Dictionary<string, long>> _pending = new(StringComparer.Ordinal);

    internal TenantLabels(IMetricsSink sink) => _sink = sink;

    internal void Set(string durable, string label)
    {
        lock (_lock)
        {
            _labels[durable] = label;
        }
    }

    /// <summary>Olvida los pendientes de una suscripción que se cierra.</summary>
    internal void Forget(string durable)
    {
        lock (_lock)
        {
            if (_pending.TryGetValue(_labels.GetValueOrDefault(durable, durable), out var m))
            {
                m.Remove(durable);
            }
        }
    }

    private string Label(string durable)
    {
        lock (_lock)
        {
            return _labels.GetValueOrDefault(durable, durable);
        }
    }

    public void EventPublished(string subject, PublishOutcome outcome) => _sink.EventPublished(subject, outcome);

    public void EventConsumed(string subject, string consumer, ConsumeOutcome outcome) =>
        _sink.EventConsumed(subject, Label(consumer), outcome);

    public void HandlerDuration(string subject, string consumer, double seconds) =>
        _sink.HandlerDuration(subject, Label(consumer), seconds);

    public void EventDlq(string subject, string consumer, DlqReason reason, string code) =>
        _sink.EventDlq(subject, Label(consumer), reason, code);

    public void EventRetried(string subject, string consumer, int attempt) =>
        _sink.EventRetried(subject, Label(consumer), attempt);

    public void ConsumerPending(string subject, string consumer, long pending)
    {
        string label;
        long total;
        lock (_lock)
        {
            label = _labels.GetValueOrDefault(consumer, consumer);
            if (!_pending.TryGetValue(label, out var m))
            {
                _pending[label] = m = new Dictionary<string, long>(StringComparer.Ordinal);
            }

            m[consumer] = pending;
            total = m.Values.Sum();
        }

        _sink.ConsumerPending(subject, label, total);
    }

    public void ConnectionState(ConnectionState state) => _sink.ConnectionState(state);

    // Con implementación por defecto en la interfaz: sin reenviarlos aquí se perderían sin ningún error.
    public void StateWrite(string contract, StateWriteOutcome outcome) => _sink.StateWrite(contract, outcome);

    public void RpcClientRequest(string operation, RpcClientOutcome outcome) => _sink.RpcClientRequest(operation, outcome);

    public void RpcServerRequest(string operation, RpcServerOutcome outcome) => _sink.RpcServerRequest(operation, outcome);

    public void RpcDuration(string operation, string role, double seconds) => _sink.RpcDuration(operation, role, seconds);
}
