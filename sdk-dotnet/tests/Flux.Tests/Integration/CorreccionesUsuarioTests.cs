using System.Collections.Concurrent;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Xunit;

namespace Flux.Tests.Integration;

public partial class CorreccionesTests
{
    // ─── El código del usuario que lanza (A-288) ─────────────────────────────

    private sealed class MetricasRotas : IMetricsSink
    {
        private static void Lanza() => throw new InvalidOperationException("el exportador se cayó");

        public void EventPublished(string subject, PublishOutcome outcome) => Lanza();

        public void EventConsumed(string subject, string consumer, ConsumeOutcome outcome) => Lanza();

        public void HandlerDuration(string subject, string consumer, double seconds) => Lanza();

        public void EventDlq(string subject, string consumer, DlqReason reason, string code) => Lanza();

        public void EventRetried(string subject, string consumer, int attempt) => Lanza();

        public void ConsumerPending(string subject, string consumer, long pending) => Lanza();

        public void ConnectionState(ConnectionState state) => Lanza();

        public void StateWrite(string contract, StateWriteOutcome outcome) => Lanza();
    }

    [BrokerFact]
    public async Task C_ElCodigoDelUsuarioQueLanzaNoDecideQuePasaConElEvento()
    {
        await using var broker = await BrokerAsync();
        var log = new CapturingLogger();
        await CrearStreamDeEstadoAsync(broker);
        await using var duenio = await FluxBus.ConnectAsync(Opciones(broker, "crm-api", "acme") with { Metrics = new MetricasRotas() });
        await duenio.State.PutAsync(Clientes, "cli-1", new { clienteId = "cli-1", aggregateVersion = 1 });
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker, tenant: "acme") with
        {
            Logger = log,
            Metrics = new MetricasRotas(),
            OnPoison = _ => throw new InvalidOperationException("aviso roto"),
            OnDlq = _ => throw new InvalidOperationException("aviso roto"),
            Classifier = new ClassifierOptions
            {
                UnknownErrorPolicy = UnknownPolicy.Permanent,
                Rules = [_ => throw new InvalidCastException("regla rota")],
            },
        });

        var veces = new ConcurrentDictionary<string, int>();
        await using var sub = await bus.SubscribeAsync(Subject, (e, _, _) =>
        {
            var caso = e.Data.GetProperty("caso").GetString()!;
            var n = veces.AddOrUpdate(caso, 1, (_, v) => v + 1);
            return caso switch
            {
                "permanente" => throw new PermanentException("no"),
                "desconocido" => throw new FormatException("sin código"),
                "reintento" when n == 1 => throw new RetryableException("ocupado", retryAfter: TimeSpan.FromMilliseconds(500)),
                _ => Task.CompletedTask,
            };
        });
        await using var watch = await bus.State.WatchAsync(Clientes, (_, _, _) => throw new PermanentException("no"));
        foreach (var caso in new[] { "bien", "permanente", "desconocido", "reintento" })
        {
            await bus.PublishAsync(Subject, new { caso }); // una métrica rota no hace fallar a la publicación
        }

        await using var nc = new NatsConnection(NatsOpts.Default with { Url = broker.Url });
        var js = new NatsJSContext(nc);
        await js.PublishAsync(Subject, "esto no es un evento"u8.ToArray());

        async Task<long> EnAsync(string stream) => (long)(await js.GetStreamAsync(stream)).Info.State.Messages;
        async Task<bool> ResueltoAsync()
        {
            var i = (await js.GetConsumerAsync(Stream, sub.Durable)).Info;
            return i.NumPending == 0 && i.NumAckPending == 0 && veces.GetValueOrDefault("reintento") == 2 &&
                   await EnAsync("DLQ_PEDIDOS") == 3 && await EnAsync("DLQ_CLIENTES") == 1;
        }

        for (var i = 0; i < 100 && !await ResueltoAsync(); i++)
        {
            await Task.Delay(100);
        }

        Assert.True(await ResueltoAsync(), string.Join("\n", log.Lines));
        Assert.Equal(
            new Dictionary<string, int> { ["bien"] = 1, ["permanente"] = 1, ["desconocido"] = 1, ["reintento"] = 2 },
            veces.ToDictionary());
        Assert.Contains(log.Lines, l => l.Contains("OnPoison lanzó", StringComparison.Ordinal));
    }
}
