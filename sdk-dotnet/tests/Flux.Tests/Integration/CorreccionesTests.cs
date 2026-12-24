// Las correcciones de entrega y de seguridad, una prueba por cada una, contra un nats-server real sin ACL.

using System.Collections.Concurrent;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Xunit;

namespace Flux.Tests.Integration;

[Collection("broker")]
public partial class CorreccionesTests
{
    private const string Subject = "pedidos.pedido.v1.creado";
    private const string Stream = "EVT_PEDIDOS";

    private static Task<TestBroker> BrokerAsync() =>
        TestBroker.StartAsync((puerto, store, _) => $"listen: 127.0.0.1:{puerto}\njetstream {{ store_dir: \"{store}\" }}\n");

    private static ConnectOptions Opciones(TestBroker broker, string servicio = "facturacion-api", string? tenant = null) => new()
    {
        Servers = broker.Url,
        Service = servicio,
        Environment = "test",
        Version = "1.0.0",
        TenantId = tenant,
        SchemaBaseUrl = "https://schemas.internal",
        PendingPollInterval = TimeSpan.FromMilliseconds(100),
    };

    private static async Task<bool> EsperarAsync(Func<bool> condicion, double segundos = 10)
    {
        var limite = DateTime.UtcNow + TimeSpan.FromSeconds(segundos);
        while (DateTime.UtcNow < limite)
        {
            if (condicion())
            {
                return true;
            }

            await Task.Delay(25);
        }

        return condicion();
    }

    /// <summary>
    /// El aviso de un durable borrado: casi siempre al instante. Si el borrado coincide con una petición nueva, nadie la
    /// contesta y lo delata el latido, en 12 s y con el otro texto (A-285).
    /// </summary>
    private static bool SeInterrumpio(string linea) =>
        linea.Contains("se borró", StringComparison.Ordinal) || linea.Contains("se interrumpió el consumo", StringComparison.Ordinal);

    private static object Pedido(int i = 1) => new { pedidoId = $"ped-{i}" };

    private static IEventVerifier VerificadorEnWarn() => Ed25519Signing.CreateVerifier(new SigningOptions
    {
        PublicKeys = new Dictionary<string, string> { ["pedidos-api-1"] = Ed25519Signing.GenerateKeyPair().PublicKeyPem },
        Verify = VerificationMode.Warn,
        OnWarn = _ => { },
    })!;

    private static long Consumidos(InMemoryMetrics m, string prefijo = "flux_events_consumed_total") =>
        m.Counters().Where(c => c.Key.StartsWith(prefijo, StringComparison.Ordinal)).Sum(c => c.Value);

    private static async Task CrearStreamDeEstadoAsync(TestBroker broker)
    {
        await using var nc = new NatsConnection(NatsOpts.Default with { Url = broker.Url });
        await new NatsJSContext(nc).CreateStreamAsync(new StreamConfig("STATE_CLIENTES", ["state.clientes.>"])
        {
            AllowDirect = true,
            MaxMsgsPerSubject = 1,
        });
    }

    // ─── A: firma y tenants ──────────────────────────────────────────────────

    [BrokerFact]
    public async Task A_EnWarnCadaEventoCuentaUnaSolaVez_TambienEnLaDlqYEnEstado()
    {
        await using var broker = await BrokerAsync();
        var metricas = new InMemoryMetrics();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker, tenant: "acme") with
        {
            Metrics = metricas,
            Verifier = VerificadorEnWarn(),
        });
        await using var duenio = await FluxBus.ConnectAsync(Opciones(broker, "crm-api", "acme"));

        await using var sub = await bus.SubscribeAsync(Subject, (e, _, _) =>
            e.Data.GetProperty("pedidoId").GetString() == "ped-2" ? throw new PermanentException("no") : Task.CompletedTask);
        await bus.PublishAsync(Subject, Pedido(1)); // sin firma: en warn pasa
        await bus.PublishAsync(Subject, Pedido(2)); // y este, además, a la DLQ
        Assert.True(await EsperarAsync(() => Consumidos(metricas) >= 2));

        await CrearStreamDeEstadoAsync(broker);
        await duenio.State.PutAsync("clientes.cliente.v1", "cli-1", new { clienteId = "cli-1", aggregateVersion = 1 });
        var vistas = 0;
        await using var watch = await bus.State.WatchAsync("clientes.cliente.v1", (_, _, _) =>
        {
            Interlocked.Increment(ref vistas);
            return Task.CompletedTask;
        });
        Assert.True(await EsperarAsync(() => Consumidos(metricas) >= 3 && vistas == 1));
        await Task.Delay(300);

        var consumidos = metricas.Counters().Where(c => c.Key.StartsWith("flux_events_consumed_total", StringComparison.Ordinal)).ToList();
        Assert.Equal(3, consumidos.Sum(c => c.Value));
        Assert.All(consumidos, c => Assert.Contains("outcome=\"invalid_signature\"", c.Key));
    }

    [BrokerFact]
    public async Task A_UnDurablePorTenant_YLaEtiquetaConsumerSinElTenantSumaLosPendientes()
    {
        await using var broker = await BrokerAsync();
        var metricas = new InMemoryMetrics();
        await using var acme = await FluxBus.ConnectAsync(Opciones(broker, tenant: "acme") with { Metrics = metricas });
        var recibidos = new ConcurrentQueue<string>();
        var puerta = new TaskCompletionSource();
        FluxHandler handler = async (e, _, ct) =>
        {
            recibidos.Enqueue(e.TenantId!);
            await puerta.Task.WaitAsync(ct);
        };

        await using var a = await acme.SubscribeAsync(Subject, handler, new SubscribeOptions { MaxAckPending = 1 });
        await using var g = await acme.SubscribeAsync(Subject, handler, new SubscribeOptions { TenantId = "globex", MaxAckPending = 1 });
        const string Base = "facturacion-api__pedidos_pedido_v1_creado";
        Assert.Equal(Base + "__acme", a.Durable);
        Assert.Equal(Base + "__globex", g.Durable);

        for (var i = 0; i < 4; i++)
        {
            await acme.PublishAsync(Subject, Pedido(i), new PublishOptions { TenantId = "acme" });
        }

        // Cada durable ve los 4 (filtra el SDK): con uno en la mano quedan 3 pendientes en cada uno.
        var clave = $"flux_consumer_pending{{consumer=\"{Base}\",subject=\"{Subject}\"}}";
        Assert.True(
            await EsperarAsync(() => metricas.Gauges().TryGetValue(clave, out var v) && v >= 3),
            string.Join(" | ", metricas.Gauges().Select(x => $"{x.Key}={x.Value}")));
        puerta.SetResult();
        Assert.True(await EsperarAsync(() => Consumidos(metricas) == 4));
        Assert.All(recibidos, t => Assert.Equal("acme", t));
        Assert.DoesNotContain(metricas.Counters().Keys, k => k.Contains("__acme", StringComparison.Ordinal));
    }

    [BrokerFact]
    public async Task A_UnDurableDeOtroSubjectEsErrorDeConfiguracionYNoSeToca()
    {
        await using var broker = await BrokerAsync();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker));
        FluxHandler nada = (_, _, _) => Task.CompletedTask;
        var opciones = new SubscribeOptions { Durable = "compartido" };
        await using var primera = await bus.SubscribeAsync(Subject, nada, opciones);

        var e = await Assert.ThrowsAsync<ConsumerConfigMismatchException>(
            () => bus.SubscribeAsync("pedidos.pedido.v1.anulado", nada, opciones));
        Assert.Contains("filter_subject", e.Message, StringComparison.Ordinal);

        await using var nc = new NatsConnection(NatsOpts.Default with { Url = broker.Url });
        var c = await new NatsJSContext(nc).GetConsumerAsync(Stream, "compartido");
        Assert.Equal(Subject, c.Info.Config.FilterSubject);
    }
}

public partial class CorreccionesTests
{
    private sealed class SumideroRoto : IMetricsSink
    {
        public void EventPublished(string subject, PublishOutcome outcome)
        {
        }

        public void EventConsumed(string subject, string consumer, ConsumeOutcome outcome)
        {
            if (outcome == ConsumeOutcome.Ok)
            {
                throw new InvalidOperationException("el sumidero del usuario falla");
            }
        }

        public void HandlerDuration(string subject, string consumer, double seconds)
        {
        }

        public void EventDlq(string subject, string consumer, DlqReason reason, string code)
        {
        }

        public void EventRetried(string subject, string consumer, int attempt)
        {
        }

        public void ConsumerPending(string subject, string consumer, long pending)
        {
        }

        public void ConnectionState(ConnectionState state)
        {
        }
    }

    [BrokerFact]
    public async Task Estado_UnaMetricaQueLanzaNoConvierteEnFallidaUnaEntradaYaProcesada()
    {
        await using var broker = await BrokerAsync();
        var log = new CapturingLogger();
        await using var bus = await FluxBus.ConnectAsync(
            Opciones(broker, tenant: "acme") with { Metrics = new SumideroRoto(), Logger = log });
        await using var duenio = await FluxBus.ConnectAsync(Opciones(broker, "crm-api", "acme"));
        await CrearStreamDeEstadoAsync(broker);
        await duenio.State.PutAsync("clientes.cliente.v1", "cli-1", new { clienteId = "cli-1", aggregateVersion = 1 });

        var vistas = 0;
        await using var watch = await bus.State.WatchAsync("clientes.cliente.v1", (_, _, _) =>
        {
            Interlocked.Increment(ref vistas);
            return Task.CompletedTask;
        });
        Assert.True(await EsperarAsync(() => vistas == 1));
        await Task.Delay(2500); // más que el primer reintento

        Assert.Equal(1, vistas);
        Assert.DoesNotContain(log.Lines, l => l.Contains("RETRYABLE", StringComparison.Ordinal));
    }
}
