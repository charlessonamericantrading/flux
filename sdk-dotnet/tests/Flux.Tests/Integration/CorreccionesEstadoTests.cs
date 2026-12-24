using System.Collections.Concurrent;
using Xunit;

namespace Flux.Tests.Integration;

public partial class CorreccionesTests
{
    // ─── G: réplicas y foto completa ─────────────────────────────────────────

    private const string Clientes = "clientes.cliente.v1";

    private static async Task SembrarAsync(FluxBus duenio, int claves)
    {
        for (var i = 0; i < claves; i++)
        {
            await duenio.State.PutAsync(Clientes, $"cli-{i}", new { clienteId = $"cli-{i}", aggregateVersion = 1 });
        }
    }

    [BrokerFact]
    public async Task G_CadaReplicaTieneSuDurableYRecibeTodasLasClaves()
    {
        await using var broker = await BrokerAsync();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker, tenant: "acme"));
        await using var duenio = await FluxBus.ConnectAsync(Opciones(broker, "crm-api", "acme"));
        await CrearStreamDeEstadoAsync(broker);
        await SembrarAsync(duenio, 20);

        var vistas = new[] { new ConcurrentDictionary<string, bool>(), new ConcurrentDictionary<string, bool>() };
        var watches = new List<IStateSubscription>();
        for (var r = 0; r < 2; r++)
        {
            var mias = vistas[r];
            watches.Add(await bus.State.WatchAsync(
                Clientes,
                (e, _, _) =>
                {
                    mias[e.Key] = true;
                    return Task.CompletedTask;
                },
                new StateWatchOptions { Replica = r }));
        }

        Assert.EndsWith("__acme__R0", watches[0].Durable);
        Assert.EndsWith("__acme__R1", watches[1].Durable);
        await Task.WhenAll(watches.Select(w => w.Synced)).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.All(vistas, v => Assert.Equal(20, v.Count));
        foreach (var mala in new[] { -1, 1000 })
        {
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
                () => bus.State.WatchAsync(Clientes, (_, _, _) => Task.CompletedTask, new StateWatchOptions { Replica = mala }));
        }
    }

    [BrokerFact]
    public async Task D_UnWatchRecreadoConOtroFiltroNoSeReabreYSeDicePorQue()
    {
        await using var broker = await BrokerAsync();
        var log = new CapturingLogger();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker, tenant: "acme") with { Logger = log });
        await CrearStreamDeEstadoAsync(broker);
        await using var watch = await bus.State.WatchAsync(Clientes, (_, _, _) => Task.CompletedTask);
        await using var ops = Abrir(broker);
        var config = (await ops.Js.GetConsumerAsync("STATE_CLIENTES", watch.Durable)).Info.Config;
        await ops.Js.DeleteConsumerAsync("STATE_CLIENTES", watch.Durable);
        Assert.True(await EsperarAsync(() => log.Lines.Any(l => l.Contains("se borró", StringComparison.Ordinal))), string.Join('\n', log.Lines));

        config.FilterSubject = "state.clientes.cliente.v1.globex.*";
        await ops.Js.CreateConsumerAsync("STATE_CLIENTES", config);
        Assert.True(await EsperarAsync(() => log.Lines.Any(l => l.Contains("filter_subject", StringComparison.Ordinal))), string.Join('\n', log.Lines));
        Assert.DoesNotContain(log.Lines, l => l.Contains("reabierto", StringComparison.Ordinal));
    }

    [BrokerFact]
    public async Task G_OnSyncedLlegaAunqueLoPendienteLoTermineOtraCopia()
    {
        await using var broker = await BrokerAsync();
        await using var bus = await FluxBus.ConnectAsync(
            Opciones(broker, tenant: "acme") with { SyncPollInterval = TimeSpan.FromMilliseconds(200) });
        await using var duenio = await FluxBus.ConnectAsync(Opciones(broker, "crm-api", "acme"));
        await CrearStreamDeEstadoAsync(broker);
        await SembrarAsync(duenio, 1);

        var puerta = new TaskCompletionSource();
        var dentro = new TaskCompletionSource();
        await using var primero = await bus.State.WatchAsync(Clientes, async (_, _, _) =>
        {
            dentro.TrySetResult();
            await puerta.Task;
        });
        await dentro.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await using var segundo = await bus.State.WatchAsync(Clientes, (_, _, _) => Task.CompletedTask);
        await Task.Delay(700);
        Assert.False(segundo.Synced.IsCompleted, "hay una entrada sin confirmar: aún no está al día");
        puerta.SetResult();
        await segundo.Synced.WaitAsync(TimeSpan.FromSeconds(5));
    }
}

public partial class CorreccionesTests
{
    // ─── H: modo lector ──────────────────────────────────────────────────────

    [BrokerFact]
    public async Task H_UnEventoDeUnMinorPosteriorLlegaAlHandlerEnVezDeIrALaDlq()
    {
        await using var broker = await BrokerAsync();
        var bundle = SchemaBundle.FromFile(Path.Combine(ValidationTests.RepoRoot(), "schemas", "bundle.json"));
        var validacion = new ValidationOptions { Mode = ValidationMode.Strict, Bundle = bundle, OnConsume = true }.WithSchemaValidator();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker) with { Validation = validacion });
        var vistos = 0;
        await using var sub = await bus.SubscribeAsync(Subject, (e, _, _) =>
        {
            Interlocked.Increment(ref vistos);
            return Task.CompletedTask;
        });
        await using var productor = await FluxBus.ConnectAsync(Opciones(broker, "pedidos-api"));
        await using var ops = Abrir(broker);
        var modelo = await productor.PublishAsync(Subject, new
        {
            pedidoId = "ped-123",
            clienteId = "cli-987",
            aggregateVersion = 1,
            totalCents = 9990,
            moneda = "EUR",
            lineas = new[] { new { sku = "ABC-1", cantidad = 2, precioUnitarioCents = 4995 } },
        });
        var texto = System.Text.Encoding.UTF8.GetString(Envelope.Serialize(modelo))
            .Replace("/1.0.0.json", "/1.1.0.json", StringComparison.Ordinal)
            .Replace("\"moneda\":\"EUR\"", "\"moneda\":\"EUR\",\"campoNuevo\":true", StringComparison.Ordinal)
            .Replace(modelo.Id, Guid.NewGuid().ToString(), StringComparison.Ordinal);
        Assert.Contains("/1.1.0.json", texto, StringComparison.Ordinal);
        await ops.Js.PublishAsync(Subject, System.Text.Encoding.UTF8.GetBytes(texto));
        Assert.True(await EsperarAsync(() => vistos == 2), $"llegaron {vistos}");
    }
}
