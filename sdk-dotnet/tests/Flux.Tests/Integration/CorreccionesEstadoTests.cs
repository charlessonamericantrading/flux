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
