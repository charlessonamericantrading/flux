using System.Diagnostics;
using NATS.Client.JetStream.Models;
using Xunit;

namespace Flux.Tests.Integration;

public partial class CorreccionesTests
{
    // ─── E: publicar dice la verdad ──────────────────────────────────────────

    private static void Senal(int pid, string senal)
    {
        Process.Start("kill", $"-{senal} {pid}")!.WaitForExit();

        // `kill` vuelve antes de que la parada llegue a todos los hilos, y el que sigue en marcha todavía contesta.
        var limite = Stopwatch.StartNew();
        while (senal == "STOP" && limite.Elapsed < TimeSpan.FromSeconds(5) &&
               Directory.GetDirectories($"/proc/{pid}/task").Any(
                   h => !File.ReadAllText(h + "/status").Contains("State:\tT", StringComparison.Ordinal)))
        {
            Thread.Sleep(1);
        }
    }

    private static Task<TestBroker> BrokerConDisco(int? port, string dir) => TestBroker.StartAsync(
        (p, store, _) => $"port: {p}\njetstream {{ store_dir: \"{store}\" }}\n", port, dir);

    [BrokerFact]
    public async Task E_SinConexionFallaConNotConnectedYNoPublicaNadaAlVolver()
    {
        var dir = Directory.CreateTempSubdirectory("flux-disco-").FullName;
        var broker = await BrokerConDisco(null, dir);
        await using (var preparar = Abrir(broker))
        {
            await preparar.Js.CreateStreamAsync(new StreamConfig(Stream, ["pedidos.>"]) { AllowMsgTTL = true });
        }

        await using var bus = await FluxBus.ConnectAsync(
            Opciones(broker) with { PublishConnectWait = TimeSpan.FromMilliseconds(500) });
        await bus.PublishAsync(Subject, Pedido(0));
        await broker.StopAsync();
        Assert.True(await EsperarAsync(() => !bus.Connected));

        var t = Stopwatch.StartNew();
        var e = await Assert.ThrowsAsync<RetryableException>(() => bus.PublishAsync(Subject, Pedido(1)).WaitAsync(TimeSpan.FromSeconds(15)));
        Assert.Equal("NOT_CONNECTED", e.FluxCode);
        Assert.InRange(t.ElapsedMilliseconds, 500, 3000);

        await using var vuelto = await BrokerConDisco(broker.Port, dir);
        Assert.True(await EsperarAsync(() => bus.Connected));
        await Task.Delay(500);
        await using var ops = Abrir(vuelto);
        Assert.Equal(1, await ops.MensajesAsync(Stream));
    }

    [BrokerFact]
    public async Task E_UnAcusePerdidoSeRepiteConElMismoIdHastaSaberlo()
    {
        await using var broker = await BrokerAsync();
        await using var bus = await FluxBus.ConnectAsync(
            Opciones(broker) with { PublishAttemptTimeout = TimeSpan.FromMilliseconds(300) });
        await bus.PublishAsync(Subject, Pedido(0));
        Senal(broker.Pid, "STOP");
        Task<FluxEvent> envio;
        try
        {
            envio = bus.PublishAsync(Subject, Pedido(1));
            await Task.Delay(1200);
            Assert.False(envio.IsCompleted);
        }
        finally
        {
            Senal(broker.Pid, "CONT");
        }

        await envio.WaitAsync(TimeSpan.FromSeconds(10));
        await using var ops = Abrir(broker);
        Assert.Equal(2, await ops.MensajesAsync(Stream));
    }

    [BrokerFact]
    public async Task E_SiNoSeLlegaASaberEsPublishUnknown()
    {
        await using var broker = await BrokerAsync();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker) with
        {
            PublishAttemptTimeout = TimeSpan.FromMilliseconds(300),
            PublishRepeatMax = TimeSpan.FromSeconds(1),
        });
        await bus.PublishAsync(Subject, Pedido(0));
        Senal(broker.Pid, "STOP");
        try
        {
            var e = await Assert.ThrowsAsync<RetryableException>(() => bus.PublishAsync(Subject, Pedido(1)).WaitAsync(TimeSpan.FromSeconds(15)));
            Assert.Equal("PUBLISH_UNKNOWN", e.FluxCode);
        }
        finally
        {
            Senal(broker.Pid, "CONT");
        }
    }

    [BrokerFact]
    public async Task E_UnNoDelBrokerEsUnFalloNormalYNoSeRepite()
    {
        await using var broker = await BrokerAsync();
        var log = new CapturingLogger();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker) with { Logger = log });
        await bus.PublishAsync(Subject, Pedido(0));
        await using var ops = Abrir(broker);
        await ops.Js.DeleteStreamAsync(Stream);
        var t = Stopwatch.StartNew();
        var e = await Assert.ThrowsAnyAsync<Exception>(() => bus.PublishAsync(Subject, Pedido(1)));
        Assert.IsNotType<RetryableException>(e);
        Assert.InRange(t.ElapsedMilliseconds, 0, 3000);
        Assert.DoesNotContain(log.Lines, l => l.Contains("sin acuse", StringComparison.Ordinal));
    }
}
