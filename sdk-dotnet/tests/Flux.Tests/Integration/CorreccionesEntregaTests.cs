using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Xunit;

namespace Flux.Tests.Integration;

public partial class CorreccionesTests
{
    private const string Durable = "facturacion-api__pedidos_pedido_v1_creado";
    private static readonly FluxHandler Nada = (_, _, _) => Task.CompletedTask;

    private sealed class Ops(NatsConnection nc) : IAsyncDisposable
    {
        public NatsConnection Nc { get; } = nc;

        public NatsJSContext Js { get; } = new(nc);

        public ValueTask DisposeAsync() => Nc.DisposeAsync();

        public async Task<ConsumerInfo> InfoAsync() => (await Js.GetConsumerAsync(Stream, Durable)).Info;

        public async Task<long> MensajesAsync(string stream) => (long)(await Js.GetStreamAsync(stream)).Info.State.Messages;
    }

    private static Ops Abrir(TestBroker broker) => new(new NatsConnection(NatsOpts.Default with { Url = broker.Url }));

    /// <summary>Cuenta los <c>+WPI</c> por secuencia del stream, mirando lo que el SDK publica en los subjects de ack.</summary>
    private static async Task<(ConcurrentDictionary<ulong, int> Wpi, IAsyncDisposable Sub)> MirarAcksAsync(Ops ops)
    {
        var wpi = new ConcurrentDictionary<ulong, int>();
        var sub = await ops.Nc.SubscribeCoreAsync<string>("$JS.ACK.>");
        _ = Task.Run(async () =>
        {
            await foreach (var m in sub.Msgs.ReadAllAsync())
            {
                if (m.Data == "+WPI")
                {
                    wpi.AddOrUpdate(ulong.Parse(m.Subject.Split('.')[5]), 1, (_, n) => n + 1);
                }
            }
        });
        await ops.Nc.PingAsync();
        return (wpi, sub);
    }

    // ─── D: pedir solo lo que cabe ───────────────────────────────────────────

    [BrokerFact]
    public async Task D_ConUnHandlerLentoNoSePideMasDeLoQueCabeEnUnSegundo()
    {
        await using var broker = await BrokerAsync();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker));
        for (var i = 0; i < 40; i++)
        {
            await bus.PublishAsync(Subject, Pedido(i));
        }

        var hechos = 0;
        await using var sub = await bus.SubscribeAsync(Subject, async (_, _, _) =>
        {
            await Task.Delay(300);
            Interlocked.Increment(ref hechos);
        });
        await using var ops = Abrir(broker);
        var maximo = 0L;
        while (hechos < 8)
        {
            maximo = Math.Max(maximo, (await ops.InfoAsync()).NumAckPending);
            await Task.Delay(50);
        }

        Assert.InRange(maximo, 1, 4);
    }

    [BrokerFact]
    public async Task D_TodoLoQueSeTieneEnLaManoRecibeWip()
    {
        await using var broker = await BrokerAsync();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker) with { WipInterval = TimeSpan.FromMilliseconds(100) });
        for (var i = 0; i < 10; i++)
        {
            await bus.PublishAsync(Subject, Pedido(i));
        }

        await using var ops = Abrir(broker);
        var (wpi, espia) = await MirarAcksAsync(ops);
        await using var _ = espia;
        var puerta = new TaskCompletionSource();
        var n = 0;
        // El primero es instantáneo: el lote siguiente trae todos los demás, y el segundo se atasca.
        await using var sub = await bus.SubscribeAsync(Subject, async (_, _, _) =>
        {
            if (Interlocked.Increment(ref n) == 2)
            {
                await puerta.Task;
            }
        });
        Assert.True(
            await EsperarAsync(() => Enumerable.Range(2, 9).All(s => wpi.GetValueOrDefault((ulong)s) >= 2)),
            string.Join(" ", wpi.Select(x => $"{x.Key}:{x.Value}")));
        puerta.SetResult();
    }

    [BrokerFact]
    public async Task D_SiElDurableDesapareceSeAvisaYSeReabre()
    {
        await using var broker = await BrokerAsync();
        var log = new CapturingLogger();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker) with { Logger = log });
        var recibidos = 0;
        await using var sub = await bus.SubscribeAsync(Subject, (_, _, _) =>
        {
            Interlocked.Increment(ref recibidos);
            return Task.CompletedTask;
        });
        await using var ops = Abrir(broker);
        var config = (await ops.InfoAsync()).Config;
        await ops.Js.DeleteConsumerAsync(Stream, Durable);
        Assert.True(await EsperarAsync(() => log.Lines.Any(l => l.Contains("se borró", StringComparison.Ordinal))), string.Join('\n', log.Lines));

        await ops.Js.CreateConsumerAsync(Stream, config);
        await bus.PublishAsync(Subject, Pedido());
        Assert.True(await EsperarAsync(() => recibidos == 1), string.Join('\n', log.Lines));
        Assert.Contains(log.Lines, l => l.Contains("reabierto", StringComparison.Ordinal));
    }

    [BrokerFact]
    public async Task D_UnDurableRecreadoConOtroFiltroNoSeReabreYSeDicePorQue()
    {
        await using var broker = await BrokerAsync();
        var log = new CapturingLogger();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker) with { Logger = log });
        var recibidos = 0;
        await using var sub = await bus.SubscribeAsync(Subject, (_, _, _) =>
        {
            Interlocked.Increment(ref recibidos);
            return Task.CompletedTask;
        });
        await using var ops = Abrir(broker);
        var config = (await ops.InfoAsync()).Config;
        await ops.Js.DeleteConsumerAsync(Stream, Durable);
        Assert.True(await EsperarAsync(() => log.Lines.Any(l => l.Contains("se borró", StringComparison.Ordinal))), string.Join('\n', log.Lines));

        config.FilterSubject = "pedidos.pedido.v1.cancelado";
        await ops.Js.CreateConsumerAsync(Stream, config);
        await bus.PublishAsync("pedidos.pedido.v1.cancelado", Pedido());
        Assert.True(await EsperarAsync(() => log.Lines.Any(l => l.Contains("filter_subject", StringComparison.Ordinal))), string.Join('\n', log.Lines));
        Assert.DoesNotContain(log.Lines, l => l.Contains("reabierto", StringComparison.Ordinal));
        Assert.Equal(0, recibidos);
    }

    [BrokerFact]
    public async Task D_UnaPeticionPerdidaSeNotaEnMenosDe15SegundosYSeVuelveAPedir()
    {
        await using var broker = await BrokerAsync();
        await using var ops = Abrir(broker);
        var peticiones = new ConcurrentQueue<string>();
        await using var espia = await ops.Nc.SubscribeCoreAsync<string>("$JS.API.CONSUMER.MSG.NEXT.>");
        _ = Task.Run(async () =>
        {
            await foreach (var m in espia.Msgs.ReadAllAsync())
            {
                if (m.Data!.Length > 1) // el pull mal formado a propósito que comprueba el permiso
                {
                    peticiones.Enqueue(m.Data);
                }
            }
        });
        await ops.Nc.PingAsync();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker));
        await using var sub = await bus.SubscribeAsync(Subject, Nada);
        Assert.True(await EsperarAsync(() => peticiones.Count >= 2), "no vuelve a pedir");

        // La petición caduca sola en el broker, y al doble de eso el SDK la da por perdida (A-285).
        using var doc = System.Text.Json.JsonDocument.Parse(peticiones.First());
        Assert.InRange(TimeSpan.FromTicks(doc.RootElement.GetProperty("expires").GetInt64() / 100).TotalSeconds, 0.1, 10);
    }

    // Al reiniciarse, el broker olvida la petición en curso y no la contesta nunca: o se da por perdida, o no se consume más.
    [BrokerFact]
    public async Task D_TrasReiniciarseElBrokerSeSigueConsumiendo()
    {
        var dir = Directory.CreateTempSubdirectory("flux-disco-").FullName;
        var broker = await BrokerConDisco(null, dir);
        var recibidos = 0;
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker));
        await using var sub = await bus.SubscribeAsync(Subject, (_, _, _) =>
        {
            Interlocked.Increment(ref recibidos);
            return Task.CompletedTask;
        });
        await bus.PublishAsync(Subject, Pedido(1));
        Assert.True(await EsperarAsync(() => recibidos == 1));
        await Task.Delay(300); // con otra petición ya en curso, sin nada que entregar

        await broker.StopAsync();
        await using var vuelto = await BrokerConDisco(broker.Port, dir);
        Assert.True(await EsperarAsync(() => bus.Connected));
        await bus.PublishAsync(Subject, Pedido(2));
        Assert.True(await EsperarAsync(() => recibidos == 2, 15), "conectado y sin consumir");
    }

    // ─── C: la DLQ no pierde nada ────────────────────────────────────────────

    private static async Task CrearDlqAsync(Ops ops) =>
        await ops.Js.CreateStreamAsync(new StreamConfig("DLQ_PEDIDOS", ["dlq.pedidos.>"]) { AllowMsgTTL = true });

    /// <summary>Deja un evento a punto de su entrega número <paramref name="entrega"/>: las anteriores se rechazan a mano.</summary>
    private static async Task PrepararEntregaAsync(FluxBus bus, Ops ops, int entrega)
    {
        await (await bus.SubscribeAsync(Subject, Nada)).UnsubscribeAsync();
        await bus.PublishAsync(Subject, Pedido());
        var consumer = await ops.Js.GetConsumerAsync(Stream, Durable);
        for (var i = 1; i < entrega; i++)
        {
            var m = await consumer.NextAsync<byte[]>();
            await m!.Value.NakAsync();
        }
    }

    [BrokerTheory]
    [InlineData(1)]
    [InlineData(6)]
    public async Task C_SiLaDlqFallaNoSePierdeElEvento(int entrega)
    {
        await using var broker = await BrokerAsync();
        var log = new CapturingLogger();
        await using var bus = await FluxBus.ConnectAsync(
            Opciones(broker) with { Logger = log, DlqBudget = TimeSpan.FromMilliseconds(600) });
        await using var ops = Abrir(broker);
        await PrepararEntregaAsync(bus, ops, entrega);
        await ops.Js.DeleteStreamAsync("DLQ_PEDIDOS");

        var intento = 0;
        await using var sub = await bus.SubscribeAsync(Subject, (_, d, _) =>
        {
            intento = d.Attempt;
            throw new PermanentException("no");
        });
        // Pasado el plazo de las que no son la última.
        await Task.Delay(entrega == 6 ? 2500 : 2000);
        Assert.Equal(entrega, intento);
        var rendido = log.Errors.Any(l => l.Contains("se reentregará", StringComparison.Ordinal));
        Assert.Equal(entrega < 6, rendido);
        Assert.Equal(1, (await ops.InfoAsync()).NumAckPending); // ni ack ni term

        await CrearDlqAsync(ops);
        if (entrega < 6)
        {
            // Ya se rindió: lo traerá la reentrega (ack_wait), no esta.
            await Task.Delay(1000);
            Assert.Equal(0, await ops.MensajesAsync("DLQ_PEDIDOS"));
            return;
        }

        var guardado = false;
        for (var i = 0; i < 100 && !guardado; i++)
        {
            await Task.Delay(100);
            guardado = await ops.MensajesAsync("DLQ_PEDIDOS") == 1 && (await ops.InfoAsync()).NumAckPending == 0;
        }

        Assert.True(guardado, string.Join('\n', log.Lines));
    }

    [BrokerFact]
    public async Task C_ElMismoEventoQueVuelveAFallarTieneSuPropiaEntradaEnLaDlq()
    {
        await using var broker = await BrokerAsync();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker));
        var n = 0;
        await using var sub = await bus.SubscribeAsync(Subject, (_, _, _) =>
        {
            Interlocked.Increment(ref n);
            throw new PermanentException("no");
        });
        await bus.PublishAsync(Subject, Pedido());
        await using var ops = Abrir(broker);
        var bytes = (await LeerAsync(broker, Stream))[0].Body;
        await ops.Js.PublishAsync(Subject, Encoding.UTF8.GetBytes(bytes)); // un replay: mismo `id`, sin `Nats-Msg-Id`
        Assert.True(await EsperarAsync(() => n == 2));
        await Task.Delay(300);
        Assert.Equal(2, await ops.MensajesAsync("DLQ_PEDIDOS"));
    }

    [BrokerFact]
    public async Task C_LoQueNoCabeNiSePublicaNiSeQuedaFueraDeLaDlq()
    {
        await using var broker = await BrokerAsync();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker));
        await using var sub = await bus.SubscribeAsync(Subject, (_, _, _) => throw new PermanentException("no"));
        var modelo = await bus.PublishAsync(Subject, new { relleno = "" });
        var sobre = Envelope.Serialize(modelo).Length;

        // `publish()` admite hasta el tope exacto y ni un byte más.
        await bus.PublishAsync(Subject, new { relleno = new string('a', Protocol.MaxEventBytes - sobre) });
        var e = await Assert.ThrowsAsync<EnvelopeException>(
            () => bus.PublishAsync(Subject, new { relleno = new string('a', Protocol.MaxEventBytes - sobre + 1) }));
        Assert.Contains("1040384", e.Message, StringComparison.Ordinal);

        // Un productor ajeno que no lo respeta: a la DLQ va sin `data`, con la referencia al original.
        await using var ops = Abrir(broker);
        var grande = Envelope.Serialize(modelo).AsSpan().ToArray();
        var texto = Encoding.UTF8.GetString(grande).Replace("\"relleno\":\"\"", "\"relleno\":\"" + new string('b', 1_048_500 - sobre) + "\"");
        var seq = (await ops.Js.PublishAsync(Subject, Encoding.UTF8.GetBytes(texto))).Seq;
        var omitido = "";
        for (var i = 0; i < 100 && omitido.Length == 0; i++)
        {
            await Task.Delay(100);
            omitido = (await LeerAsync(broker, "DLQ_PEDIDOS")).Select(x => x.Body)
                .FirstOrDefault(b => b.Contains("\"omitido\"", StringComparison.Ordinal)) ?? "";
        }

        Assert.Contains($"\"omitido\":\"data\",\"stream\":\"EVT_PEDIDOS\",\"seq\":{seq},\"bytes\":", omitido);
    }

    [BrokerFact]
    public async Task C_UnaCopiaDeUnMibJustoVaSinDataPorqueLasCabecerasTambienCuentan()
    {
        await using var broker = await BrokerAsync();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker));
        await using var sub = await bus.SubscribeAsync(Subject, (_, _, _) => throw new PermanentException("no"));
        await using var ops = Abrir(broker);
        var modelo = await bus.PublishAsync(Subject, new { relleno = "" });
        var texto = Encoding.UTF8.GetString(Envelope.Serialize(modelo));

        // Primero se mide cuánto añaden las extensiones `dlq*`; después se ajusta el relleno para que la copia mida 1 MiB justo.
        async Task<List<string>> CopiasAsync(int cuantas)
        {
            var copias = new List<string>();
            for (var i = 0; i < 100 && copias.Count < cuantas; i++)
            {
                await Task.Delay(100);
                copias = (await LeerAsync(broker, "DLQ_PEDIDOS")).Select(x => x.Body).ToList();
            }

            Assert.Equal(cuantas, copias.Count);
            return copias;
        }

        var sobrecoste = Encoding.UTF8.GetByteCount((await CopiasAsync(1))[0]) - Encoding.UTF8.GetByteCount(texto);

        var relleno = new string('c', Protocol.MaxMessageBytes - sobrecoste - Encoding.UTF8.GetByteCount(texto));
        await ops.Js.PublishAsync(Subject, Encoding.UTF8.GetBytes(texto.Replace("\"relleno\":\"\"", $"\"relleno\":\"{relleno}\"")));
        Assert.Contains("\"omitido\":\"data\"", (await CopiasAsync(2))[1]);
    }

    // ─── F: parar ────────────────────────────────────────────────────────────

    [BrokerFact]
    public async Task F_AlCerrarSeEsperaAlHandlerYSeDevuelveTodoLoPedidoSinEmpezar()
    {
        await using var broker = await BrokerAsync();
        var bus = await FluxBus.ConnectAsync(Opciones(broker));
        var vistos = new ConcurrentDictionary<string, int>();
        var n = 0;
        var atascado = new TaskCompletionSource();
        var terminado = false;
        await bus.SubscribeAsync(Subject, async (e, _, ct) =>
        {
            vistos.AddOrUpdate(e.Id, 1, (_, v) => v + 1);
            if (Interlocked.Increment(ref n) == 2)
            {
                atascado.SetResult();
                await Task.Delay(1500, ct);
                terminado = true;
            }
        });
        await using var otro = await FluxBus.ConnectAsync(Opciones(broker));
        for (var i = 0; i < 150; i++)
        {
            await otro.PublishAsync(Subject, Pedido(i));
        }

        await atascado.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await bus.DisposeAsync();
        Assert.True(terminado);

        // Todo lo que no llegó a ejecutarse está disponible YA, no dentro de 30 s.
        await using var sub = await otro.SubscribeAsync(Subject, (e, _, _) =>
        {
            vistos.AddOrUpdate(e.Id, 1, (_, v) => v + 1);
            return Task.CompletedTask;
        });
        Assert.True(await EsperarAsync(() => vistos.Count == 150, 10), $"{vistos.Count} de 150");
        Assert.All(vistos.Values, v => Assert.Equal(1, v));
    }

    [BrokerFact]
    public async Task F_AlCerrarSinNingunMensajeEsperandoNoSePierdeElQueLlegaJustoEntonces()
    {
        await using var broker = await BrokerAsync();
        await using var otro = await FluxBus.ConnectAsync(Opciones(broker));
        var vistos = new ConcurrentDictionary<string, int>();
        FluxHandler anota = (e, _, _) =>
        {
            vistos.AddOrUpdate(e.Id, 1, (_, v) => v + 1);
            return Task.CompletedTask;
        };
        var publicados = 0;
        for (var ronda = 0; ronda < 5; ronda++)
        {
            var bus = await FluxBus.ConnectAsync(Opciones(broker));
            await bus.SubscribeAsync(Subject, anota);
            var publicando = Task.Run(async () =>
            {
                for (var i = 0; i < 100; i++)
                {
                    await otro.PublishAsync(Subject, Pedido(i));
                }
            });
            await Task.Delay(20);
            await bus.DisposeAsync();
            await publicando;
            publicados += 100;
        }

        await using var ops = Abrir(broker);
        var antes = await ops.InfoAsync();
        await using var sub = await otro.SubscribeAsync(Subject, anota);
        var todos = await EsperarAsync(() => vistos.Count == publicados, 15);
        var despues = await ops.InfoAsync();
        Assert.True(
            todos,
            $"{vistos.Count} de {publicados}; al cerrar: sin confirmar {antes.NumAckPending}, pendientes {antes.NumPending}; " +
            $"después: {despues.NumAckPending}, {despues.NumPending}, reentregados {despues.NumRedelivered}");
    }

    [BrokerFact]
    public async Task F_AlCerrarConMensajesAunDeCaminoOtraCopiaLosTomaEnSegundos()
    {
        await using var broker = await BrokerAsync();
        await using var proxy = new RetardoProxy(broker.Port);
        await using var otro = await FluxBus.ConnectAsync(Opciones(broker));
        var bus = await FluxBus.ConnectAsync(Opciones(broker) with { Servers = proxy.Url });
        var deA = 0;
        await bus.SubscribeAsync(Subject, (_, _, _) =>
        {
            Interlocked.Increment(ref deA);
            return Task.CompletedTask;
        });
        for (var i = 0; i < 5; i++)
        {
            await otro.PublishAsync(Subject, Pedido(i)); // con esto el lote crece
        }

        Assert.True(await EsperarAsync(() => deA == 5));
        await Task.Delay(200);
        proxy.Retardo = TimeSpan.FromMilliseconds(400);
        for (var i = 5; i < 15; i++)
        {
            await otro.PublishAsync(Subject, Pedido(i));
        }

        await bus.DisposeAsync();
        var deB = 0;
        await using var sub = await otro.SubscribeAsync(Subject, (_, _, _) =>
        {
            Interlocked.Increment(ref deB);
            return Task.CompletedTask;
        });
        Assert.True(await EsperarAsync(() => deA + deB == 15, 8), $"A {deA}, B {deB}");
    }

    [BrokerTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_UnDurableConDosFiltrosOSinNingunoSeRechazaSinTocarlo(bool dos)
    {
        await using var broker = await BrokerAsync();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker));
        await bus.PublishAsync(Subject, Pedido());
        await using var ops = Abrir(broker);
        var config = new ConsumerConfig(Durable) { AckPolicy = ConsumerConfigAckPolicy.Explicit };
        if (dos)
        {
            config.FilterSubjects = [Subject, "pedidos.pedido.v1.anulado"];
        }

        await ops.Js.CreateConsumerAsync(Stream, config);
        await Assert.ThrowsAsync<ConsumerConfigMismatchException>(() => bus.SubscribeAsync(Subject, Nada));
        var despues = (await ops.InfoAsync()).Config;
        Assert.Null(despues.FilterSubject);
        Assert.Equal(dos ? 2 : 0, despues.FilterSubjects?.Count ?? 0);
    }

    [BrokerFact]
    public async Task F_UnHandlerColgadoNoImpideCerrar()
    {
        await using var broker = await BrokerAsync();
        var log = new CapturingLogger();
        var bus = await FluxBus.ConnectAsync(Opciones(broker) with { Logger = log, ShutdownWait = TimeSpan.FromMilliseconds(300) });
        var dentro = new TaskCompletionSource();
        var cancelado = new TaskCompletionSource();
        await bus.SubscribeAsync(Subject, async (_, _, ct) =>
        {
            ct.Register(cancelado.SetResult);
            dentro.SetResult();
            await new TaskCompletionSource().Task;
        });
        await bus.PublishAsync(Subject, Pedido());
        await dentro.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var t = Stopwatch.StartNew();
        await bus.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        Assert.InRange(t.ElapsedMilliseconds, 250, 5000); // el temporizador puede adelantarse unos ms
        Assert.True(cancelado.Task.IsCompleted);
        Assert.Contains(log.Lines, l => l.Contains("sigue en marcha", StringComparison.Ordinal));
    }
}
