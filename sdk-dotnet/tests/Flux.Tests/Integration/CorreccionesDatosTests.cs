using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Xunit;

namespace Flux.Tests.Integration;

public partial class CorreccionesTests
{
    // ─── B: datos sensibles ──────────────────────────────────────────────────

    private static async Task<List<(string Subject, string? Ttl, string Body)>> LeerAsync(TestBroker broker, string stream)
    {
        await using var nc = new NatsConnection(NatsOpts.Default with { Url = broker.Url });
        var js = new NatsJSContext(nc);
        var info = (await js.GetStreamAsync(stream)).Info;
        var lista = new List<(string, string?, string)>();
        var consumer = await js.CreateOrderedConsumerAsync(stream);
        await foreach (var m in consumer.FetchNoWaitAsync<byte[]>(new NatsJSFetchOpts { MaxMsgs = (int)info.State.Messages + 1 }))
        {
            string? ttl = m.Headers is not null && m.Headers.TryGetValue("Nats-TTL", out var v) ? v.ToString() : null;
            lista.Add((m.Subject, ttl, System.Text.Encoding.UTF8.GetString(m.Data!)));
        }

        return lista;
    }

    [BrokerFact]
    public async Task B_LoSensibleLlevaNatsTtlEnElEventoYEnSuCopiaDeLaDlq()
    {
        await using var broker = await BrokerAsync();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker));
        var muertos = 0;
        await using var sub = await bus.SubscribeAsync(
            Subject, (_, _, _) => throw new PermanentException("no"));

        await using var nc = new NatsConnection(NatsOpts.Default with { Url = broker.Url });
        var js = new NatsJSContext(nc);
        var i2 = 0;
        foreach (var c in new[] { DataClassification.Public, DataClassification.Internal, DataClassification.Confidential, DataClassification.Restricted })
        {
            await bus.PublishAsync(Subject, Pedido(i2++), new PublishOptions { Classification = c });
        }

        // Dos POISON: el que declara su clasificación la conserva; el ilegible es `confidential`.
        await js.PublishAsync(Subject, "{\"dataclassification\":\"restricted\"}"u8.ToArray());
        await js.PublishAsync(Subject, "no es JSON"u8.ToArray());

        List<(string Subject, string? Ttl, string Body)> dlq = [];
        for (var i = 0; i < 100 && (muertos = dlq.Count) < 6; i++)
        {
            await Task.Delay(100);
            dlq = await LeerAsync(broker, "DLQ_PEDIDOS");
        }

        var eventos = await LeerAsync(broker, Stream);
        Assert.Equal(new string?[] { null, null, "604800", "86400" }, eventos.Take(4).Select(x => x.Ttl));
        Assert.Equal(6, dlq.Count);
        string? Ttl(string marca) => Assert.Single(dlq, x => x.Body.Contains(marca, StringComparison.Ordinal)).Ttl;
        Assert.Null(Ttl("\"ped-0\""));
        Assert.Equal("604800", Ttl("\"ped-2\""));
        Assert.Equal("86400", Ttl("\"ped-3\""));
        Assert.Equal(
            new string?[] { "604800", "86400" },
            dlq.Where(x => x.Body.Contains("poison.capturado", StringComparison.Ordinal)).Select(x => x.Ttl).Order(StringComparer.Ordinal));
    }

    [BrokerFact]
    public async Task B_UnStreamSinAllowMsgTtlEsNotProvisionedYNoSePublica()
    {
        await using var broker = await BrokerAsync();
        await using var nc = new NatsConnection(NatsOpts.Default with { Url = broker.Url });
        var js = new NatsJSContext(nc);
        await js.CreateStreamAsync(new StreamConfig(Stream, ["pedidos.>"]));
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker));

        var e = await Assert.ThrowsAsync<NotProvisionedException>(
            () => bus.PublishAsync(Subject, Pedido(), new PublishOptions { Classification = DataClassification.Confidential }));
        Assert.Contains("flux provision", e.Message, StringComparison.Ordinal);
        Assert.Contains("allow_msg_ttl", e.Message, StringComparison.Ordinal);
        Assert.Equal(0UL, (ulong)(await js.GetStreamAsync(Stream)).Info.State.Messages);
    }
}
