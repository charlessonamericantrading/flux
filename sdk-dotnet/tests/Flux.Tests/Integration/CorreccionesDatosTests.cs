using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Xunit;

namespace Flux.Tests.Integration;

public partial class CorreccionesTests
{
    // ─── A: firma ────────────────────────────────────────────────────────────

    /// <summary>A-296: lo firmó otro lenguaje. La firma y la DLQ usan los bytes de <c>data</c> que llegaron.</summary>
    [BrokerFact]
    public async Task A_UnEventoFirmadoPorOtroLenguajeLlegaALaDlqConLosMismosBytes()
    {
        const string data = "{ \"tarifa\": 1E5, \"b\": 2.0, \"10\": -0.0, \"nota\": \"\\u00e1\\/\", \"b\": 3 }";
        var par = Ed25519Signing.GenerateKeyPair();
        // Se firma el texto a mano, con la clave privada y sin pasar por el SDK: es lo que haría otro lenguaje.
        string Firmado(string enviado)
        {
            var sobre = $"{{\"specversion\":\"1.0\",\"id\":\"{Guid.NewGuid()}\",\"source\":\"/produccion/pedidos-api\"," +
                "\"type\":\"com.flux.pedidos.pedido.creado.v1\",\"time\":\"2026-08-20T10:25:39.412Z\",\"datacontenttype\":\"application/json\"," +
                "\"dataschema\":\"https://schemas.internal/pedidos/pedido/creado/1.0.0.json\",\"correlationid\":\"c\",\"tenantid\":\"system\"," +
                "\"producerversion\":\"1.0.0\",\"dataclassification\":\"internal\",\"signkeyid\":\"pedidos-api-1\"";
            var bytes = System.Text.Encoding.UTF8.GetBytes(sobre + ",\"data\":" + data + "}");
            var firmante = new Org.BouncyCastle.Crypto.Signers.Ed25519Signer();
            firmante.Init(true, Org.BouncyCastle.Security.PrivateKeyFactory.CreateKey(Convert.FromBase64String(
                System.Text.RegularExpressions.Regex.Replace(par.PrivateKeyPem, "-----[^-]+-----|\\s", ""))));
            firmante.BlockUpdate(bytes, 0, bytes.Length);
            var texto = Convert.ToBase64String(firmante.GenerateSignature()).TrimEnd('=').Replace('+', '-').Replace('/', '_');
            return sobre + ",\"signature\":\"" + texto + "\",\"data\":" + enviado + "}";
        }

        await using var broker = await BrokerAsync();
        await using var bus = await FluxBus.ConnectAsync(Opciones(broker) with
        {
            Verifier = Ed25519Signing.CreateVerifier(new SigningOptions
            {
                PublicKeys = new Dictionary<string, string> { ["pedidos-api-1"] = par.PublicKeyPem },
                Verify = VerificationMode.Require,
            }),
        });
        await using var sub = await bus.SubscribeAsync(Subject, (_, _, _) => throw new PermanentException("no"));
        await using var nc = new NatsConnection(NatsOpts.Default with { Url = broker.Url });
        var js = new NatsJSContext(nc);

        string[] enviados = [Firmado(data), Firmado(data.Replace("2.0", "2", StringComparison.Ordinal))];
        List<(string Subject, string? Ttl, string Body)> dlq = [];
        for (var n = 0; n < 2; n++)
        {
            await js.PublishAsync(Subject, System.Text.Encoding.UTF8.GetBytes(enviados[n]));
            for (var i = 0; i < 100 && dlq.Count <= n; i++)
            {
                await Task.Delay(100);
                dlq = await LeerAsync(broker, "DLQ_PEDIDOS");
            }
        }

        Assert.Contains("\"dlqreason\":\"permanent\"", dlq[0].Body, StringComparison.Ordinal);
        Assert.Contains("\"dlqerror\":\"INVALID_SIGNATURE", dlq[1].Body, StringComparison.Ordinal);
        Assert.Equal(enviados, dlq.Select(x => System.Text.RegularExpressions.Regex.Replace(x.Body, "\"dlqreason\".*?\"dlqtime\":\"[^\"]*\",", "")));
    }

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
