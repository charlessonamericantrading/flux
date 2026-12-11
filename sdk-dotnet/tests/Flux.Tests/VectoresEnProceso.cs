// Los vectores de conformance/harness/vectors.json ejecutados EN PROCESO: lo mismo que hace el arnés cruzado (`Flux.ConformanceHarness`),
// sin Node ni procesos, para que `dotnet test` solo ya demuestre que el SDK da los bytes y los códigos de la spec.
//
// El arnés y este intérprete llaman a las MISMAS funciones del SDK (`StateProtocol`, `RpcProtocol`): lo que se duplica es el mapeo de la
// entrada plana, no ninguna regla.

using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using Flux.Tests.Integration;

namespace Flux.Tests;

/// <summary>El resultado de una operación del arnés: bytes, un subject o los milisegundos efectivos de un timeout.</summary>
internal sealed record Salida(byte[]? Bytes, string? Subject, int? EffectiveMs);

internal static class VectoresEnProceso
{
    public static JsonObject Raiz { get; } = JsonNode.Parse(File.ReadAllText(Path.Combine(Prereq.RepoRoot, "conformance", "harness", "vectors.json")))!.AsObject();

    /// <summary>Un vector por id, de un bloque (<c>stateVectors</c>, <c>rpcVectors</c>, <c>ajustesVectors</c>).</summary>
    public static JsonObject Vector(string bloque, string id) =>
        Raiz[bloque]!.AsArray().Single(x => x!["id"]!.GetValue<string>() == id)!.AsObject();

    public static IEnumerable<object[]> Ids(string bloque) =>
        Raiz[bloque]!.AsArray().Select(v => new object[] { v!["id"]!.GetValue<string>() });

    /// <summary>La entrada de un vector como la lee el arnés: con <c>dataTexto</c> inyectado como TEXTO CRUDO (sin reserializar).</summary>
    public static JsonDocument Entrada(JsonObject vector)
    {
        var entrada = vector["input"]!.AsObject();
        var texto = entrada.ToJsonString();
        if (vector["dataTexto"] is { } crudo)
        {
            // `dataTexto` es el TEXTO de `data` (con sus espacios, escapes o claves repetidas): se inyecta sin reserializar.
            texto = texto[..^1] + ",\"data\":" + crudo.GetValue<string>() + "}";
        }

        return JsonDocument.Parse(texto);
    }

    private static string? Texto(JsonElement o, string nombre) =>
        o.TryGetProperty(nombre, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    private static DataClassification? Clasificacion(string? t) =>
        t switch
        {
            null => null,
            "public" => DataClassification.Public,
            "internal" => DataClassification.Internal,
            "confidential" => DataClassification.Confidential,
            "restricted" => DataClassification.Restricted,
            _ => (DataClassification)(-1),
        };

    private static StateProtocol.EventInput EntradaDeEstado(JsonElement e) =>
        new()
        {
            Contract = Texto(e, "contract")!,
            TenantId = Texto(e, "tenantId")!,
            Key = Texto(e, "key")!,
            Id = Texto(e, "id")!,
            Source = Texto(e, "source")!,
            Time = Texto(e, "time")!,
            CorrelationId = Texto(e, "correlationid")!,
            ProducerVersion = Texto(e, "producerversion")!,
            Classification = Clasificacion(Texto(e, "classification")),
            Data = e.GetProperty("data"),
            CausationId = Texto(e, "causationid"),
            TraceParent = Texto(e, "traceparent"),
            TraceState = Texto(e, "tracestate"),
        };

    private static RpcProtocol.RequestRef Referencia(JsonElement r) =>
        new(Texto(r, "operation")!, Texto(r, "id")!, Texto(r, "correlationid")!, Texto(r, "tenantid")!, Texto(r, "subject"), Texto(r, "partitionkey"));

    /// <summary>Ejecuta una operación. Un rechazo LANZA: el que llama saca el código con <see cref="CodigoDe"/>.</summary>
    public static Salida Ejecuta(string op, JsonElement e)
    {
        switch (op)
        {
            case "state-build":
                return new Salida(Envelope.Serialize(StateProtocol.BuildEvent(EntradaDeEstado(e))), null, null);
            case "state-tombstone":
                return new Salida(
                    Envelope.Serialize(StateProtocol.BuildTombstone(new StateProtocol.TombstoneInput
                    {
                        Contract = Texto(e, "contract")!,
                        TenantId = Texto(e, "tenantId")!,
                        Key = Texto(e, "key")!,
                        Id = Texto(e, "id")!,
                        Source = Texto(e, "source")!,
                        Time = Texto(e, "time")!,
                        CorrelationId = Texto(e, "correlationid")!,
                        ProducerVersion = Texto(e, "producerversion")!,
                        AggregateVersion = e.GetProperty("aggregateVersion"),
                        CausationId = Texto(e, "causationid"),
                        TraceParent = Texto(e, "traceparent"),
                        TraceState = Texto(e, "tracestate"),
                    })),
                    null,
                    null);
            case "state-subject":
                return new Salida(null, StateProtocol.Subject(Texto(e, "contract")!, Texto(e, "tenantId")!, Texto(e, "key")!), null);
            case "state-dlq":
            {
                var original = EntradaDeEstado(e.GetProperty("original"));
                var d = e.GetProperty("dlq");
                var ev = StateProtocol.ToDlqEvent(StateProtocol.BuildEvent(original), new StateProtocol.DlqInfo(
                    original.Key,
                    e.GetProperty("revision").GetInt64(),
                    d.GetProperty("reason").Deserialize<DlqReason>(Envelope.JsonOptions),
                    d.GetProperty("attempts").GetInt32(),
                    Texto(d, "consumer")!,
                    Texto(d, "error")!,
                    Texto(d, "dlqtime")!));
                return new Salida(Envelope.Serialize(ev), null, null);
            }

            case "rpc-request":
                return new Salida(
                    RpcProtocol.Encode(RpcProtocol.BuildRequest(new RpcProtocol.RequestInput
                    {
                        Operation = Texto(e, "operation")!,
                        TenantId = Texto(e, "tenantId")!,
                        AggregateId = Texto(e, "aggregateId"),
                        Id = Texto(e, "id")!,
                        Source = Texto(e, "source")!,
                        Time = Texto(e, "time")!,
                        CorrelationId = Texto(e, "correlationid")!,
                        CausationId = Texto(e, "causationid"),
                        ProducerVersion = Texto(e, "producerversion")!,
                        Classification = Clasificacion(Texto(e, "classification")) ?? (DataClassification)(-1),
                        Data = e.GetProperty("data"),
                        TraceParent = Texto(e, "traceparent"),
                        TraceState = Texto(e, "tracestate"),
                    })),
                    null,
                    null);
            case "rpc-reply":
                return new Salida(
                    RpcProtocol.Encode(RpcProtocol.BuildReply(new RpcProtocol.ReplyInput
                    {
                        Request = Referencia(e.GetProperty("request")),
                        Id = Texto(e, "id")!,
                        Source = Texto(e, "source")!,
                        Time = Texto(e, "time")!,
                        ProducerVersion = Texto(e, "producerversion")!,
                        Classification = Clasificacion(Texto(e, "classification")) ?? (DataClassification)(-1),
                        Data = e.GetProperty("data"),
                        TraceParent = Texto(e, "traceparent"),
                    })),
                    null,
                    null);
            case "rpc-error":
                return new Salida(
                    RpcProtocol.Encode(RpcProtocol.BuildError(new RpcProtocol.ErrorInput
                    {
                        Request = Referencia(e.GetProperty("request")),
                        Id = Texto(e, "id")!,
                        Source = Texto(e, "source")!,
                        Time = Texto(e, "time")!,
                        ProducerVersion = Texto(e, "producerversion")!,
                        Error = e.GetProperty("error"),
                        TraceParent = Texto(e, "traceparent"),
                    })),
                    null,
                    null);
            case "rpc-operation":
                return new Salida(null, RpcProtocol.Subject(Texto(e, "operation")!), null);
            case "rpc-timeout":
            {
                JsonElement? t = e.TryGetProperty("timeoutMs", out var v) ? v : null;
                return new Salida(null, null, RpcProtocol.ResolveTimeout(t));
            }

            default:
                throw new InvalidOperationException(op);
        }
    }

    /// <summary>El código estable de un rechazo: el que daría el arnés cruzado.</summary>
    public static string CodigoDe(Exception e) =>
        e switch
        {
            ClassifiedException c => c.FluxCode,
            EnvelopeInputException i => i.Code,
            _ => e.GetType().Name,
        };

    public static string Sha256(byte[] b) => Convert.ToHexString(SHA256.HashData(b)).ToLowerInvariant();

    /// <summary>Comprueba un vector contra lo que dice esperar (<c>sha256</c>, <c>length</c>, <c>expectSubject</c>, <c>expectEffectiveMs</c>, <c>expect</c> o <c>differsFrom</c>).</summary>
    public static void Comprueba(string bloque, string id)
    {
        var v = Vector(bloque, id);
        var op = v["op"]!.GetValue<string>();
        using var entrada = Entrada(v);

        if (v["expect"]?.GetValue<string>() is { } codigo)
        {
            var error = Xunit.Record.Exception(() => Ejecuta(op, entrada.RootElement));
            Xunit.Assert.True(error is not null, $"{id}: esperaba el rechazo {codigo} y la operación no lo rechazó");
            Xunit.Assert.Equal(codigo, CodigoDe(error!));
            return;
        }

        var salida = Ejecuta(op, entrada.RootElement);
        if (v["expectSubject"]?.GetValue<string>() is { } subject)
        {
            Xunit.Assert.Equal(subject, salida.Subject);
        }

        if (v["expectEffectiveMs"] is { } ms)
        {
            Xunit.Assert.Equal(ms.GetValue<int>(), salida.EffectiveMs);
        }

        if (v["sha256"]?.GetValue<string>() is { } sha)
        {
            Xunit.Assert.Equal(sha, Sha256(salida.Bytes!));
            if (v["length"] is { } largo)
            {
                Xunit.Assert.Equal(largo.GetValue<int>(), salida.Bytes!.Length);
            }
        }

        if (v["differsFrom"]?.GetValue<string>() is { } otro)
        {
            var o = Vector(bloque, otro);
            using var otraEntrada = Entrada(o);
            var distinto = Ejecuta(o["op"]!.GetValue<string>(), otraEntrada.RootElement);
            Xunit.Assert.NotEqual(Convert.ToBase64String(distinto.Bytes!), Convert.ToBase64String(salida.Bytes!));
        }
    }
}
