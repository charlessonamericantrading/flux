// Arnés de conformidad cruzada — SDK de .NET.
// Contrato: conformance/harness/README.md
//
// Lee UNA operación por stdin, escribe UN resultado por stdout, sale con 0 SIEMPRE.
// Deliberadamente delgado: toda lógica aquí es lógica que no está en el SDK y que el
// runner, por tanto, no verifica.
//
// Se invoca como dice conformance/harnesses.json:
//
//   cd sdk-dotnet && dotnet run -v quiet --project tools/Flux.ConformanceHarness/Flux.ConformanceHarness.csproj

using System.Text.Encodings.Web;
using System.Text.Json;

namespace Flux.Conformance;

/// <summary>Punto de entrada del arnés. No forma parte de la API del SDK.</summary>
internal static class Program
{
    /// <summary>
    /// Lo que el arnés responde. <c>Bytes</c> y <c>Code</c> son excluyentes; <c>Detail</c>
    /// es informativo y el runner no lo compara.
    /// </summary>
    private sealed record Resultado(bool Ok, string? Bytes = null, string? Code = null, string? Detail = null, string? Subject = null, string? Id = null, int? EffectiveMs = null);

    private static int Main()
    {
        Resultado resultado;
        try
        {
            using var entrada = LeerEntrada();
            resultado = Ejecutar(entrada.RootElement);
        }
        catch (Exception e)
        {
            // Un fallo de la operación se REPORTA, no se propaga: exit != 0 significaría
            // que el arnés está roto, no que el caso falló.
            resultado = new Resultado(false, Code: CodigoDe(e), Detail: e.Message);
        }

        Escribir(resultado);
        return 0;
    }

    private static JsonDocument LeerEntrada()
    {
        using var stdin = Console.OpenStandardInput();
        using var buffer = new MemoryStream();
        stdin.CopyTo(buffer);
        return JsonDocument.Parse(buffer.ToArray());
    }

    private static Resultado Ejecutar(JsonElement entrada)
    {
        var op = Texto(entrada, "op");
        switch (op)
        {
            case "build":
                return Ok(Envelope.Serialize(Construir(entrada.GetProperty("event"))));

            case "dlq":
            {
                var evento = Construir(entrada.GetProperty("event"));
                if (entrada.TryGetProperty("signFirst", out var primero)
                    && primero.ValueKind == JsonValueKind.True)
                {
                    evento = Firmante(entrada.GetProperty("signing")).Sign(evento);
                }

                var d = entrada.GetProperty("dlq");
                var conDlq = Envelope.ToDlqEvent(evento, new Envelope.DlqInfo(
                    d.GetProperty("reason").Deserialize<DlqReason>(Envelope.JsonOptions),
                    d.GetProperty("attempts").GetInt32(),
                    Texto(d, "consumer")!,
                    Texto(d, "error")!));

                // `dlqtime` lo fija el vector: si lo pusiera el SDK —y lo pone, ToDlqEvent
                // sella DateTimeOffset.UtcNow— los bytes no serían comparables entre
                // ejecuciones, y mucho menos entre lenguajes. Se sobrescribe solo ese
                // atributo: el orden de claves, el recorte de `dlqerror` y todo lo demás
                // siguen siendo los del SDK.
                return Ok(Envelope.Serialize(conDlq with { DlqTime = Texto(d, "dlqtime") }));
            }

            case "sign":
                return Ok(Envelope.Serialize(
                    Firmante(entrada.GetProperty("signing")).Sign(Construir(entrada.GetProperty("event")))));

            case "verify":
            {
                var evento = Envelope.ParseEvent(Convert.FromBase64String(Texto(entrada, "bytes")!));

                var claves = new Dictionary<string, string>(StringComparer.Ordinal);
                foreach (var clave in entrada.GetProperty("publicKeys").EnumerateObject())
                {
                    claves[clave.Name] = clave.Value.GetString()!;
                }

                var modo = entrada.TryGetProperty("mode", out var m) && m.ValueKind == JsonValueKind.String
                    ? Enum.Parse<VerificationMode>(m.GetString()!, ignoreCase: true)
                    : VerificationMode.Require;

                var verificador = Ed25519Signing.CreateVerifier(new SigningOptions
                {
                    PublicKeys = claves,
                    Verify = modo,
                })!;

                try
                {
                    verificador.Check(evento);
                    return new Resultado(true);
                }
                catch (ClassifiedException e)
                {
                    return new Resultado(false, Code: e.FluxCode);
                }
            }

            case "parse":
                Envelope.ParseEvent(Convert.FromBase64String(Texto(entrada, "bytes")!));
                return new Resultado(true);

            // El `id` determinista de un hecho importado (01-envelope.md §2.6.1; conformance/cases/cross-sdk-external-id.json).
            // `externalKey: { repeat, times }` se expande para no pegar 513 caracteres en el caso. Un rechazo es `{ ok: false }` sin código.
            case "external-id":
                return IdExterno(entrada.TryGetProperty("input", out var plana) ? plana : entrada);

            // ─── Estado replicado (capacidad `state`) ─────────────────────────────────────────
            case "state-build":
                return Ok(Envelope.Serialize(StateProtocol.BuildEvent(EntradaDeEstado(entrada))));

            case "state-tombstone":
                return Ok(Envelope.Serialize(StateProtocol.BuildTombstone(new StateProtocol.TombstoneInput
                {
                    Contract = Texto(entrada, "contract")!,
                    TenantId = Texto(entrada, "tenantId")!,
                    Key = Texto(entrada, "key")!,
                    Id = Texto(entrada, "id")!,
                    Source = Texto(entrada, "source")!,
                    Time = Texto(entrada, "time")!,
                    CorrelationId = Texto(entrada, "correlationid")!,
                    ProducerVersion = Texto(entrada, "producerversion")!,
                    AggregateVersion = entrada.GetProperty("aggregateVersion"),
                    CausationId = Texto(entrada, "causationid"),
                    TraceParent = Texto(entrada, "traceparent"),
                    TraceState = Texto(entrada, "tracestate"),
                })));

            case "state-subject":
                return new Resultado(
                    true,
                    Subject: StateProtocol.Subject(Texto(entrada, "contract")!, Texto(entrada, "tenantId")!, Texto(entrada, "key")!));

            case "state-dlq":
            {
                var original = EntradaDeEstado(entrada.GetProperty("original"));
                var d = entrada.GetProperty("dlq");
                var evento = StateProtocol.BuildEvent(original);
                return Ok(Envelope.Serialize(StateProtocol.ToDlqEvent(evento, new StateProtocol.DlqInfo(
                    original.Key,
                    entrada.GetProperty("revision").GetInt64(),
                    d.GetProperty("reason").Deserialize<DlqReason>(Envelope.JsonOptions),
                    d.GetProperty("attempts").GetInt32(),
                    Texto(d, "consumer")!,
                    Texto(d, "error")!,
                    // `dlqtime` lo fija el vector; el SDK lo normaliza a la forma canónica (o lo rechaza).
                    Texto(d, "dlqtime")!))));
            }

            // ─── Petición/respuesta (capacidad `rpc`) ─────────────────────────────────────────
            case "rpc-request":
                return Ok(RpcProtocol.Encode(RpcProtocol.BuildRequest(new RpcProtocol.RequestInput
                {
                    Operation = Texto(entrada, "operation")!,
                    TenantId = Texto(entrada, "tenantId")!,
                    AggregateId = Texto(entrada, "aggregateId"),
                    Id = Texto(entrada, "id")!,
                    Source = Texto(entrada, "source")!,
                    Time = Texto(entrada, "time")!,
                    CorrelationId = Texto(entrada, "correlationid")!,
                    CausationId = Texto(entrada, "causationid"),
                    ProducerVersion = Texto(entrada, "producerversion")!,
                    Classification = Clasificacion(Texto(entrada, "classification")) ?? (DataClassification)(-1),
                    Data = entrada.GetProperty("data"),
                    TraceParent = Texto(entrada, "traceparent"),
                    TraceState = Texto(entrada, "tracestate"),
                })));

            case "rpc-reply":
                return Ok(RpcProtocol.Encode(RpcProtocol.BuildReply(new RpcProtocol.ReplyInput
                {
                    Request = Referencia(entrada.GetProperty("request")),
                    Id = Texto(entrada, "id")!,
                    Source = Texto(entrada, "source")!,
                    Time = Texto(entrada, "time")!,
                    ProducerVersion = Texto(entrada, "producerversion")!,
                    Classification = Clasificacion(Texto(entrada, "classification")) ?? (DataClassification)(-1),
                    Data = entrada.GetProperty("data"),
                    TraceParent = Texto(entrada, "traceparent"),
                })));

            case "rpc-error":
                return Ok(RpcProtocol.Encode(RpcProtocol.BuildError(new RpcProtocol.ErrorInput
                {
                    Request = Referencia(entrada.GetProperty("request")),
                    Id = Texto(entrada, "id")!,
                    Source = Texto(entrada, "source")!,
                    Time = Texto(entrada, "time")!,
                    ProducerVersion = Texto(entrada, "producerversion")!,
                    Error = entrada.GetProperty("error"),
                    TraceParent = Texto(entrada, "traceparent"),
                })));

            // El subject de NATS (`{ ok, subject }`) o el código estable del rechazo (INVALID_RPC_CALL o RESERVED_DOMAIN).
            case "rpc-operation":
                return new Resultado(true, Subject: RpcProtocol.Subject(Texto(entrada, "operation")!));

            // Los milisegundos efectivos, o INVALID_RPC_CALL. `timeoutMs` ausente es 5000; `null` NO es «ausente»: es inválido.
            case "rpc-timeout":
            {
                JsonElement? timeout = entrada.TryGetProperty("timeoutMs", out var t) ? t : null;
                return new Resultado(true, EffectiveMs: RpcProtocol.ResolveTimeout(timeout));
            }

            default:
                return new Resultado(false, Code: "UNSUPPORTED_OP", Detail: op);
        }
    }

    /// <summary>
    /// Construye el evento con los atributos TAL CUAL vienen del vector.
    /// </summary>
    /// <remarks>
    /// El arnés NO rellena nada: <c>id</c>, <c>time</c> y las extensiones vienen dados, o
    /// los bytes de dos SDKs no serían comparables.
    /// </remarks>
    private static FluxEvent Construir(JsonElement e) =>
        Envelope.BuildEvent(new Envelope.BuildEventInput
        {
            Subject = Texto(e, "subject")!,
            Data = e.GetProperty("data"),
            Id = Texto(e, "id")!,
            Source = Texto(e, "source")!,
            DataSchema = Texto(e, "dataschema")!,
            CorrelationId = Texto(e, "correlationid")!,
            TenantId = Texto(e, "tenantid")!,
            ProducerVersion = Texto(e, "producerversion")!,
            // Vía el convertidor del SDK y no con un switch propio: el mapeo del literal
            // del protocolo al enum es del SDK, y duplicarlo aquí sería lógica que el
            // runner no verifica.
            DataClassification = e.GetProperty("dataclassification")
                .Deserialize<DataClassification>(Envelope.JsonOptions),
            Time = Texto(e, "time") is { } t ? (DateTimeOffset?)Envelope.ParseTime(t) : null,
            AggregateId = Texto(e, "aggregateId"),
            CausationId = Texto(e, "causationid"),
            PartitionKey = Texto(e, "partitionkey"),
            TraceParent = Texto(e, "traceparent"),
            TraceState = Texto(e, "tracestate"),
        });

    /// <summary>
    /// La entrada plana de <c>state-build</c>. El arnés NO rellena nada: <c>id</c> y <c>time</c> vienen dados, y <c>dataschema</c> NO
    /// viene: lo deriva el SDK del contrato (es parte de lo que se compara).
    /// </summary>
    /// <remarks>
    /// Una clasificación que no es del protocolo se pasa como un valor fuera del enum: es el SDK quien la rechaza, EN SU ORDEN de
    /// validación (10-state.md §3.6). Convertirla aquí con una excepción propia haría ganar a la clasificación sobre un defecto
    /// anterior, que es justo el error que el orden de los vectores existe para cazar.
    /// </remarks>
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

    /// <summary>Lo que la respuesta hereda de la petición. El arnés lo da plano; el SDK lo saca del sobre recibido.</summary>
    private static RpcProtocol.RequestRef Referencia(JsonElement r) =>
        new(
            Texto(r, "operation")!,
            Texto(r, "id")!,
            Texto(r, "correlationid")!,
            Texto(r, "tenantid")!,
            Texto(r, "subject"),
            Texto(r, "partitionkey"));

    private static DataClassification? Clasificacion(string? texto) =>
        texto switch
        {
            null => null,
            "public" => DataClassification.Public,
            "internal" => DataClassification.Internal,
            "confidential" => DataClassification.Confidential,
            "restricted" => DataClassification.Restricted,
            _ => (DataClassification)(-1),
        };

    private static Resultado IdExterno(JsonElement e)
    {
        try
        {
            var clave = e.TryGetProperty("externalKey", out var k)
                ? k.ValueKind == JsonValueKind.Object
                    ? string.Concat(Enumerable.Repeat(k.GetProperty("repeat").GetString()!, k.GetProperty("times").GetInt32()))
                    : k.GetString()!
                : null!;
            var id = ExternalId.Of(Texto(e, "source")!, clave, Envelope.ParseTime(Texto(e, "time")!));
            return new Resultado(true, Id: id);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return new Resultado(false);
        }
    }

    private static IEventSigner Firmante(JsonElement signing) =>
        Ed25519Signing.CreateSigner(new SigningOptions
        {
            PrivateKeyPem = Texto(signing, "privateKeyPem"),
            KeyId = Texto(signing, "keyId"),
        })!;

    // ─── Entrada y salida ────────────────────────────────────────────────────

    /// <summary>El atributo como cadena, o <see langword="null"/> si falta o es <c>null</c>.</summary>
    private static string? Texto(JsonElement objeto, string nombre) =>
        objeto.TryGetProperty(nombre, out var valor) && valor.ValueKind == JsonValueKind.String
            ? valor.GetString()
            : null;

    /// <summary><c>bytes</c> va en base64 ESTÁNDAR (con relleno), como el <c>Buffer</c> de Node.</summary>
    private static Resultado Ok(byte[] evento) => new(true, Bytes: Convert.ToBase64String(evento));

    /// <summary>
    /// El <c>code</c> del error, que es lo que el runner compara entre los siete SDKs.
    /// </summary>
    /// <remarks>
    /// Sin código propio se cae al nombre del tipo: un arnés que devolviera siempre un
    /// código genérico haría pasar por idénticos SDKs que clasifican distinto.
    /// </remarks>
    private static string CodigoDe(Exception e) =>
        e switch
        {
            ClassifiedException c => c.FluxCode,
            // Los constructores puros del sobre (`state-build`…) rechazan con el código del parser o de la capacidad.
            EnvelopeInputException i => i.Code,
            _ => e.GetType().Name,
        };

    /// <summary>
    /// Escribe el resultado como UN objeto JSON en stdout, y nada más.
    /// </summary>
    /// <remarks>
    /// Se escriben BYTES sobre el stream estándar en vez de usar
    /// <see cref="Console.Out"/>: en Windows la consola recodificaría el UTF-8 a su
    /// codepage, que es justo lo que este arnés existe para comprobar.
    /// </remarks>
    private static void Escribir(Resultado resultado)
    {
        using var buffer = new MemoryStream();
        using (var writer = new Utf8JsonWriter(
            buffer,
            new JsonWriterOptions { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping }))
        {
            writer.WriteStartObject();
            writer.WriteBoolean("ok", resultado.Ok);
            if (resultado.Bytes is not null)
            {
                writer.WriteString("bytes", resultado.Bytes);
            }

            if (resultado.Subject is not null)
            {
                writer.WriteString("subject", resultado.Subject);
            }

            if (resultado.Id is not null)
            {
                writer.WriteString("id", resultado.Id);
            }

            if (resultado.EffectiveMs is { } ms)
            {
                writer.WriteNumber("effectiveMs", ms);
            }

            if (resultado.Code is not null)
            {
                writer.WriteString("code", resultado.Code);
            }

            if (resultado.Detail is not null)
            {
                writer.WriteString("detail", resultado.Detail);
            }

            writer.WriteEndObject();
        }

        var bytes = buffer.ToArray();
        using var stdout = Console.OpenStandardOutput();
        stdout.Write(bytes, 0, bytes.Length);
        stdout.Flush();
    }
}
