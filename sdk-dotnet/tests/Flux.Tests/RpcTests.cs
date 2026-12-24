// Petición/respuesta — lo que se comprueba SIN broker: la parte pura de 11-request-reply.md.
//
// Lo que depende del broker (el reparto entre instancias, `no responders`, la denegación, la parada ordenada) lo cubre
// Integration/RpcIntegrationTests.cs. Aquí: los vectores de rpc y de «Ajustes» de conformance/harness/vectors.json ejecutados EN PROCESO (los
// mismos que el arnés cruzado compara con Node y Rust, con el SHA-256 de la spec), la sintaxis de la operación, el timeout y las cinco
// comprobaciones que quien llama hace de lo que recibe (§4.3).

using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace Flux.Tests;

public class RpcTests
{
    public static IEnumerable<object[]> LosVectoresDeRpc() => VectoresEnProceso.Ids("rpcVectors");

    public static IEnumerable<object[]> LosAjustes() => VectoresEnProceso.Ids("ajustesVectors");

    /// <summary>
    /// TODOS los vectores de rpc, en proceso. Los cuatro con `sha256` son los bytes DE LA SPEC (11-request-reply.md §3.5, con su longitud); los de
    /// `expect` fijan el código y el ORDEN de §4.1 paso 0; los de `differsFrom` son controles (los bytes DEBEN ser distintos).
    /// </summary>
    [Theory]
    [MemberData(nameof(LosVectoresDeRpc))]
    public void ElVectorDaLoQueDiceLaSpec(string id) => VectoresEnProceso.Comprueba("rpcVectors", id);

    /// <summary>
    /// Las decisiones de «Ajustes» (dlqerror en 1024 bytes UTF-8, `maxLength` en puntos de código, versión mayor de 1 a 4 dígitos, `id` y `source`
    /// vacíos, `time` canónico, `data` canónico con su texto crudo…), de estado y de rpc: son las que Node y Rust ya cumplen.
    /// </summary>
    [Theory]
    [MemberData(nameof(LosAjustes))]
    public void LoDecididoEnLosAjustes(string id) => VectoresEnProceso.Comprueba("ajustesVectors", id);

    [Fact]
    public void HayVectoresDeLasCincoOperacionesYSeHanCargadoTodos()
    {
        var ops = VectoresEnProceso.Raiz["rpcVectors"]!.AsArray().Select(v => v!["op"]!.GetValue<string>()).ToHashSet();
        Assert.Equal(new[] { "rpc-error", "rpc-operation", "rpc-reply", "rpc-request", "rpc-timeout" }, ops.OrderBy(o => o).ToArray());
        Assert.Equal(100, VectoresEnProceso.Raiz["rpcVectors"]!.AsArray().Count);
        Assert.Equal(93, VectoresEnProceso.Raiz["ajustesVectors"]!.AsArray().Count);
    }

    // ─── la operación ────────────────────────────────────────────────────────

    [Theory]
    [InlineData("clientes.cliente.v1.obtener", "rpc.clientes.cliente.v1.obtener")]
    [InlineData("a-b.c-d.v9999.e-f", "rpc.a-b.c-d.v9999.e-f")]
    public void UnaOperacionValidaTieneSuSubjectDeCincoTokens(string operacion, string subject) =>
        Assert.Equal(subject, RpcProtocol.Subject(operacion));

    [Theory]
    [InlineData("rpc.clientes.cliente.v1.obtener")] // el prefijo lo pone el SDK
    [InlineData("rpc")]
    [InlineData("state.cliente.v1.obtener")]
    [InlineData("dlq.clientes.cliente.v1.obtener")]
    [InlineData("system.cliente.v1.reiniciar")]
    public void UnDominioReservadoGanaALaFormaYSeRechazaAntesDeLaRed(string operacion)
    {
        var e = Assert.Throws<ReservedDomainException>(() => RpcProtocol.ParseOperation(operacion));
        Assert.Equal("RESERVED_DOMAIN", e.FluxCode);
    }

    [Theory]
    [InlineData("Clientes.cliente.v1.obtener")]
    [InlineData("clientes.cliente.v1.obtener\n")] // `$` de .NET casa antes de un salto final: la coincidencia es COMPLETA
    [InlineData("clientes.cliente.v1")]
    [InlineData("clientes.cliente.v01.obtener")]
    [InlineData("clientes.cliente.v10000.obtener")]
    [InlineData("clientes.cliente.v1.obtener_cliente")]
    [InlineData("clientes.cliente.v1.*")]
    [InlineData("clientes.cliente.v1.>")]
    [InlineData("clientes.cliente.v1.obtener-")]
    [InlineData("clientes.cliente.v١.obtener")] // un dígito de otro alfabeto
    [InlineData("clientes.cliente.v1.obtener ")]
    [InlineData("")]
    public void UnaOperacionMalFormadaEsInvalidRpcCall(string operacion)
    {
        var e = Assert.Throws<InvalidRpcCallException>(() => RpcProtocol.ParseOperation(operacion));
        Assert.Equal("INVALID_RPC_CALL", e.FluxCode);
        Assert.Equal(ErrorClass.Permanent, e.FluxClass);
    }

    [Fact]
    public void UnaOperacionNulaEsInvalidRpcCall() => Assert.Throws<InvalidRpcCallException>(() => RpcProtocol.ParseOperation(null));

    // ─── el timeout ──────────────────────────────────────────────────────────

    [Theory]
    [InlineData(null, 5000)]
    [InlineData(1, 1)]
    [InlineData(25000, 25000)]
    public void ElTimeoutEfectivo(int? pedido, int efectivo) => Assert.Equal(efectivo, RpcProtocol.ResolveTimeout(pedido));

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(25001)]
    public void UnTimeoutFueraDeRangoSeRechazaYNoSeRecorta(int pedido) =>
        Assert.Equal("INVALID_RPC_CALL", Assert.Throws<InvalidRpcCallException>(() => RpcProtocol.ResolveTimeout(pedido)).FluxCode);

    // ─── lo que comprueba quien llama de lo que recibe (§4.3) ────────────────

    private const string Op = "clientes.cliente.v1.calcular-descuento";

    private static FluxEvent Peticion() =>
        RpcProtocol.BuildRequest(new RpcProtocol.RequestInput
        {
            Operation = Op,
            TenantId = "acme",
            AggregateId = "cli-1",
            Id = "01924f91-5d0b-7c1a-8e22-9a4b3c2d1e10",
            Source = "/produccion/facturacion-api",
            Time = "2026-08-20T10:41:07.318Z",
            CorrelationId = "01924f91-5d0b-7c1a-8e22-9a4b3c2d1e10",
            ProducerVersion = "3.4.1",
            Classification = DataClassification.Internal,
            Data = JsonDocument.Parse("{\"clienteId\":\"cli-1\"}").RootElement.Clone(),
        });

    private static RpcProtocol.RequestRef Ref(FluxEvent p) => new(Op, p.Id, p.CorrelationId!, p.TenantId!, p.AggregateId, p.PartitionKey);

    private static byte[] Respuesta(FluxEvent peticion, Func<RpcProtocol.ReplyInput, RpcProtocol.ReplyInput>? cambia = null)
    {
        var entrada = new RpcProtocol.ReplyInput
        {
            Request = Ref(peticion),
            Id = "01924f91-5d0f-7e03-9b6a-1c2d3e4f5a67",
            Source = "/produccion/crm-api",
            Time = "2026-08-20T10:41:07.329Z",
            ProducerVersion = "2.1.0",
            Classification = DataClassification.Internal,
            Data = JsonDocument.Parse("{\"descuentoCents\":500}").RootElement.Clone(),
        };
        return RpcProtocol.Encode(RpcProtocol.BuildReply(cambia?.Invoke(entrada) ?? entrada));
    }

    private static byte[] Error(FluxEvent peticion, string json = "{\"class\":\"permanent\",\"code\":\"PEDIDO_YA_CANCELADO\",\"message\":\"no\"}", RpcProtocol.RequestRef? referencia = null) =>
        RpcProtocol.Encode(RpcProtocol.BuildError(new RpcProtocol.ErrorInput
        {
            Request = referencia ?? Ref(peticion),
            Id = "01924f91-5d11-7a62-8f0d-4e5f6a7b8c91",
            Source = "/produccion/crm-api",
            Time = "2026-08-20T10:41:07.331Z",
            ProducerVersion = "2.1.0",
            Error = JsonDocument.Parse(json).RootElement.Clone(),
        }));

    private static RpcInvalidReplyException Rechaza(byte[] bytes) =>
        Assert.Throws<RpcInvalidReplyException>(() => RpcClient.CheckReply(Op, Peticion(), bytes));

    [Fact]
    public void UnaRespuestaLegitimaSePasa()
    {
        var p = Peticion();
        var (ev, esError) = RpcClient.CheckReply(Op, p, Respuesta(p));
        Assert.False(esError);
        Assert.Equal(p.Id, ev.CausationId);
        var (err, eraError) = RpcClient.CheckReply(Op, p, Error(p));
        Assert.True(eraError);
        Assert.Equal(RpcProtocol.ErrorType, err.Type);
    }

    [Fact]
    public void Comprobacion1_LoQueNoEsUnCloudEventValidoEsRpcInvalidReply()
    {
        Assert.Equal("RPC_INVALID_REPLY", Rechaza(Encoding.UTF8.GetBytes("esto no es JSON")).FluxCode);
        Assert.Equal("RPC_INVALID_REPLY", Rechaza(Encoding.UTF8.GetBytes("{\"specversion\":\"1.0\"}")).FluxCode);
        Assert.Equal(ErrorClass.Permanent, Rechaza(Array.Empty<byte>()).FluxClass);
    }

    [Fact]
    public void ElAcuseDeUnStreamSeReconocePorSuFormaYApuntaAFluxDoctor()
    {
        var e = Rechaza(Encoding.UTF8.GetBytes("{\"stream\":\"TRAMPA\",\"seq\":1}"));
        Assert.True(e.Message.Contains("flux doctor", StringComparison.Ordinal), e.Message);
        Assert.True(e.Message.Contains("captura `rpc.>`", StringComparison.Ordinal), e.Message);
        // Otra cosa que tampoco es una respuesta NO sugiere un stream.
        Assert.DoesNotContain("flux doctor", Rechaza(Encoding.UTF8.GetBytes("{\"otra\":1}")).Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Comprobacion2_ElTypeEsElDeLaRespuestaDeEsaOperacionOElDelError()
    {
        var p = Peticion();
        var ajena = Respuesta(p, i => i with { Request = Ref(p) with { Operation = "clientes.cliente.v1.obtener" } });
        Assert.Equal("RPC_INVALID_REPLY", Rechaza(ajena).FluxCode);
        // Una PETICIÓN (type …request.v1) tampoco es una respuesta.
        Assert.Equal("RPC_INVALID_REPLY", Rechaza(RpcProtocol.Encode(p)).FluxCode);
    }

    [Fact]
    public void Comprobacion3_ElCausationidEsElIdDeLaPeticion()
    {
        var p = Peticion();
        var otra = RpcProtocol.BuildReply(new RpcProtocol.ReplyInput
        {
            Request = Ref(p) with { Id = "01924f91-5d0b-7c1a-8e22-9a4b3c2d1e99" },
            Id = "01924f91-5d0f-7e03-9b6a-1c2d3e4f5a67",
            Source = "/produccion/crm-api",
            Time = "2026-08-20T10:41:07.329Z",
            ProducerVersion = "2.1.0",
            Classification = DataClassification.Internal,
            Data = JsonDocument.Parse("{}").RootElement.Clone(),
        });
        Assert.Equal("RPC_INVALID_REPLY", Assert.Throws<RpcInvalidReplyException>(() => RpcClient.CheckReply(Op, p, RpcProtocol.Encode(otra))).FluxCode);
        // Sin causationid: tampoco.
        Assert.Throws<RpcInvalidReplyException>(() => RpcClient.CheckReply(Op, p, RpcProtocol.Encode(otra with { CausationId = null })));
    }

    [Fact]
    public void Comprobacion4_ElCorrelationidYElTenantidSonLosDeLaPeticion()
    {
        var p = Peticion();
        Assert.Throws<RpcInvalidReplyException>(() => RpcClient.CheckReply(Op, p, Respuesta(p, i => i with { Request = Ref(p) with { CorrelationId = "otro" } })));
        Assert.Throws<RpcInvalidReplyException>(() => RpcClient.CheckReply(Op, p, Respuesta(p, i => i with { Request = Ref(p) with { TenantId = "globex" } })));
    }

    [Fact]
    public void Comprobacion4_LaExcepcionDelErrorDeUnaPeticionIlegibleEsEstrecha()
    {
        var p = Peticion();
        // Lo que contesta quien no pudo leer la petición (§5.2): tenantid `system`, correlationid = su propio id, causationid = el id de la petición.
        var propio = "01924f91-5d11-7a62-8f0d-4e5f6a7b8c91";
        var legitimo = Error(p, referencia: new RpcProtocol.RequestRef(Op, p.Id, propio, "system"));
        var (ev, esError) = RpcClient.CheckReply(Op, p, legitimo);
        Assert.True(esError);
        Assert.Equal("system", ev.TenantId);

        // Un `tenantid: system` cualquiera NO basta (el correlationid no es el id del error)…
        Assert.Throws<RpcInvalidReplyException>(
            () => RpcClient.CheckReply(Op, p, Error(p, referencia: new RpcProtocol.RequestRef(Op, p.Id, "otro-correlationid", "system"))));
        // …ni un correlationid igual al id con otro tenant…
        Assert.Throws<RpcInvalidReplyException>(
            () => RpcClient.CheckReply(Op, p, Error(p, referencia: new RpcProtocol.RequestRef(Op, p.Id, propio, "globex"))));
        // …ni una RESPUESTA (no un error) con la misma forma.
        var respuestaDeSistema = Respuesta(p, i => i with { Request = new RpcProtocol.RequestRef(Op, p.Id, "01924f91-5d0f-7e03-9b6a-1c2d3e4f5a67", "system") });
        Assert.Throws<RpcInvalidReplyException>(() => RpcClient.CheckReply(Op, p, respuestaDeSistema));
    }

    [Theory]
    [InlineData("{\"class\":\"poison\",\"code\":\"X\",\"message\":\"m\"}")]
    [InlineData("{\"class\":\"permanent\",\"code\":\"minusculas\",\"message\":\"m\"}")]
    [InlineData("{\"class\":\"permanent\",\"code\":\"X\",\"message\":\"\"}")]
    [InlineData("{\"class\":\"permanent\",\"code\":\"X\",\"message\":\"m\",\"extra\":1}")]
    [InlineData("{\"class\":\"permanent\",\"code\":\"X\",\"message\":\"m\",\"retryAfterMs\":5}")]
    [InlineData("{\"class\":\"retryable\",\"code\":\"X\",\"message\":\"m\",\"retryAfterMs\":-1}")]
    [InlineData("{\"class\":\"retryable\",\"code\":\"X\",\"message\":\"m\",\"retryAfterMs\":null}")]
    public void Comprobacion5_ElDataDelErrorCumpleSuEsquema(string error)
    {
        // El constructor del SDK ya rechaza estos errores (INVALID_RPC_CALL): llegan, como llegaría de otro productor, escritos a mano.
        var p = Peticion();
        var bytes = Encoding.UTF8.GetBytes(
            Encoding.UTF8.GetString(Error(p, "{\"class\":\"permanent\",\"code\":\"X\",\"message\":\"m\"}"))
                .Replace("{\"class\":\"permanent\",\"code\":\"X\",\"message\":\"m\"}", error, StringComparison.Ordinal));
        Assert.Equal("RPC_INVALID_REPLY", Assert.Throws<RpcInvalidReplyException>(() => RpcClient.CheckReply(Op, p, bytes)).FluxCode);
        Assert.Equal("INVALID_RPC_CALL", Assert.Throws<InvalidRpcCallException>(() => Error(p, error)).FluxCode);
    }

    // ─── los constructores ───────────────────────────────────────────────────

    [Fact]
    public void LaRespuestaHeredaYSuIdEsNuevo()
    {
        var p = Peticion();
        var ev = RpcClient.CheckReply(Op, p, Respuesta(p)).Evento;
        Assert.NotEqual(p.Id, ev.Id);
        Assert.Equal(p.CorrelationId, ev.CorrelationId);
        Assert.Equal(p.TenantId, ev.TenantId);
        Assert.Equal(p.AggregateId, ev.AggregateId);
        Assert.Equal(p.PartitionKey, ev.PartitionKey);
        Assert.Equal(p.Id, ev.CausationId);
        Assert.Null(ev.TraceState); // la respuesta no lleva tracestate
    }

    [Fact]
    public void SinAggregateIdNoHaySubjectNiPartitionkeyNiNull()
    {
        var p = RpcProtocol.BuildRequest(new RpcProtocol.RequestInput
        {
            Operation = Op,
            TenantId = "acme",
            Id = "01924f91-5d0b-7c1a-8e22-9a4b3c2d1e10",
            Source = "/produccion/facturacion-api",
            Time = "2026-08-20T10:41:07.318Z",
            CorrelationId = "01924f91-5d0b-7c1a-8e22-9a4b3c2d1e10",
            ProducerVersion = "3.4.1",
            Classification = DataClassification.Internal,
            Data = JsonDocument.Parse("{}").RootElement.Clone(),
        });
        var json = Encoding.UTF8.GetString(RpcProtocol.Encode(p));
        Assert.DoesNotContain("\"subject\"", json, StringComparison.Ordinal);
        Assert.DoesNotContain("\"partitionkey\"", json, StringComparison.Ordinal);
        Assert.DoesNotContain("null", json, StringComparison.Ordinal);
        Assert.EndsWith("\"data\":{}}", json, StringComparison.Ordinal);
    }

    [Fact]
    public void ElOrdenDelPasoCeroElPrimeroQueFallaGana()
    {
        JsonElement Obj(string j) => JsonDocument.Parse(j).RootElement.Clone();
        RpcProtocol.RequestInput Entrada(string op, string datos, DataClassification c) => new()
        {
            Operation = op,
            TenantId = "acme",
            Id = "01924f91-5d0b-7c1a-8e22-9a4b3c2d1e10",
            Source = "/s",
            Time = "2026-08-20T10:41:07.318Z",
            CorrelationId = "c",
            ProducerVersion = "1",
            Classification = c,
            Data = Obj(datos),
        };

        // Dominio reservado + data que no es objeto + clasificación inválida → RESERVED_DOMAIN
        Assert.Throws<ReservedDomainException>(() => RpcProtocol.BuildRequest(Entrada("state.x.v1.y", "[1]", (DataClassification)(-1))));
        // Operación mal formada + data array + clasificación inválida → INVALID_RPC_CALL (la operación)
        Assert.Throws<InvalidRpcCallException>(() => RpcProtocol.BuildRequest(Entrada("Mal", "[1]", (DataClassification)(-1))));
        // Operación buena + data array + clasificación inválida → INVALID_RPC_CALL (data), no la clasificación
        Assert.Throws<InvalidRpcCallException>(() => RpcProtocol.BuildRequest(Entrada(Op, "[1]", (DataClassification)(-1))));
        // Operación buena + data objeto + clasificación inválida → INVALID_DATACLASSIFICATION
        Assert.Throws<InvalidDataClassificationException>(() => RpcProtocol.BuildRequest(Entrada(Op, "{}", (DataClassification)(-1))));
        // Las cuatro clasificaciones valen (a diferencia del estado).
        foreach (var c in new[] { DataClassification.Public, DataClassification.Internal, DataClassification.Confidential, DataClassification.Restricted })
        {
            Assert.NotNull(RpcProtocol.BuildRequest(Entrada(Op, "{}", c)));
        }
    }

    [Fact]
    public void ElMensajeDeUnErrorCuentaPuntosDeCodigoYNoUnidadesUtf16()
    {
        var p = Peticion();
        var milEmojis = string.Concat(Enumerable.Repeat("😀", 1000));
        Assert.NotNull(Error(p, JsonSerializer.Serialize(new { @class = "permanent", code = "X", message = milEmojis })));
        Assert.Throws<InvalidRpcCallException>(() => Error(p, JsonSerializer.Serialize(new { @class = "permanent", code = "X", message = milEmojis + "😀" })));
    }

    [Fact]
    public void ElLimiteEfectivoEsElMinimoEntreUnMebibyteYElMaxPayloadDelBroker()
    {
        Assert.Equal(1_048_576, RpcProtocol.EffectiveLimit(0));
        Assert.Equal(1_048_576, RpcProtocol.EffectiveLimit(8_388_608));
        Assert.Equal(1000, RpcProtocol.EffectiveLimit(1000));
        var e = Assert.Throws<RpcMessageTooLargeException>(() => RpcProtocol.CheckSize(new byte[1001], 1000, "petición", Op));
        Assert.Equal("RPC_MESSAGE_TOO_LARGE", e.FluxCode);
        Assert.Contains("1001", e.Message, StringComparison.Ordinal);
        Assert.Contains("1000", e.Message, StringComparison.Ordinal);
        RpcProtocol.CheckSize(new byte[1000], 1000, "petición", Op); // exactamente el límite pasa
    }

    [Fact]
    public void LosSeisCodigosDeLaCapacidadConSuClase()
    {
        var esperados = new (string Codigo, ErrorClass Clase, ClassifiedException E)[]
        {
            ("RPC_UNAVAILABLE", ErrorClass.Retryable, new RpcUnavailableException(Op)),
            ("RPC_TIMEOUT", ErrorClass.Retryable, new RpcTimeoutException(Op, 2000)),
            ("STALE_REQUEST", ErrorClass.Permanent, new StaleRequestException("2026-01-01T00:00:00.000Z", 300, "2026-08-20T10:41:07.318Z")),
            ("RPC_INVALID_REPLY", ErrorClass.Permanent, new RpcInvalidReplyException(Op, "x")),
            ("RPC_MESSAGE_TOO_LARGE", ErrorClass.Permanent, new RpcMessageTooLargeException(2, 1, "petición", Op)),
            ("INVALID_RPC_CALL", ErrorClass.Permanent, new InvalidRpcCallException("x")),
        };
        foreach (var (codigo, clase, e) in esperados)
        {
            Assert.Equal(codigo, e.FluxCode);
            Assert.Equal(clase, e.FluxClass);
        }
    }
}
