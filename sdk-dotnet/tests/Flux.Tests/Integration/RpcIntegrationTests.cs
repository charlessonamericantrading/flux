// Petición/respuesta ejecutada contra un nats-server REAL, con los permisos exactos que genera `scripts/gen-acl.mjs` (las claves `calls` y
// `serves` del manifiesto) — plan v1.1, Fase 3 (y 6, para .NET). 11-request-reply.md es el contrato.
//
// El ciclo de aceptación (§12.9): una operación atendida por DOS instancias reparte las peticiones; al parar ambas, quien llama recibe
// `RPC_UNAVAILABLE` en menos de 100 ms; y quitar un permiso SE NOTA —el de quien llama, el de suscripción del dueño y el `allow_responses`—.
// Lo demás es lo que solo se ve contra un broker: la parada ordenada de UNA operación sin cerrar la conexión, la respuesta que no cabe, lo que
// llega por un responder en bruto, la ventana de `STALE_REQUEST` y el reparto de lo concurrente.
//
// Los seis códigos de la capacidad —RPC_UNAVAILABLE, RPC_TIMEOUT, STALE_REQUEST, RPC_INVALID_REPLY, RPC_MESSAGE_TOO_LARGE e
// INVALID_RPC_CALL— se comprueban por su literal en `LosSeisCodigosEnSuSituacion`, que es lo que `scripts/check-sdk-codes.mjs` exige.

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using NATS.Client.Core;
using Xunit;

namespace Flux.Tests.Integration;

[Collection("broker")]
public class RpcIntegrationTests
{
    private const string Op = "clientes.cliente.v1.calcular-descuento";
    private const string Obtener = "clientes.cliente.v1.obtener";
    private const string Subject = "rpc." + Op;

    private static readonly object Peticion = new { clienteId = "cli-1", totalCents = 9990, moneda = "EUR" };

    private static Task<object?> Descuento() => Task.FromResult<object?>(new { descuentoCents = 500, moneda = "EUR" });

    private static Task<FluxBus> ConectaAsync(
        Entorno env,
        string servicio,
        CapturingLogger? log = null,
        IMetricsSink? metrics = null,
        Action<PoisonInfo>? onPoison = null,
        IEventSigner? signer = null,
        IEventVerifier? verifier = null,
        string tenant = "acme") =>
        FluxBus.ConnectAsync(env.Opciones(servicio, log, tenant) with { Metrics = metrics, OnPoison = onPoison, Signer = signer, Verifier = verifier });

    private static async Task<(T Error, long Ms)> FallaAsync<T>(Func<Task> operacion)
        where T : Exception
    {
        var t0 = Stopwatch.StartNew();
        var e = await Assert.ThrowsAnyAsync<Exception>(() => operacion().WaitAsync(TimeSpan.FromSeconds(30)));
        Assert.True(e is not TimeoutException, "la operación no terminó en 30 s");
        return (Assert.IsType<T>(e), t0.ElapsedMilliseconds);
    }

    private static async Task<bool> EsperarAsync(Func<bool> condicion, TimeSpan hasta)
    {
        var limite = DateTime.UtcNow + hasta;
        while (DateTime.UtcNow < limite)
        {
            if (condicion())
            {
                return true;
            }

            await Task.Delay(20);
        }

        return condicion();
    }

    /// <summary>Una petición construida a mano con las credenciales de operación: lo que hace `flux call` o un servicio roto.</summary>
    private static byte[] PeticionEnBruto(string operacion, string id, string data = "{\"clienteId\":\"cli-1\",\"totalCents\":9990,\"moneda\":\"EUR\"}") =>
        RpcProtocol.Encode(RpcProtocol.BuildRequest(new RpcProtocol.RequestInput
        {
            Operation = operacion,
            TenantId = "acme",
            AggregateId = "cli-1",
            Id = id,
            Source = "/test/ops",
            Time = Envelope.FormatTime(DateTimeOffset.UtcNow),
            CorrelationId = id,
            ProducerVersion = "1.0.0",
            Classification = DataClassification.Internal,
            Data = JsonDocument.Parse(data).RootElement.Clone(),
        }));

    private static Func<string, Perms, Perms> Variante(string servicio, Func<Perms, Perms> cambia) =>
        (nombre, p) => nombre == servicio ? cambia(p) : p;

    // ═════════════════════════════════════════════════════════════════════════
    //  El ciclo de aceptación
    // ═════════════════════════════════════════════════════════════════════════

    [BrokerFact(node: true)]
    public async Task Ciclo_dos_instancias_reparten_y_al_parar_ambas_RPC_UNAVAILABLE_llega_en_menos_de_100_ms()
    {
        await using var env = await Entorno.CrearAsync();
        var logA = new CapturingLogger();
        var logB = new CapturingLogger();
        await using var a = await ConectaAsync(env, "crm-api", logA);
        await using var b = await ConectaAsync(env, "crm-api", logB);
        var vistas = new ConcurrentDictionary<string, int>();
        int deA = 0, deB = 0;
        var ra = await a.Rpc.RespondAsync(Op, (_, c, _) =>
        {
            Interlocked.Increment(ref deA);
            vistas.AddOrUpdate(c.Id, 1, (_, n) => n + 1);
            return Descuento();
        });
        var rb = await b.Rpc.RespondAsync(Op, (_, c, _) =>
        {
            Interlocked.Increment(ref deB);
            vistas.AddOrUpdate(c.Id, 1, (_, n) => n + 1);
            return Descuento();
        });
        Assert.Equal(Subject, ra.Subject); // el subject EXACTO, nunca `rpc.clientes.>`

        await using var cli = await ConectaAsync(env, "facturacion-api");
        for (var i = 0; i < 200; i++)
        {
            var r = await cli.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { AggregateId = "cli-1" });
            Assert.Equal(500, r.GetProperty("descuentoCents").GetInt32());
            Assert.Equal("EUR", r.GetProperty("moneda").GetString());
        }

        // Se reparten (al azar, no por turnos) y cada petición la atiende UNA.
        Console.WriteLine($"[medida] reparto de 200 peticiones entre dos instancias: {deA} y {deB}");
        Assert.Equal(200, deA + deB);
        Assert.Equal(200, vistas.Count);
        Assert.All(vistas.Values, n => Assert.Equal(1, n));
        Assert.InRange(deA, 40, 160);
        Assert.InRange(deB, 40, 160);

        // Al parar ambas: `no responders` al instante. La conexión de quien responde NO se cierra.
        await ra.StopAsync();
        await rb.StopAsync();
        Assert.True(a.Connected);
        var (e, ms) = await FallaAsync<RpcUnavailableException>(() => cli.Rpc.RequestAsync(Op, Peticion));
        Console.WriteLine($"[medida] RPC_UNAVAILABLE tras parar las dos instancias: {ms} ms");
        Assert.Equal("RPC_UNAVAILABLE", e.FluxCode);
        Assert.True(ms < 100, $"tardó {ms} ms");
        for (var i = 0; i < 20; i++)
        {
            var (_, m) = await FallaAsync<RpcUnavailableException>(() => cli.Rpc.RequestAsync(Op, Peticion));
            Assert.True(m < 100, $"la petición {i} tardó {m} ms");
        }

        // Con permisos exactos, el broker no anotó ninguna violación (ni el dueño ni quien llama) y nadie registró un error.
        Assert.Empty(env.Violaciones());
        Assert.Empty(logA.Errors);
        Assert.Empty(logB.Errors);
    }

    [BrokerFact(node: true)]
    public async Task Una_operacion_que_el_servicio_no_atiende_da_RPC_UNAVAILABLE_al_instante_porque_la_suscripcion_es_exacta()
    {
        // A-64: con una suscripción `rpc.clientes.>` el servicio tendría interés sobre TODAS las operaciones y esta petición agotaría su timeout.
        await using var env = await Entorno.CrearAsync();
        await using var duenio = await ConectaAsync(env, "crm-api");
        var responder = await duenio.Rpc.RespondAsync(Op, (_, _, _) => Descuento());
        Assert.Equal(Subject, responder.Subject);

        await using var cli = await ConectaAsync(env, "facturacion-api");
        Assert.Equal(500, (await cli.Rpc.RequestAsync(Op, Peticion)).GetProperty("descuentoCents").GetInt32());
        var (e, ms) = await FallaAsync<RpcUnavailableException>(() => cli.Rpc.RequestAsync(Obtener, new { clienteId = "cli-1" }, new RpcRequestOptions { TimeoutMs = 5000 }));
        Console.WriteLine($"[medida] petición a una operación que el dueño no atiende (atiende otra del mismo dominio): RPC_UNAVAILABLE en {ms} ms");
        Assert.Equal("RPC_UNAVAILABLE", e.FluxCode);
        Assert.True(ms < 100, $"tardó {ms} ms: parece que el servicio tiene interés sobre operaciones que no atiende");
    }

    [BrokerFact(node: true)]
    public async Task La_respuesta_hereda_el_contexto_y_el_handler_continua_la_cadena()
    {
        await using var env = await Entorno.CrearAsync();
        await using var duenio = await ConectaAsync(env, "crm-api");
        RpcContext? visto = null;
        EventContext? contextoDelHandler = null;
        await duenio.Rpc.RespondAsync(Op, (_, c, _) =>
        {
            visto = c;
            contextoDelHandler = FluxContext.CurrentContext;
            return Descuento();
        });

        // Una llamada dentro de un handler de eventos continúa la cadena: correlationid y tenantid se heredan; causationid es lo que está en curso.
        await using var cli = await ConectaAsync(env, "facturacion-api");
        using (FluxContext.Push(new EventContext { CorrelationId = "corr-7", CausationId = "evt-9", TenantId = "globex", TraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" }))
        {
            await cli.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { AggregateId = "cli-1", Classification = DataClassification.Confidential });
        }

        Assert.NotNull(visto);
        Assert.Equal("corr-7", visto!.CorrelationId);
        Assert.Equal("evt-9", visto.Event.CausationId);
        Assert.Equal("globex", visto.TenantId); // el de la petición: quien responde NO filtra por el tenant de ConnectAsync (§5.6)
        Assert.Equal("cli-1", visto.AggregateId);
        Assert.Equal("cli-1", visto.Event.PartitionKey);
        Assert.Equal(DataClassification.Confidential, visto.Event.DataClassification);
        Assert.Equal("/test/facturacion-api", visto.Event.Source);
        Assert.Equal("com.flux.rpc.clientes.cliente.calcular-descuento.request.v1", visto.Event.Type);
        Assert.Equal("https://schemas.internal/rpc/clientes/cliente/calcular-descuento/request/1.0.0.json", visto.Event.DataSchema);
        Assert.NotNull(contextoDelHandler);
        Assert.Equal("corr-7", contextoDelHandler!.CorrelationId);
        Assert.Equal(visto.Id, contextoDelHandler.CausationId); // lo que el handler publique o llame desde aquí hereda la cadena

        // Sin contexto: el correlationid es el id propio y no hay causationid; el tenant es el de ConnectAsync.
        await cli.Rpc.RequestAsync(Op, Peticion);
        Assert.Equal(visto.Id, visto.CorrelationId);
        Assert.Null(visto.Event.CausationId);
        Assert.Equal("acme", visto.TenantId);
        Assert.Null(visto.AggregateId);
        Assert.Null(visto.Event.PartitionKey);
    }

    [BrokerFact(node: true)]
    public async Task Lo_que_contesta_el_responder_es_el_sobre_de_la_spec_y_quien_llama_lo_acepta()
    {
        await using var env = await Entorno.CrearAsync();
        await using var duenio = await ConectaAsync(env, "crm-api");
        await duenio.Rpc.RespondAsync(Op, (_, _, _) => Descuento());
        var (nc, _) = await env.AbrirOpsAsync();
        await using (nc)
        {
            var id = Protocol.NewEventId().ToString();
            var bruto = await nc.RequestAsync<byte[], byte[]>(Subject, PeticionEnBruto(Op, id), replyOpts: new NatsSubOpts { Timeout = TimeSpan.FromSeconds(5) });
            var peticion = Envelope.ParseEvent(PeticionEnBruto(Op, id));
            var (ev, esError) = RpcClient.CheckReply(Op, peticion, bruto.Data!);
            Assert.False(esError);
            Assert.Equal("com.flux.rpc.clientes.cliente.calcular-descuento.reply.v1", ev.Type);
            Assert.Equal("/test/crm-api", ev.Source);
            Assert.Equal(id, ev.CausationId);
            Assert.NotEqual(id, ev.Id);
            Assert.Equal("cli-1", ev.AggregateId);
            Assert.Equal("cli-1", ev.PartitionKey);
            Assert.Equal("acme", ev.TenantId);
            Assert.Equal(DataClassification.Internal, ev.DataClassification);
            Assert.Null(ev.TraceState);
            var json = Encoding.UTF8.GetString(bruto.Data!);
            Assert.EndsWith("\"data\":{\"descuentoCents\":500,\"moneda\":\"EUR\"}}", json, StringComparison.Ordinal); // `data` el último
        }
    }

    // ═════════════════════════════════════════════════════════════════════════
    //  Quitar un permiso se nota
    // ═════════════════════════════════════════════════════════════════════════

    [BrokerFact(node: true)]
    public async Task Sin_permiso_de_llamada_falla_rapido_con_PERMISSION_DENIED_nombrando_el_subject()
    {
        await using var env = await Entorno.CrearAsync();
        await using var duenio = await ConectaAsync(env, "crm-api");
        var ejecuciones = 0;
        await duenio.Rpc.RespondAsync(Obtener, (_, _, _) =>
        {
            Interlocked.Increment(ref ejecuciones);
            return Task.FromResult<object?>(new { clienteId = "cli-1" });
        });

        // `pedidos-api` solo tiene concedida `calcular-descuento`: llamar a `obtener` se deniega EN EL BROKER.
        var log = new CapturingLogger();
        await using var pedidos = await ConectaAsync(env, "pedidos-api", log);
        var (e, ms) = await FallaAsync<PermissionDeniedException>(() => pedidos.Rpc.RequestAsync(Obtener, new { clienteId = "cli-1" }, new RpcRequestOptions { TimeoutMs = 5000 }));
        Console.WriteLine($"[medida] petición sin permiso de llamada: PERMISSION_DENIED en {ms} ms (con un timeout de 5000)");
        Assert.Equal("PERMISSION_DENIED", e.FluxCode);
        Assert.Equal(ErrorClass.Permanent, e.FluxClass);
        Assert.Equal("rpc." + Obtener, e.DeniedSubject);
        Assert.Equal(DeniedOperation.Publish, e.Operation);
        Assert.Contains("calls", e.Message, StringComparison.Ordinal); // dice dónde se arregla
        Assert.True(ms < 1500, $"tardó {ms} ms: parece que esperó el timeout en vez de fallar");
        Assert.Equal(0, ejecuciones); // la petición NO llegó al dueño
        Assert.True(env.Violaciones().Any(l => l.Contains("rpc." + Obtener, StringComparison.Ordinal)), "el broker no anotó la violación: " + string.Join("\n", env.Broker.Log().Split('\n').Where(l => l.Contains("iolation", StringComparison.Ordinal))));
    }

    [BrokerFact(node: true)]
    public async Task Un_duenio_sin_permiso_de_suscripcion_falla_al_arrancar_y_quien_llama_ve_RPC_UNAVAILABLE()
    {
        await using var env = await Entorno.CrearAsync(Variante("crm-api", p => p.SinSuscribir(s => s.StartsWith("rpc.", StringComparison.Ordinal))));
        await using var duenio = await ConectaAsync(env, "crm-api");

        // Un dueño sin permiso PARECE un servicio caído (A-73): `RespondAsync` NO arranca mudo.
        var (e, ms) = await FallaAsync<PermissionDeniedException>(() => duenio.Rpc.RespondAsync(Op, (_, _, _) => Descuento()));
        Console.WriteLine($"[medida] RespondAsync sin permiso de suscripción: PERMISSION_DENIED en {ms} ms");
        Assert.Equal("PERMISSION_DENIED", e.FluxCode);
        Assert.Equal(DeniedOperation.Subscribe, e.Operation);
        Assert.Equal(Subject, e.DeniedSubject);
        Assert.Contains("rpc.<dominio>.>", e.Message, StringComparison.Ordinal);
        Assert.True(ms < 1500, $"tardó {ms} ms");

        await using var cli = await ConectaAsync(env, "facturacion-api");
        await Assert.ThrowsAsync<RpcUnavailableException>(() => cli.Rpc.RequestAsync(Op, Peticion));
    }

    [BrokerFact(node: true)]
    public async Task Sin_allow_responses_el_dueno_no_puede_contestar_y_el_broker_lo_dice_en_su_logger()
    {
        await using var env = await Entorno.CrearAsync(Variante("crm-api", p => p with { AllowResponses = null }));
        var log = new CapturingLogger();
        await using var duenio = await ConectaAsync(env, "crm-api", log);
        var ejecuciones = 0;
        await duenio.Rpc.RespondAsync(Op, (_, _, _) =>
        {
            Interlocked.Increment(ref ejecuciones);
            return Descuento();
        });

        await using var cli = await ConectaAsync(env, "facturacion-api");
        // El handler SE EJECUTA y la respuesta se deniega: desde fuera solo se ve un timeout (A-68)…
        await Assert.ThrowsAsync<RpcTimeoutException>(() => cli.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { TimeoutMs = 400 }));
        Assert.Equal(1, ejecuciones);
        // …y el dueño lo registra: un `-ERR` por cada respuesta denegada (06-security.md §3.7).
        Assert.True(
            await EsperarAsync(() => log.Errors.Any(l => l.Contains("denegó publicar en", StringComparison.Ordinal) && l.Contains("_INBOX", StringComparison.Ordinal)), TimeSpan.FromSeconds(5)),
            "el dueño no registró la respuesta denegada: " + string.Join(" | ", log.Lines));
    }

    // ═════════════════════════════════════════════════════════════════════════
    //  Los errores del handler
    // ═════════════════════════════════════════════════════════════════════════

    [BrokerFact(node: true)]
    public async Task Los_errores_del_handler_viajan_con_su_clase_y_su_codigo_y_lo_desconocido_no_filtra_su_texto()
    {
        await using var env = await Entorno.CrearAsync();
        var log = new CapturingLogger();
        await using var duenio = await ConectaAsync(env, "crm-api", log);
        var caso = "permanente";
        await duenio.Rpc.RespondAsync(Op, (_, _, _) => caso switch
        {
            "permanente" => throw new PermanentException("el pedido ya está cancelado", code: "PEDIDO_YA_CANCELADO"),
            "reintentable" => throw new RetryableException("el servicio de tarifas no responde", code: "HTTP_503", retryAfter: TimeSpan.FromMilliseconds(5000)),
            "sin-codigo" => throw new RetryableException("otra vez"),
            "poison" => throw new PoisonException("esto no es poison para quien llama", code: "MI_CODIGO"),
            "codigo-invalido" => throw new PermanentException("x", code: "minusculas"),
            "vacio" => throw new PermanentException("   ", code: "VACIO"),
            "largo" => throw new PermanentException(string.Concat(Enumerable.Repeat("😀", 1500)), code: "LARGO"),
            "reconocido" => throw new HttpStatusException(503, "GET /tarifas?cliente=ana@example.com"),
            "no-objeto" => Task.FromResult<object?>(new[] { 1, 2 }),
            "nulo" => Task.FromResult<object?>(null),
            _ => throw new InvalidOperationException("duplicate key value violates unique constraint — Key (email)=(ana@example.com)"),
        });

        await using var cli = await ConectaAsync(env, "facturacion-api");

        async Task<T> Llama<T>()
            where T : ClassifiedException =>
            (await Assert.ThrowsAsync<T>(() => cli.Rpc.RequestAsync(Op, Peticion)));

        var p = await Llama<RpcPermanentException>();
        Assert.Equal("PEDIDO_YA_CANCELADO", p.FluxCode);
        Assert.Equal("el pedido ya está cancelado", p.Message);
        Assert.Equal(ErrorClass.Permanent, p.FluxClass);

        caso = "reintentable";
        var r = await Llama<RpcRetryableException>();
        Assert.Equal("HTTP_503", r.FluxCode);
        Assert.Equal(TimeSpan.FromMilliseconds(5000), r.RetryAfter);
        Assert.Equal(ErrorClass.Retryable, r.FluxClass);

        caso = "sin-codigo";
        Assert.Equal("RETRYABLE", (await Llama<RpcRetryableException>()).FluxCode);

        caso = "poison"; // `poison` NO viaja: para quien llama es permanent, con el código propio o PERMANENT
        var po = await Llama<RpcPermanentException>();
        Assert.Equal("MI_CODIGO", po.FluxCode);

        caso = "codigo-invalido";
        Assert.Equal("PERMANENT", (await Llama<RpcPermanentException>()).FluxCode);

        caso = "vacio"; // un mensaje solo de espacios se sustituye
        Assert.Equal("el servicio rechazó la petición", (await Llama<RpcPermanentException>()).Message);

        caso = "largo"; // 1500 emojis se cortan a 999 caracteres + «…»
        var l = await Llama<RpcPermanentException>();
        Assert.Equal(1000, Text.CodePointLength(l.Message));
        Assert.EndsWith("…", l.Message, StringComparison.Ordinal);

        caso = "reconocido"; // un 503 de una dependencia: su clase y el código del clasificador, con un mensaje GENÉRICO
        var rec = await Llama<RpcRetryableException>();
        Assert.Equal("HTTP_503", rec.FluxCode);
        Assert.Equal("dependencia no disponible", rec.Message);
        Assert.DoesNotContain("ana@example.com", rec.Message, StringComparison.Ordinal);

        caso = "no-objeto";
        var no = await Llama<RpcPermanentException>();
        Assert.Equal("INVALID_SCHEMA", no.FluxCode);
        Assert.Contains("no es un objeto", no.Message, StringComparison.Ordinal);

        caso = "nulo";
        Assert.Equal("INVALID_SCHEMA", (await Llama<RpcPermanentException>()).FluxCode);

        caso = "desconocido"; // permanent, UNKNOWN, y NO el texto de la excepción (puede llevar la fila entera)
        var u = await Llama<RpcPermanentException>();
        Assert.Equal("UNKNOWN", u.FluxCode);
        Assert.Equal("error interno del servicio", u.Message);
        Assert.DoesNotContain("ana@example.com", u.Message, StringComparison.Ordinal);
        // El texto va al log del que responde, con el id de la petición.
        Assert.Contains(log.Errors, l2 => l2.Contains("ana@example.com", StringComparison.Ordinal) && l2.Contains("UNKNOWN", StringComparison.Ordinal));
    }

    [BrokerFact(node: true)]
    public async Task La_politica_de_lo_desconocido_retryable_da_un_error_retryable()
    {
        await using var env = await Entorno.CrearAsync();
        await using var duenio = await FluxBus.ConnectAsync(
            env.Opciones("crm-api") with { Classifier = new ClassifierOptions { UnknownErrorPolicy = UnknownPolicy.Retryable } });
        await duenio.Rpc.RespondAsync(Op, (_, _, _) => throw new InvalidOperationException("algo"));
        await using var cli = await ConectaAsync(env, "facturacion-api");
        var e = await Assert.ThrowsAsync<RpcRetryableException>(() => cli.Rpc.RequestAsync(Op, Peticion));
        Assert.Equal("UNKNOWN", e.FluxCode);
    }

    // ═════════════════════════════════════════════════════════════════════════
    //  El timeout, el tamaño y la parada ordenada
    // ═════════════════════════════════════════════════════════════════════════

    [BrokerFact(node: true)]
    public async Task Un_responder_mas_lento_que_el_timeout_da_RPC_TIMEOUT_pero_la_operacion_SE_EJECUTA()
    {
        await using var env = await Entorno.CrearAsync();
        await using var duenio = await ConectaAsync(env, "crm-api");
        var terminado = new TaskCompletionSource();
        await duenio.Rpc.RespondAsync(Op, async (_, _, _) =>
        {
            await Task.Delay(400);
            terminado.TrySetResult();
            return new { descuentoCents = 500, moneda = "EUR" };
        });

        await using var cli = await ConectaAsync(env, "facturacion-api");
        var (e, ms) = await FallaAsync<RpcTimeoutException>(() => cli.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { TimeoutMs = 100 }));
        Assert.Equal("RPC_TIMEOUT", e.FluxCode);
        Assert.Equal(ErrorClass.Retryable, e.FluxClass);
        Assert.InRange(ms, 90, 350);
        Assert.Contains("PUEDE haberse ejecutado", e.Message, StringComparison.Ordinal);
        await terminado.Task.WaitAsync(TimeSpan.FromSeconds(5)); // la operación se ejecutó: la respuesta llega tarde y se ignora

        // Y el cliente sigue sirviendo: la respuesta tardía no estropea la siguiente llamada.
        var ok = await cli.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { TimeoutMs = 3000 });
        Assert.Equal(500, ok.GetProperty("descuentoCents").GetInt32());
    }

    [BrokerFact(node: true)]
    public async Task Un_reintento_reutiliza_el_mismo_id_y_los_mismos_bytes()
    {
        await using var env = await Entorno.CrearAsync();
        await using var duenio = await ConectaAsync(env, "crm-api");
        var ids = new ConcurrentQueue<string>();
        var tiempos = new ConcurrentQueue<string>();
        await duenio.Rpc.RespondAsync(Op, async (_, c, _) =>
        {
            ids.Enqueue(c.Id);
            tiempos.Enqueue(c.Time);
            if (ids.Count == 1)
            {
                await Task.Delay(600); // la primera tarda más que el timeout
            }

            return new { descuentoCents = 500, moneda = "EUR" };
        });

        await using var cli = await ConectaAsync(env, "facturacion-api");
        var r = await cli.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { TimeoutMs = 200, Retries = 1 });
        Assert.Equal(500, r.GetProperty("descuentoCents").GetInt32());
        await EsperarAsync(() => ids.Count >= 2, TimeSpan.FromSeconds(5));
        Assert.Equal(2, ids.Count);
        Assert.Single(ids.Distinct()); // el MISMO id: quien responde puede reconocer la orden repetida
        Assert.Single(tiempos.Distinct()); // y el mismo `time`
    }

    [BrokerFact(node: true)]
    public async Task Una_peticion_o_una_respuesta_que_no_caben_dan_RPC_MESSAGE_TOO_LARGE()
    {
        await using var env = await Entorno.CrearAsync();
        await using var duenio = await ConectaAsync(env, "crm-api");
        var modo = "grande";
        var ejecuciones = 0;
        await duenio.Rpc.RespondAsync(Op, (_, _, _) =>
        {
            Interlocked.Increment(ref ejecuciones);
            return Task.FromResult<object?>(modo == "grande" ? new { blob = new string('y', 1_048_500) } : new { descuentoCents = 1, moneda = "EUR" });
        });
        await using var cli = await ConectaAsync(env, "facturacion-api");

        // La PETICIÓN: antes de abrir nada, nombrando los bytes y el límite.
        var (e, ms) = await FallaAsync<RpcMessageTooLargeException>(() => cli.Rpc.RequestAsync(Op, new { blob = new string('x', 1_100_000) }));
        Assert.Equal("RPC_MESSAGE_TOO_LARGE", e.FluxCode);
        Assert.Equal(ErrorClass.Permanent, e.FluxClass);
        Assert.Equal(1_048_576, e.Limit);
        Assert.True(e.Bytes > e.Limit);
        Assert.Equal(0, ejecuciones);
        Assert.True(ms < 1000, $"tardó {ms} ms");

        // La RESPUESTA: la librería lanzaría en quien responde y quien llama solo vería un timeout (A-65); el que responde contesta con un error.
        var (r, ms2) = await FallaAsync<RpcPermanentException>(() => cli.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { TimeoutMs = 5000 }));
        Assert.Equal("RPC_MESSAGE_TOO_LARGE", r.FluxCode);
        Assert.True(ms2 < 2000, $"tardó {ms2} ms: parece que esperó el timeout");
        Assert.Equal(1, ejecuciones);

        // Exactamente el límite pasa: una respuesta pequeña tras la grande.
        modo = "pequena";
        Assert.Equal(1, (await cli.Rpc.RequestAsync(Op, Peticion)).GetProperty("descuentoCents").GetInt32());
    }

    [BrokerFact(node: true)]
    public async Task La_parada_ordenada_de_una_operacion_termina_lo_que_esta_en_vuelo_y_no_cierra_la_conexion()
    {
        await using var env = await Entorno.CrearAsync();
        await using var duenio = await ConectaAsync(env, "crm-api");
        var empezo = new TaskCompletionSource();
        var responder = await duenio.Rpc.RespondAsync(Op, async (_, _, _) =>
        {
            empezo.TrySetResult();
            await Task.Delay(400);
            return new { descuentoCents = 500, moneda = "EUR" };
        });
        await using var cli = await ConectaAsync(env, "facturacion-api");

        var enVuelo = cli.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { TimeoutMs = 5000 });
        await empezo.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Task.Delay(100);
        var t0 = Stopwatch.StartNew();
        await responder.StopAsync(); // espera al handler en vuelo (400 ms) antes de volver
        Console.WriteLine($"[medida] StopAsync con un handler de 400 ms en vuelo a los 100 ms: {t0.ElapsedMilliseconds} ms");
        Assert.True(t0.ElapsedMilliseconds >= 250, $"volvió a los {t0.ElapsedMilliseconds} ms: no esperó al handler");

        // La petición en vuelo TERMINÓ con su respuesta (cerrar la conexión de golpe la habría perdido, A-62)…
        Assert.Equal(500, (await enVuelo).GetProperty("descuentoCents").GetInt32());
        // …y la siguiente falla al instante, sin esperar el timeout.
        var (_, ms) = await FallaAsync<RpcUnavailableException>(() => cli.Rpc.RequestAsync(Op, Peticion));
        Assert.True(ms < 100, $"tardó {ms} ms");

        // La conexión de quien responde sigue abierta y sirve para otras cosas (aquí, otra operación y el estado).
        Assert.True(duenio.Connected);
        await duenio.Rpc.RespondAsync(Obtener, (_, _, _) => Task.FromResult<object?>(new { clienteId = "cli-1" }));
        Assert.Equal("cli-1", (await cli.Rpc.RequestAsync(Obtener, new { clienteId = "cli-1" })).GetProperty("clienteId").GetString());
        Assert.True((await duenio.State.PutAsync("clientes.cliente.v1", "cli-1", new { clienteId = "cli-1", aggregateVersion = 1 })).Applied);
        await responder.StopAsync(); // idempotente
        await responder.DisposeAsync();
    }

    [BrokerFact(node: true)]
    public async Task Cerrar_el_bus_para_los_responders_antes_de_cerrar_la_conexion()
    {
        await using var env = await Entorno.CrearAsync();
        var duenio = await ConectaAsync(env, "crm-api");
        var empezo = new TaskCompletionSource();
        await duenio.Rpc.RespondAsync(Op, async (_, _, _) =>
        {
            empezo.TrySetResult();
            await Task.Delay(300);
            return new { descuentoCents = 500, moneda = "EUR" };
        });
        await using var cli = await ConectaAsync(env, "facturacion-api");
        var enVuelo = cli.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { TimeoutMs = 5000 });
        await empezo.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await duenio.DisposeAsync(); // el drenaje de la conexión entera NO espera a los handlers: lo hace el bus, por operación
        Assert.Equal(500, (await enVuelo).GetProperty("descuentoCents").GetInt32());
    }

    [BrokerFact(node: true)]
    public async Task Los_handlers_concurrentes_de_una_operacion_se_limitan_y_el_exceso_espera()
    {
        await using var env = await Entorno.CrearAsync();
        await using var duenio = await ConectaAsync(env, "crm-api");
        int actual = 0, maximo = 0;
        await duenio.Rpc.RespondAsync(
            Op,
            async (_, _, _) =>
            {
                var n = Interlocked.Increment(ref actual);
                int previo;
                while (n > (previo = Volatile.Read(ref maximo)) && Interlocked.CompareExchange(ref maximo, n, previo) != previo)
                {
                }

                await Task.Delay(150);
                Interlocked.Decrement(ref actual);
                return new { descuentoCents = 500, moneda = "EUR" };
            },
            new RpcRespondOptions { MaxConcurrent = 2 });
        await using var cli = await ConectaAsync(env, "facturacion-api");
        var todas = await Task.WhenAll(Enumerable.Range(0, 6).Select(_ => cli.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { TimeoutMs = 5000 })));
        Assert.Equal(6, todas.Length);
        Assert.Equal(2, maximo);
    }

    // ═════════════════════════════════════════════════════════════════════════
    //  Lo que llega por un responder en bruto, y lo que el responder recibe en bruto
    // ═════════════════════════════════════════════════════════════════════════

    [BrokerFact(node: true)]
    public async Task Lo_que_no_es_la_respuesta_a_esta_peticion_es_RPC_INVALID_REPLY_y_el_error_de_una_peticion_ilegible_se_atribuye()
    {
        await using var env = await Entorno.CrearAsync();
        var (nc, _) = await env.AbrirOpsAsync();
        await using (nc)
        {
            var respuesta = "acuse";
            var visto = new ConcurrentQueue<FluxEvent>();
            await using var sub = await nc.SubscribeCoreAsync<byte[]>("rpc." + Obtener);
            await nc.PingAsync();
            _ = Task.Run(async () =>
            {
                await foreach (var m in sub.Msgs.ReadAllAsync())
                {
                    var peticion = Envelope.ParseEvent(m.Data!);
                    visto.Enqueue(peticion);
                    var rf = new RpcProtocol.RequestRef(Obtener, peticion.Id, peticion.CorrelationId!, peticion.TenantId!, peticion.AggregateId, peticion.PartitionKey);
                    byte[] bytes = respuesta switch
                    {
                        "acuse" => Encoding.UTF8.GetBytes("{\"stream\":\"TRAMPA\",\"seq\":1}"),
                        "otro-id" => RpcProtocol.Encode(RpcProtocol.BuildReply(new RpcProtocol.ReplyInput
                        {
                            Request = rf with { Id = "01924f91-5d0b-7c1a-8e22-9a4b3c2d1e99" },
                            Id = Protocol.NewEventId().ToString(),
                            Source = "/test/espia",
                            Time = Envelope.FormatTime(DateTimeOffset.UtcNow),
                            ProducerVersion = "1",
                            Classification = DataClassification.Internal,
                            Data = JsonDocument.Parse("{}").RootElement.Clone(),
                        })),
                        "otro-tenant" => RpcProtocol.Encode(RpcProtocol.BuildReply(new RpcProtocol.ReplyInput
                        {
                            Request = rf with { TenantId = "globex" },
                            Id = Protocol.NewEventId().ToString(),
                            Source = "/test/espia",
                            Time = Envelope.FormatTime(DateTimeOffset.UtcNow),
                            ProducerVersion = "1",
                            Classification = DataClassification.Internal,
                            Data = JsonDocument.Parse("{}").RootElement.Clone(),
                        })),
                        _ => RpcProtocol.Encode(RpcProtocol.BuildError(new RpcProtocol.ErrorInput
                        {
                            // §5.2: la petición no se pudo leer. correlationid = su propio id, tenantid `system`, causationid = el id de la petición.
                            Request = new RpcProtocol.RequestRef(Obtener, peticion.Id, "01924f91-5d11-7a62-8f0d-4e5f6a7b8c91", "system"),
                            Id = "01924f91-5d11-7a62-8f0d-4e5f6a7b8c91",
                            Source = "/test/espia",
                            Time = Envelope.FormatTime(DateTimeOffset.UtcNow),
                            ProducerVersion = "1",
                            Error = JsonDocument.Parse("{\"class\":\"permanent\",\"code\":\"MALFORMED_JSON\",\"message\":\"no se pudo leer\"}").RootElement.Clone(),
                        })),
                    };
                    await m.ReplyAsync(bytes);
                }
            });

            await using var cli = await ConectaAsync(env, "facturacion-api");
            var metricas = new InMemoryMetrics();
            await using var cli2 = await ConectaAsync(env, "facturacion-api", metrics: metricas);

            var acuse = await Assert.ThrowsAsync<RpcInvalidReplyException>(() => cli2.Rpc.RequestAsync(Obtener, new { clienteId = "cli-1" }));
            Assert.Equal("RPC_INVALID_REPLY", acuse.FluxCode);
            Assert.Contains("flux doctor", acuse.Message, StringComparison.Ordinal); // el acuse de un stream: apunta a la trampa de §8
            respuesta = "otro-id";
            Assert.Contains("causationid", (await Assert.ThrowsAsync<RpcInvalidReplyException>(() => cli2.Rpc.RequestAsync(Obtener, new { clienteId = "cli-1" }))).Message, StringComparison.Ordinal);
            respuesta = "otro-tenant";
            Assert.Contains("tenantid", (await Assert.ThrowsAsync<RpcInvalidReplyException>(() => cli2.Rpc.RequestAsync(Obtener, new { clienteId = "cli-1" }))).Message, StringComparison.Ordinal);

            // La excepción única de §4.3.4: el error de una petición ilegible se atribuye y se ve su código, no RPC_INVALID_REPLY.
            respuesta = "ilegible";
            var p = await Assert.ThrowsAsync<RpcPermanentException>(() => cli2.Rpc.RequestAsync(Obtener, new { clienteId = "cli-1" }));
            Assert.Equal("MALFORMED_JSON", p.FluxCode);

            // Cada llamada contó su `outcome`.
            var c = metricas.Counters();
            Assert.Equal(3, c["flux_rpc_client_requests_total{operation=\"" + Obtener + "\",outcome=\"invalid_reply\"}"]);
            Assert.Equal(1, c["flux_rpc_client_requests_total{operation=\"" + Obtener + "\",outcome=\"permanent\"}"]);
            Assert.Equal(4, visto.Count);
            GC.KeepAlive(cli);
        }
    }

    [BrokerFact(node: true)]
    public async Task El_responder_contesta_siempre_con_un_error_y_cuenta_el_poison()
    {
        await using var env = await Entorno.CrearAsync();
        var poison = new ConcurrentQueue<PoisonInfo>();
        var metricas = new InMemoryMetrics();
        var log = new CapturingLogger();
        await using var duenio = await ConectaAsync(env, "crm-api", log, metricas, poison.Enqueue);
        var ejecuciones = 0;
        await duenio.Rpc.RespondAsync(Op, (_, _, _) =>
        {
            Interlocked.Increment(ref ejecuciones);
            return Descuento();
        });
        var (nc, _) = await env.AbrirOpsAsync();
        await using (nc)
        {
            async Task<FluxEvent> Pide(byte[] cuerpo) =>
                Envelope.ParseEvent((await nc.RequestAsync<byte[], byte[]>(Subject, cuerpo, replyOpts: new NatsSubOpts { Timeout = TimeSpan.FromSeconds(5) })).Data!);

            // 1. Sin subject de respuesta: NO se atiende (nadie espera el resultado de una orden).
            await nc.PublishAsync(Subject, PeticionEnBruto(Op, "01924f91-5d0b-7c1a-8e22-9a4b3c2d1e10"));
            Assert.True(await EsperarAsync(() => !poison.IsEmpty, TimeSpan.FromSeconds(5)), "no se anotó el poison");
            Assert.Equal("NO_REPLY_SUBJECT", ((ClassifiedException)poison.First().Error).FluxCode);
            Assert.Empty(poison.First().Raw); // el cuerpo puede llevar datos personales: no se entrega

            // 2. JSON roto: error `permanent` con el código del sobre, `system`, correlationid propio y SIN causationid (no hay id que citar).
            var roto = await Pide(Encoding.UTF8.GetBytes("esto no es JSON {ana@example.com"));
            Assert.Equal(RpcProtocol.ErrorType, roto.Type);
            Assert.Equal("system", roto.TenantId);
            Assert.Equal(roto.Id, roto.CorrelationId);
            Assert.Null(roto.CausationId);
            Assert.Equal("MALFORMED_JSON", roto.Data.GetProperty("code").GetString());
            Assert.DoesNotContain("ana@example.com", roto.Data.GetProperty("message").GetString()!, StringComparison.Ordinal);

            // 3. Ilegible pero con `id` legible: el error lo cita como causationid. Un `id` con caracteres de control NO se copia.
            var conId = await Pide(Encoding.UTF8.GetBytes("{\"id\":\"mi-id-123\",\"specversion\":\"1.0\"}"));
            Assert.Equal("mi-id-123", conId.CausationId);
            var conControl = await Pide(Encoding.UTF8.GetBytes("{\"id\":\"a\\u0007b\",\"specversion\":\"1.0\"}"));
            Assert.Null(conControl.CausationId);
            var largo = await Pide(Encoding.UTF8.GetBytes("{\"id\":\"" + new string('z', 129) + "\",\"specversion\":\"1.0\"}"));
            Assert.Null(largo.CausationId);

            // 4. Un `type` que no es el de esta operación: INVALID_RPC_CALL, heredando de la petición (que sí se leyó).
            var tipoMalo = Encoding.UTF8.GetString(PeticionEnBruto(Op, "01924f91-5d0b-7c1a-8e22-9a4b3c2d1e11"))
                .Replace(".calcular-descuento.request.v1", ".otra-cosa.request.v1", StringComparison.Ordinal);
            var inv = await Pide(Encoding.UTF8.GetBytes(tipoMalo));
            Assert.Equal("INVALID_RPC_CALL", inv.Data.GetProperty("code").GetString());
            Assert.Equal("acme", inv.TenantId);
            Assert.Equal("01924f91-5d0b-7c1a-8e22-9a4b3c2d1e11", inv.CausationId);

            Assert.Equal(0, ejecuciones); // ninguno llegó al handler
            var c = metricas.Counters();
            Assert.Equal(6, c["flux_rpc_server_requests_total{operation=\"" + Op + "\",outcome=\"poison\"}"]);
        }
    }

    // ═════════════════════════════════════════════════════════════════════════
    //  La firma y la ventana de STALE_REQUEST
    // ═════════════════════════════════════════════════════════════════════════

    [BrokerFact(node: true)]
    public async Task Con_la_firma_en_require_una_peticion_a_mas_de_300_s_es_STALE_REQUEST_y_una_sin_firma_se_rechaza()
    {
        await using var env = await Entorno.CrearAsync();
        var (privCli, pubCli) = Ed25519Signing.GenerateKeyPair();
        var (privCrm, pubCrm) = Ed25519Signing.GenerateKeyPair();
        var firmaCli = Ed25519Signing.CreateSigner(new SigningOptions { PrivateKeyPem = privCli, KeyId = "facturacion-api-1" })!;
        var firmaCrm = Ed25519Signing.CreateSigner(new SigningOptions { PrivateKeyPem = privCrm, KeyId = "crm-api-1" })!;
        var verificaCli = Ed25519Signing.CreateVerifier(new SigningOptions
        {
            PublicKeys = new Dictionary<string, string>(StringComparer.Ordinal) { ["crm-api-1"] = pubCrm },
            Verify = VerificationMode.Require,
        })!;
        var verificaCrm = Ed25519Signing.CreateVerifier(new SigningOptions
        {
            PublicKeys = new Dictionary<string, string>(StringComparer.Ordinal) { ["facturacion-api-1"] = pubCli },
            Verify = VerificationMode.Require,
        })!;

        var metricas = new InMemoryMetrics();
        var ejecuciones = 0;
        await using var duenio = await ConectaAsync(env, "crm-api", metrics: metricas, signer: firmaCrm, verifier: verificaCrm);
        await duenio.Rpc.RespondAsync(Op, (_, _, _) =>
        {
            Interlocked.Increment(ref ejecuciones);
            return Descuento();
        });
        await using var cli = await ConectaAsync(env, "facturacion-api", signer: firmaCli, verifier: verificaCli);

        // Dentro de la ventana, firmada de los dos lados: funciona (la respuesta va firmada y quien llama la verifica).
        cli.Rpc.Clock = () => DateTimeOffset.UtcNow.AddSeconds(-200);
        Assert.Equal(500, (await cli.Rpc.RequestAsync(Op, Peticion)).GetProperty("descuentoCents").GetInt32());

        // A más de 300 s, por detrás Y por delante (la ventana es simétrica): STALE_REQUEST, PERMANENT, y el handler NO se ejecuta.
        foreach (var desvio in new[] { -400, 400 })
        {
            cli.Rpc.Clock = () => DateTimeOffset.UtcNow.AddSeconds(desvio);
            var e = await Assert.ThrowsAsync<RpcPermanentException>(() => cli.Rpc.RequestAsync(Op, Peticion));
            Assert.Equal("STALE_REQUEST", e.FluxCode);
            Assert.Equal(ErrorClass.Permanent, e.FluxClass);
            Assert.Contains("300", e.Message, StringComparison.Ordinal);
        }

        Assert.Equal(1, ejecuciones);

        // Una petición SIN firma a un responder en `require`: se rechaza con el código de la firma (el dato no se ejecuta).
        await using var sinFirma = await ConectaAsync(env, "facturacion-api", verifier: verificaCli);
        var m = await Assert.ThrowsAsync<RpcPermanentException>(() => sinFirma.Rpc.RequestAsync(Op, Peticion));
        Assert.Equal("MISSING_SIGNATURE", m.FluxCode);
        Assert.Equal(1, ejecuciones);

        // En `warn` NO hay ventana (§7.4): un responder que solo avisa atiende la misma petición vieja.
        var verificaWarn = Ed25519Signing.CreateVerifier(new SigningOptions
        {
            PublicKeys = new Dictionary<string, string>(StringComparer.Ordinal) { ["facturacion-api-1"] = pubCli },
            Verify = VerificationMode.Warn,
            OnWarn = _ => { },
        })!;
        await using var duenioWarn = await ConectaAsync(env, "crm-api", signer: firmaCrm, verifier: verificaWarn);
        await duenioWarn.Rpc.RespondAsync(Obtener, (_, _, _) => Task.FromResult<object?>(new { clienteId = "cli-1" }));
        cli.Rpc.Clock = () => DateTimeOffset.UtcNow.AddSeconds(-4000);
        Assert.Equal("cli-1", (await cli.Rpc.RequestAsync(Obtener, new { clienteId = "cli-1" })).GetProperty("clienteId").GetString());

        var c = metricas.Counters();
        Assert.Equal(2, c["flux_rpc_server_requests_total{operation=\"" + Op + "\",outcome=\"stale_request\"}"]);
        Assert.Equal(1, c["flux_rpc_server_requests_total{operation=\"" + Op + "\",outcome=\"invalid_signature\"}"]);
        Assert.Equal(1, c["flux_rpc_server_requests_total{operation=\"" + Op + "\",outcome=\"ok\"}"]);
    }

    // ═════════════════════════════════════════════════════════════════════════
    //  Validación L3 (el índice `rpc` del bundle)
    // ═════════════════════════════════════════════════════════════════════════

    private static ConnectOptions ConL3(Entorno env, string servicio, ValidationMode modo) =>
        env.Opciones(servicio) with
        {
            Validation = new ValidationOptions
            {
                Mode = modo,
                Bundle = SchemaBundle.FromFile(Path.Combine(Prereq.RepoRoot, "schemas", "bundle.json")),
                OnConsume = true,
            }.WithSchemaValidator(),
        };

    [BrokerFact(node: true)]
    public async Task Quien_llama_lee_la_respuesta_de_un_MINOR_posterior_en_modo_lector()
    {
        await using var env = await Entorno.CrearAsync();
        var texto = File.ReadAllText(Path.Combine(Prereq.RepoRoot, "schemas", "bundle.json"));

        // El dueño ya va por la 1.1.0 (un campo opcional nuevo); quien llama sigue en la 1.0.0.
        var bundle = System.Text.Json.Nodes.JsonNode.Parse(texto)!;
        const string Vieja = "https://schemas.internal/rpc/clientes/cliente/obtener/reply/1.0.0.json";
        var nueva = Vieja.Replace("1.0.0", "1.1.0", StringComparison.Ordinal);
        var esquema = bundle["schemas"]![Vieja]!.DeepClone();
        esquema["$id"] = nueva;
        esquema["properties"]!["campoNuevo"] = System.Text.Json.Nodes.JsonNode.Parse("{\"type\":\"string\"}");
        bundle["schemas"]![nueva] = esquema;
        bundle["rpc"]![Obtener]!["reply"] = nueva;

        await using var duenio = await FluxBus.ConnectAsync(env.Opciones("crm-api") with
        {
            Validation = new ValidationOptions { Mode = ValidationMode.Strict, Bundle = SchemaBundle.FromJson(bundle.ToJsonString()) }
                .WithSchemaValidator(),
        });
        await duenio.Rpc.RespondAsync(Obtener, (_, _, _) =>
            Task.FromResult<object?>(new { clienteId = "cli-1", nombre = "n", email = "a@b", campoNuevo = "x" }));
        await using var cli = await FluxBus.ConnectAsync(ConL3(env, "facturacion-api", ValidationMode.Strict));

        var r = await cli.Rpc.RequestAsync(Obtener, new { clienteId = "cli-1" });
        Assert.Equal("x", r.GetProperty("campoNuevo").GetString());
    }

    [BrokerFact(node: true)]
    public async Task Con_L3_estricta_la_peticion_invalida_falla_antes_de_la_red_y_la_del_responder_sin_invocar_al_handler()
    {
        await using var env = await Entorno.CrearAsync();
        var ejecuciones = 0;
        await using var duenio = await FluxBus.ConnectAsync(ConL3(env, "crm-api", ValidationMode.Strict));
        var invalida = false;
        await duenio.Rpc.RespondAsync(Op, (_, _, _) =>
        {
            Interlocked.Increment(ref ejecuciones);
            return Task.FromResult<object?>(invalida ? new { descuentoCents = "mucho" } : new { descuentoCents = 500, moneda = "EUR" });
        });

        // Quien llama con L3: la petición inválida falla ANTES de abrir nada, con TODAS las rutas.
        await using var cliL3 = await FluxBus.ConnectAsync(ConL3(env, "facturacion-api", ValidationMode.Strict));
        var local = await Assert.ThrowsAsync<SchemaValidationException>(() => cliL3.Rpc.RequestAsync(Op, new { clienteId = "cli-1", totalCents = "x" }));
        Assert.Equal("INVALID_SCHEMA", local.FluxCode);
        Assert.True(local.Errors.Count >= 2, "debería reportar todas las rutas: " + string.Join(" | ", local.Errors));
        Assert.Equal(0, ejecuciones);
        Assert.Equal(500, (await cliL3.Rpc.RequestAsync(Op, Peticion)).GetProperty("descuentoCents").GetInt32());

        // Quien llama SIN L3 manda lo inválido: el responder lo rechaza con INVALID_SCHEMA, citando rutas y no valores, sin invocar al handler.
        await using var cli = await ConectaAsync(env, "facturacion-api");
        var antes = ejecuciones;
        var remoto = await Assert.ThrowsAsync<RpcPermanentException>(() => cli.Rpc.RequestAsync(Op, new { clienteId = "cli-1", totalCents = "secreto-ana@example.com" }));
        Assert.Equal("INVALID_SCHEMA", remoto.FluxCode);
        Assert.StartsWith("la petición no cumple", remoto.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("ana@example.com", remoto.Message, StringComparison.Ordinal);
        Assert.Equal(antes, ejecuciones);

        // Y cuando la RESPUESTA del handler no cumple su esquema, el fallo es de quien responde y el mensaje lo dice.
        invalida = true;
        var resp = await Assert.ThrowsAsync<RpcPermanentException>(() => cli.Rpc.RequestAsync(Op, Peticion));
        Assert.Equal("INVALID_SCHEMA", resp.FluxCode);
        Assert.StartsWith("la respuesta no cumple", resp.Message, StringComparison.Ordinal);
    }

    // 08-observability.md §2.5: en `warn` la llamada sigue, y `invalid_schema` ocupa el sitio del `ok`: una cuenta, no dos.
    // En estricto, la respuesta que no cumple también cuenta una sola vez.
    [BrokerFact(node: true)]
    public async Task Un_incumplimiento_del_esquema_se_cuenta_una_vez_por_llamada_y_por_peticion()
    {
        await using var env = await Entorno.CrearAsync();
        InMemoryMetrics server = new(), client = new(), estricto = new();
        static long Cuenta(InMemoryMetrics m, string outcome) => m.Counters()
            .Where(c => c.Key.StartsWith("flux_rpc_", StringComparison.Ordinal) && c.Key.Contains($"outcome=\"{outcome}\"", StringComparison.Ordinal))
            .Sum(c => c.Value);
        await using var duenio = await FluxBus.ConnectAsync(ConL3(env, "crm-api", ValidationMode.Warn) with { Metrics = server });
        await duenio.Rpc.RespondAsync(Op, (_, _, _) => Task.FromResult<object?>(new { descuentoCents = "mucho" }));
        await using var cli = await FluxBus.ConnectAsync(ConL3(env, "facturacion-api", ValidationMode.Warn) with { Metrics = client });
        await cli.Rpc.RequestAsync(Op, new { clienteId = "cli-1" });
        for (var i = 0; i < 100 && Cuenta(server, "invalid_schema") == 0; i++)
        {
            await Task.Delay(20);
        }

        Assert.Equal((1, 0), (Cuenta(client, "invalid_schema"), Cuenta(client, "ok")));
        Assert.Equal((1, 0), (Cuenta(server, "invalid_schema"), Cuenta(server, "ok")));

        await using var cliEstricto = await FluxBus.ConnectAsync(ConL3(env, "facturacion-api", ValidationMode.Strict) with { Metrics = estricto });
        await Assert.ThrowsAsync<SchemaValidationException>(() => cliEstricto.Rpc.RequestAsync(Op, Peticion));
        Assert.Equal(1, Cuenta(estricto, "invalid_schema"));
    }

    // ═════════════════════════════════════════════════════════════════════════
    //  Antes de tocar la red, y las métricas
    // ═════════════════════════════════════════════════════════════════════════

    [BrokerFact(node: true)]
    public async Task Las_llamadas_mal_formadas_fallan_antes_de_la_red_y_el_registro_doble_se_rechaza()
    {
        await using var env = await Entorno.CrearAsync();
        await using var bus = await ConectaAsync(env, "crm-api");

        await Assert.ThrowsAsync<ReservedDomainException>(() => bus.Rpc.RequestAsync("rpc." + Op, Peticion));
        await Assert.ThrowsAsync<ReservedDomainException>(() => bus.Rpc.RespondAsync("state.cliente.v1.obtener", (_, _, _) => Descuento()));
        await Assert.ThrowsAsync<InvalidRpcCallException>(() => bus.Rpc.RequestAsync("Clientes.cliente.v1.obtener", Peticion));
        await Assert.ThrowsAsync<InvalidRpcCallException>(() => bus.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { TimeoutMs = 0 }));
        await Assert.ThrowsAsync<InvalidRpcCallException>(() => bus.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { TimeoutMs = 25001 }));
        await Assert.ThrowsAsync<InvalidRpcCallException>(() => bus.Rpc.RequestAsync(Op, new[] { 1, 2 }));
        await Assert.ThrowsAsync<InvalidRpcCallException>(() => bus.Rpc.RequestAsync(Op, 5));
        await Assert.ThrowsAsync<InvalidDataClassificationException>(
            () => bus.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { Classification = (DataClassification)99 }));
        await Assert.ThrowsAsync<InvalidRpcCallException>(() => bus.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { Retries = -1 }));

        // `publish` no puede escribir en `rpc.` (publicaría una petición sin respuesta posible, y por core NATS).
        await Assert.ThrowsAsync<ReservedDomainException>(() => bus.PublishAsync("rpc.clientes.cliente.v1.obtener", new { a = 1 }));

        await bus.Rpc.RespondAsync(Op, (_, _, _) => Descuento());
        var dos = await Assert.ThrowsAsync<InvalidRpcCallException>(() => bus.Rpc.RespondAsync(Op, (_, _, _) => Descuento()));
        Assert.Contains("ya hay un `RespondAsync`", dos.Message, StringComparison.Ordinal);
    }

    [BrokerFact(node: true)]
    public async Task Las_metricas_de_rpc_cuentan_cada_llamada_y_cada_peticion_atendida()
    {
        await using var env = await Entorno.CrearAsync();
        var servidor = new InMemoryMetrics();
        var cliente = new InMemoryMetrics();
        await using var duenio = await ConectaAsync(env, "crm-api", metrics: servidor);
        var responder = await duenio.Rpc.RespondAsync(Op, (d, _, _) =>
            d.GetProperty("totalCents").GetInt32() == 0
                ? throw new PermanentException("no", code: "SIN_IMPORTE")
                : Descuento());
        await using var cli = await ConectaAsync(env, "facturacion-api", metrics: cliente);

        await cli.Rpc.RequestAsync(Op, Peticion);
        await Assert.ThrowsAsync<RpcPermanentException>(() => cli.Rpc.RequestAsync(Op, new { clienteId = "cli-1", totalCents = 0, moneda = "EUR" }));
        await responder.StopAsync();
        await Assert.ThrowsAsync<RpcUnavailableException>(() => cli.Rpc.RequestAsync(Op, Peticion));

        var c = cliente.Counters();
        Assert.Equal(1, c["flux_rpc_client_requests_total{operation=\"" + Op + "\",outcome=\"ok\"}"]);
        Assert.Equal(1, c["flux_rpc_client_requests_total{operation=\"" + Op + "\",outcome=\"permanent\"}"]);
        Assert.Equal(1, c["flux_rpc_client_requests_total{operation=\"" + Op + "\",outcome=\"unavailable\"}"]);
        var s = servidor.Counters();
        Assert.Equal(1, s["flux_rpc_server_requests_total{operation=\"" + Op + "\",outcome=\"ok\"}"]);
        Assert.Equal(1, s["flux_rpc_server_requests_total{operation=\"" + Op + "\",outcome=\"permanent\"}"]);
        var texto = cliente.Render();
        Assert.Contains("# TYPE flux_rpc_client_requests_total counter", texto, StringComparison.Ordinal);
        Assert.Contains("flux_rpc_duration_seconds", texto, StringComparison.Ordinal);
        // Nunca el tenant, el id ni quién llama como etiqueta.
        Assert.DoesNotContain("tenantid", texto, StringComparison.Ordinal);
        Assert.DoesNotContain("facturacion-api", texto, StringComparison.Ordinal);
    }

    // ═════════════════════════════════════════════════════════════════════════
    //  Los seis códigos
    // ═════════════════════════════════════════════════════════════════════════

    /// <summary>
    /// Los seis códigos de la capacidad, por su literal: `scripts/check-sdk-codes.mjs` exige que la evidencia los nombre. Cada uno sale en SU situación
    /// real (contra el broker, salvo los dos que se deciden sin red) y con su clase: RPC_UNAVAILABLE, RPC_TIMEOUT, STALE_REQUEST,
    /// RPC_INVALID_REPLY, RPC_MESSAGE_TOO_LARGE e INVALID_RPC_CALL. RESERVED_DOMAIN sale de `request` y `respond`.
    /// </summary>
    [BrokerFact(node: true)]
    public async Task LosSeisCodigosEnSuSituacion()
    {
        await using var env = await Entorno.CrearAsync();
        await using var duenio = await ConectaAsync(env, "crm-api");
        await using var cli = await ConectaAsync(env, "facturacion-api");

        // RPC_UNAVAILABLE: nadie escucha.
        Assert.Equal("RPC_UNAVAILABLE", (await Assert.ThrowsAsync<RpcUnavailableException>(() => cli.Rpc.RequestAsync(Op, Peticion))).FluxCode);

        // RPC_TIMEOUT: el responder es más lento.
        var lento = await duenio.Rpc.RespondAsync(Op, async (_, _, _) =>
        {
            await Task.Delay(300);
            return new { descuentoCents = 1, moneda = "EUR" };
        });
        var t = await Assert.ThrowsAsync<RpcTimeoutException>(() => cli.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { TimeoutMs = 50 }));
        Assert.Equal("RPC_TIMEOUT", t.FluxCode);
        Assert.Equal(ErrorClass.Retryable, t.FluxClass);
        await lento.StopAsync();

        // RPC_MESSAGE_TOO_LARGE: la petición no cabe.
        Assert.Equal(
            "RPC_MESSAGE_TOO_LARGE",
            (await Assert.ThrowsAsync<RpcMessageTooLargeException>(() => cli.Rpc.RequestAsync(Op, new { blob = new string('x', 2_000_000) }))).FluxCode);

        // INVALID_RPC_CALL: un timeout fuera de rango. RESERVED_DOMAIN: el prefijo.
        Assert.Equal("INVALID_RPC_CALL", (await Assert.ThrowsAsync<InvalidRpcCallException>(() => cli.Rpc.RequestAsync(Op, Peticion, new RpcRequestOptions { TimeoutMs = 99999 }))).FluxCode);
        Assert.Equal("RESERVED_DOMAIN", (await Assert.ThrowsAsync<ReservedDomainException>(() => cli.Rpc.RequestAsync("rpc." + Op, Peticion))).FluxCode);

        // RPC_INVALID_REPLY: lo que llega no es una respuesta (un responder en bruto contesta con basura).
        var (nc, _) = await env.AbrirOpsAsync();
        await using (nc)
        {
            await using var sub = await nc.SubscribeCoreAsync<byte[]>("rpc." + Obtener);
            await nc.PingAsync(); // la suscripción ya está en el servidor: sin esto, la primera petición puede dar `no responders`
            _ = Task.Run(async () =>
            {
                await foreach (var m in sub.Msgs.ReadAllAsync())
                {
                    await m.ReplyAsync(Encoding.UTF8.GetBytes("no soy un CloudEvent"));
                }
            });
            var inv = await Assert.ThrowsAsync<RpcInvalidReplyException>(() => cli.Rpc.RequestAsync(Obtener, new { clienteId = "cli-1" }));
            Assert.Equal("RPC_INVALID_REPLY", inv.FluxCode);
            Assert.Equal(ErrorClass.Permanent, inv.FluxClass);
        }

        // STALE_REQUEST: se produce en quien responde con la firma en `require` (probado con broker más arriba) y viaja dentro de un error.
        Assert.Equal("STALE_REQUEST", new StaleRequestException("2026-01-01T00:00:00.000Z", 300, "2026-08-20T10:41:07.318Z").FluxCode);
        Assert.Equal(ErrorClass.Permanent, new StaleRequestException("2026-01-01T00:00:00.000Z", 300, "2026-08-20T10:41:07.318Z").FluxClass);
    }
}
