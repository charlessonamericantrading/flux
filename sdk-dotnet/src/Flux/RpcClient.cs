// Petición/respuesta — `bus.Rpc`: `RequestAsync` y `RespondAsync`.
// Contrato normativo: specification/11-request-reply.md.
//
// La mitad que habla con el broker. Las funciones puras (validación, nombres, sobres) viven en RpcProtocol.cs y producen los mismos
// bytes en todos los SDKs.
//
// Regla de diseño heredada de FluxBus.cs: ningún tipo de NATS en la API pública.

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using NATS.Client.Core;

namespace Flux;

/// <summary>Ajustes de una llamada (<see cref="RpcClient.RequestAsync(string, object, RpcRequestOptions?, CancellationToken)"/>).</summary>
public sealed record RpcRequestOptions
{
    /// <summary>
    /// Cuánto esperar a la respuesta, en ms: un entero entre 1 y 25 000 (5 000 por defecto). Fuera de rango es <c>INVALID_RPC_CALL</c>: no se
    /// recorta en silencio. Es el de <b>un intento</b>.
    /// </summary>
    public int? TimeoutMs { get; init; }

    /// <summary>Tenant. Si no, el del evento (o la petición) en curso, el de <c>ConnectAsync</c> y, si no hay, <c>system</c>.</summary>
    public string? TenantId { get; init; }

    /// <summary>La identidad del agregado sobre el que se pide (<c>cli-1</c>): va al atributo <c>subject</c> del sobre. <b>No</b> es el subject de NATS.</summary>
    public string? AggregateId { get; init; }

    /// <summary><c>public</c>, <c>internal</c>, <c>confidential</c> o <c>restricted</c>. Si no, la de <c>ConnectAsync</c>, y si no, <c>internal</c>.</summary>
    public DataClassification? Classification { get; init; }

    /// <summary>
    /// Reintentos ante <c>RPC_UNAVAILABLE</c> y <c>RPC_TIMEOUT</c> —solo esos: nunca ante un error permanente—, por defecto <b>0</b>. <b>Cada
    /// reintento reutiliza el mismo <c>id</c> y los mismos bytes</b> (<c>time</c> incluido): con un <c>id</c> nuevo por intento, quien responde no
    /// podría reconocer la orden repetida, y <c>RPC_TIMEOUT</c> <b>no</b> dice que la operación no se ejecutó.
    /// </summary>
    public int Retries { get; init; }
}

/// <summary>Ajustes de <see cref="RpcClient.RespondAsync(string, RpcHandler, RpcRespondOptions?, CancellationToken)"/>.</summary>
public sealed record RpcRespondOptions
{
    /// <summary>La clasificación de las respuestas de esta operación. Si no, la de <c>ConnectAsync</c>. El error es siempre <c>internal</c>.</summary>
    public DataClassification? Classification { get; init; }

    /// <summary>
    /// Handlers concurrentes de ESTA operación (256 por defecto: el orden de <c>max_ack_pending</c>). El exceso espera en la cola de la
    /// suscripción: core NATS no tiene acuse, y un responder sobrecargado no puede decir «ahora no» (11-request-reply.md §5.6, §13).
    /// </summary>
    public int MaxConcurrent { get; init; } = RpcProtocol.MaxConcurrentHandlers;
}

/// <summary>Lo que recibe un handler junto a los datos: el sobre de la petición y lo que más se usa de él.</summary>
/// <param name="Operation"><c>clientes.cliente.v1.calcular-descuento</c>.</param>
/// <param name="Event">El sobre COMPLETO de la petición.</param>
/// <param name="Id">El <c>id</c> de la petición: <b>la clave de deduplicación</b> (una orden puede llegar dos veces: 11-request-reply.md §4.5).</param>
/// <param name="CorrelationId">El <c>correlationid</c>.</param>
/// <param name="TenantId">El tenant de la petición. <b>Es del handler autorizarlo</b>: quien responde no filtra por el tenant de <c>ConnectAsync</c> (§5.6).</param>
/// <param name="AggregateId">El atributo <c>subject</c> del sobre, si la petición lo traía.</param>
/// <param name="Time">El <c>time</c> de la petición.</param>
public sealed record RpcContext(
    string Operation,
    FluxEvent Event,
    string Id,
    string CorrelationId,
    string TenantId,
    string? AggregateId,
    string Time);

/// <summary>
/// Atiende una operación: recibe el <c>data</c> de la petición y devuelve un objeto (la respuesta). Lanzar
/// <see cref="PermanentException"/> o <see cref="RetryableException"/> responde un error con su clase y su código; cualquier otra excepción
/// responde un <c>permanent</c> <c>UNKNOWN</c> con un mensaje genérico (11-request-reply.md §5.3). <b>Una orden puede llegar dos veces</b>:
/// deduplica por <see cref="RpcContext.Id"/>.
/// </summary>
public delegate Task<object?> RpcHandler(JsonElement request, RpcContext context, CancellationToken cancellationToken);

/// <summary>Una operación atendida.</summary>
public interface IRpcResponder : IAsyncDisposable
{
    /// <summary><c>clientes.cliente.v1.calcular-descuento</c>.</summary>
    string Operation { get; }

    /// <summary>El subject EXACTO al que se suscribió: <c>rpc.clientes.cliente.v1.calcular-descuento</c>. Nunca <c>rpc.&lt;dominio&gt;.&gt;</c>.</summary>
    string Subject { get; }

    /// <summary>
    /// Parada ordenada (11-request-reply.md §5.5): <b>deja de escuchar</b> (UNSUB y espera a lo que ya viaja: las peticiones nuevas dan
    /// <c>no responders</c> al instante), <b>espera a los handlers en vuelo</b> —con un tope de 25 s— y retorna. Cierra solo ESTA operación:
    /// la conexión sigue abierta. Cerrar la conexión de golpe pierde lo que se atiende (A-62).
    /// </summary>
    Task StopAsync(TimeSpan? timeout = null);
}

/// <summary>El cliente de petición/respuesta de un <see cref="FluxBus"/>: <c>bus.Rpc</c>.</summary>
public sealed class RpcClient
{
    private static bool EsDeLaFamilia(string dataschema, string esperado)
    {
        static string? Contrato(string uri) =>
            System.Text.RegularExpressions.Regex.Match(uri, @"^(.+/[0-9]+)\.[0-9]+\.[0-9]+\.json$") is { Success: true } m
                ? m.Groups[1].Value
                : null;
        return Contrato(dataschema) is { } c && c == Contrato(esperado);
    }

    private static readonly TimeSpan RetryPause = TimeSpan.FromMilliseconds(25);

    private readonly FluxBus _bus;
    private readonly ConcurrentDictionary<string, Responder> _responders = new(StringComparer.Ordinal);
    private long _lastDropLog;

    internal RpcClient(FluxBus bus)
    {
        _bus = bus;
        _bus.Connection.MessageDropped += OnMessageDropped;
    }

    /// <summary>El reloj. Inyectable para probar la ventana de <c>STALE_REQUEST</c>.</summary>
    internal Func<DateTimeOffset> Clock { get; set; } = static () => DateTimeOffset.UtcNow;

    // ─── llamar ──────────────────────────────────────────────────────────────

    /// <summary>
    /// El algoritmo de 11-request-reply.md §4.1. Devuelve el <c>data</c> de la respuesta. Hace UN intento, salvo
    /// <see cref="RpcRequestOptions.Retries"/>.
    /// </summary>
    /// <remarks>
    /// Todo lo que se puede comprobar sin red se comprueba ANTES, en este orden y el primero que falla gana: <c>RESERVED_DOMAIN</c> →
    /// <c>INVALID_RPC_CALL</c> → <c>INVALID_DATACLASSIFICATION</c> → L3 (<c>INVALID_SCHEMA</c>) → construir el sobre UNA vez → tamaño
    /// (<c>RPC_MESSAGE_TOO_LARGE</c>).
    /// </remarks>
    /// <param name="operation">El nombre de la operación, sin el prefijo <c>rpc.</c>: <c>clientes.cliente.v1.obtener</c>.</param>
    /// <param name="data">Un objeto (se serializa a JSON). Ni un array ni un escalar.</param>
    /// <param name="options">Timeout, tenant, <c>aggregateId</c>, clasificación y reintentos.</param>
    /// <param name="cancellationToken">Cancela la espera (no el efecto: la operación pudo ejecutarse).</param>
    /// <exception cref="ReservedDomainException">La operación está en un dominio reservado (también si lleva el prefijo <c>rpc.</c>).</exception>
    /// <exception cref="InvalidRpcCallException">Operación mal formada, <c>TimeoutMs</c> fuera de rango o <c>data</c> que no es un objeto.</exception>
    /// <exception cref="RpcUnavailableException">Nadie escucha (<c>no responders</c>). RETRYABLE.</exception>
    /// <exception cref="RpcTimeoutException">No llegó una respuesta a tiempo. RETRYABLE y AMBIGUO.</exception>
    /// <exception cref="RpcInvalidReplyException">Lo que llegó no es la respuesta a esta petición. PERMANENT.</exception>
    /// <exception cref="RpcMessageTooLargeException">La petición no cabe. PERMANENT.</exception>
    /// <exception cref="PermissionDeniedException">La ACL deniega la petición (o la suscripción al inbox).</exception>
    /// <exception cref="RpcRetryableException">Quien responde contestó un error <c>retryable</c>.</exception>
    /// <exception cref="RpcPermanentException">Quien responde contestó un error <c>permanent</c>.</exception>
    public async Task<JsonElement> RequestAsync(
        string operation,
        object data,
        RpcRequestOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        options ??= new RpcRequestOptions();
        var prep = Prepare(operation, data, options);
        var inicio = Stopwatch.GetTimestamp();
        var intento = 0;
        for (; ; )
        {
            intento++;
            try
            {
                var respuesta = await AttemptAsync(prep, cancellationToken).ConfigureAwait(false);
                _bus.Metrics.RpcClientRequest(prep.Operation, prep.SchemaWarned ? RpcClientOutcome.InvalidSchema : RpcClientOutcome.Ok);
                _bus.Metrics.RpcDuration(prep.Operation, "client", Stopwatch.GetElapsedTime(inicio).TotalSeconds);
                return respuesta;
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                // Solo `RPC_UNAVAILABLE` y `RPC_TIMEOUT` se reintentan, con el MISMO `id` y los mismos bytes.
                if (intento <= prep.Retries && e is RpcUnavailableException or RpcTimeoutException)
                {
                    if (e is RpcUnavailableException)
                    {
                        await Task.Delay(RetryPause * intento, cancellationToken).ConfigureAwait(false);
                    }

                    continue;
                }

                if (OutcomeOf(e) is { } outcome)
                {
                    _bus.Metrics.RpcClientRequest(prep.Operation, outcome);
                }

                _bus.Metrics.RpcDuration(prep.Operation, "client", Stopwatch.GetElapsedTime(inicio).TotalSeconds);
                throw;
            }
        }
    }

    /// <summary>Como <see cref="RequestAsync(string, object, RpcRequestOptions?, CancellationToken)"/>, con la respuesta ya deserializada.</summary>
    public async Task<TResponse?> RequestAsync<TResponse>(
        string operation,
        object data,
        RpcRequestOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        var respuesta = await RequestAsync(operation, data, options, cancellationToken).ConfigureAwait(false);
        return respuesta.Deserialize<TResponse>(Envelope.JsonOptions);
    }

    private sealed record Prepared(
        string Operation,
        string Subject,
        byte[] Bytes,
        FluxEvent Event,
        string ReplyUri,
        int TimeoutMs,
        int Retries)
    {
        /// <summary>En <c>warn</c>, la petición o su respuesta incumplen su esquema: cuenta <c>invalid_schema</c> en vez de <c>ok</c>.</summary>
        internal bool SchemaWarned { get; set; }
    }

    /// <summary>Paso 0 de §4.1: validar y construir SIN red.</summary>
    private Prepared Prepare(string operation, object data, RpcRequestOptions options)
    {
        var o = _bus.Options;
        // RESERVED_DOMAIN → INVALID_RPC_CALL (operación, timeout, data objeto, y las opciones propias)
        var p = RpcProtocol.ParseOperation(operation);
        var timeoutMs = RpcProtocol.ResolveTimeout(options.TimeoutMs);
        var datos = RpcProtocol.AssertObject(ToElement(data), "`data`");
        if (options.Retries < 0)
        {
            throw new InvalidRpcCallException("`Retries` debe ser un entero ≥ 0 (0 por defecto: `RequestAsync` hace UN intento).");
        }

        if (options.AggregateId is { Length: 0 })
        {
            throw new InvalidRpcCallException("`AggregateId` debe ser un texto no vacío: la identidad del agregado (`cli-1`).");
        }

        if (options.TenantId is { Length: 0 })
        {
            throw new InvalidRpcCallException("`TenantId` debe ser un texto no vacío.");
        }

        // INVALID_DATACLASSIFICATION
        var classification = RpcProtocol.AssertClassification(options.Classification ?? o.Classification ?? DataClassification.Internal);

        var id = Protocol.NewEventId().ToString();
        var inherited = FluxContext.CurrentContext;
        var evento = RpcProtocol.BuildRequest(new RpcProtocol.RequestInput
        {
            Operation = p.Operation,
            // El contexto heredado gana sobre el default de conexión (09-multitenancy.md §5): una llamada hecha dentro de un handler continúa la
            // cadena. Un estado exige un tenant explícito; la petición, no: como los eventos, cae en `system`.
            TenantId = options.TenantId ?? inherited?.TenantId ?? o.TenantId ?? "system",
            AggregateId = options.AggregateId,
            Id = id,
            Source = _bus.Source,
            Time = Envelope.FormatTime(Clock()),
            CorrelationId = inherited?.CorrelationId ?? id,
            CausationId = inherited?.CausationId,
            ProducerVersion = o.Version,
            Classification = classification,
            Data = datos,
            DataSchema = SchemaFor(p.Operation, reply: false),
            TraceParent = inherited?.TraceParent ?? _bus.CurrentTraceparent(),
            TraceState = inherited?.TraceState ?? FluxContext.ActiveTracestate(),
        });
        var replyUri = SchemaFor(p.Operation, reply: true);

        // L3: la petición contra su esquema, ANTES de abrir nada: reporta TODAS las rutas y ningún valor.
        var cumple = true;
        try
        {
            cumple = o.Validation?.Validator?.Complies(evento, p.Operation, reading: false) ?? true;
        }
        catch (Exception e) when (e is SchemaValidationException or SchemaNotFoundException)
        {
            _bus.Metrics.RpcClientRequest(p.Operation, RpcClientOutcome.InvalidSchema);
            throw;
        }

        // El sobre se construye UNA vez: `id`, `time` y bytes son los mismos en todos los intentos.
        byte[] bytes;
        try
        {
            bytes = Encode(evento, "petición", p.Operation);
        }
        catch (RpcMessageTooLargeException)
        {
            _bus.Metrics.RpcClientRequest(p.Operation, RpcClientOutcome.Permanent);
            throw;
        }

        return new Prepared(p.Operation, "rpc." + p.Operation, bytes, evento, replyUri, timeoutMs, options.Retries) { SchemaWarned = !cumple };
    }

    /// <summary>
    /// Un intento: publica por core NATS con el inbox privado y espera, lo primero que ocurra: <c>no responders</c> →
    /// <c>RPC_UNAVAILABLE</c>; un <c>-ERR Permissions Violation</c> → <c>PERMISSION_DENIED</c>; una respuesta → se comprueba; el timeout →
    /// <c>RPC_TIMEOUT</c>.
    /// </summary>
    private async Task<JsonElement> AttemptAsync(Prepared p, CancellationToken ct)
    {
        var o = _bus.Options;

        // El `-ERR` se compite con la respuesta: NATS.Net no entrega la denegación en la propia petición (solo la escribe en su logger,
        // A-210), y quien llama solo vería un timeout; un permiso que falta se vería como `RPC_TIMEOUT` (RETRYABLE) y el handler que llama
        // reintentaría 51 minutos algo que nunca va a funcionar (§7.1).
        NatsMsg<byte[]> respuesta;
        try
        {
            respuesta = await _bus.GuardAsync(
                new[] { p.Subject },
                token => _bus.Connection.RequestAsync<byte[], byte[]>(
                    p.Subject,
                    p.Bytes,
                    replyOpts: new NatsSubOpts { Timeout = TimeSpan.FromMilliseconds(p.TimeoutMs) },
                    cancellationToken: token).AsTask(),
                $"llamar a la operación \"{p.Operation}\"",
                ct).ConfigureAwait(false);
        }
        catch (NatsNoRespondersException e)
        {
            throw new RpcUnavailableException(p.Operation, e);
        }
        catch (NatsNoReplyException e)
        {
            throw new RpcTimeoutException(p.Operation, p.TimeoutMs, e);
        }
        catch (OperationCanceledException e) when (!ct.IsCancellationRequested)
        {
            // No la pidió quien llama: la espera se agotó por otro camino de la librería.
            throw new RpcTimeoutException(p.Operation, p.TimeoutMs, e);
        }

        // 3. ¿Es la respuesta a ESTA petición? (§4.3) Si no, `RPC_INVALID_REPLY`.
        var (evento, esError) = CheckReply(p.Operation, p.Event, respuesta.Data ?? Array.Empty<byte>());

        // Con la firma en `require`: verificar. Es un fallo PERMANENT: reintentar da lo mismo.
        try
        {
            o.Verifier?.Check(evento); // `warn` registra el fallo y sigue; `require` lanza
        }
        catch (ClassifiedException e)
        {
            throw new RpcPermanentException(
                p.Operation,
                e.FluxCode,
                $"la respuesta a \"{p.Operation}\" no pasó la verificación de su firma ({e.FluxCode}): {e.Message}. Con la firma en `require`, " +
                "quien llama verifica la respuesta y los errores (11-request-reply.md §7.4).");
        }

        // 4. Un error: RetryableError o PermanentError según su `class`, con su `code`.
        if (esError)
        {
            var d = evento.Data;
            var code = d.GetProperty("code").GetString()!;
            var mensaje = d.GetProperty("message").GetString()!;
            if (d.GetProperty("class").GetString() == "retryable")
            {
                int? espera = d.TryGetProperty("retryAfterMs", out var ms) ? (int)Math.Min(ms.GetDouble(), int.MaxValue) : null;
                throw new RpcRetryableException(p.Operation, code, mensaje, espera);
            }

            throw new RpcPermanentException(p.Operation, code, mensaje);
        }

        // 5. Una respuesta: con L3, `data` contra el esquema de la respuesta; se devuelve el `data`.
        // La versión que dice la respuesta si es de esta operación: un MINOR que no se conoce se lee en modo lector.
        var leido = EsDeLaFamilia(evento.DataSchema, p.ReplyUri) ? evento : evento with { DataSchema = p.ReplyUri };
        if (o.Validation?.Validator?.Complies(leido, p.Operation, reading: true) == false)
        {
            p.SchemaWarned = true;
        }

        return evento.Data;
    }

    /// <summary>Las cinco comprobaciones de §4.3. Cualquiera que falle es <c>RPC_INVALID_REPLY</c>.</summary>
    internal static (FluxEvent Evento, bool EsError) CheckReply(string operation, FluxEvent peticion, byte[] bytes)
    {
        RpcInvalidReplyException Invalida(string motivo, Exception? causa = null) =>
            new(operation, motivo, ParecePorAcuseDeStream(bytes), causa);

        // 1. Es un CloudEvent válido (parsea, con las cuatro extensiones y los tipos exactos).
        FluxEvent evento;
        try
        {
            evento = Envelope.ParseEvent(bytes);
        }
        catch (Exception e) when (e is ClassifiedException or EnvelopeException or JsonException)
        {
            var code = e is ClassifiedException c ? c.FluxCode : "MALFORMED_JSON";
            throw Invalida($"no es un CloudEvent válido de flux ({code})", e);
        }

        // 2. Su `type` es el de la respuesta de esa operación, o el del error.
        var esperado = RpcProtocol.ReplyType(operation);
        if (evento.Type != esperado && evento.Type != RpcProtocol.ErrorType)
        {
            throw Invalida(
                $"su `type` es {RpcCita.De(Text.TruncateCodePoints(evento.Type, 100))} y se esperaba {RpcCita.De(esperado)} o " +
                RpcCita.De(RpcProtocol.ErrorType));
        }

        // 3. Su `causationid` es el `id` de la petición.
        if (evento.CausationId != peticion.Id)
        {
            throw Invalida(
                $"su `causationid` no es el `id` de la petición ({peticion.Id}): " +
                (evento.CausationId is { } c3 ? RpcCita.De(Text.TruncateCodePoints(c3, 80)) : "no lo trae"));
        }

        // 4. Su `correlationid` y su `tenantid` son los de la petición. EXCEPCIÓN ÚNICA (§4.3.4): el error de una petición que quien responde no
        // pudo leer (§5.2) no tiene nada que heredar y lleva `correlationid` propio y `tenantid: system`; a quien llama le basta la comprobación 3
        // para atribuirlo y ver el código del sobre (`INVALID_RPC_CALL`, `MALFORMED_JSON`…) en vez de `RPC_INVALID_REPLY`.
        var esError = evento.Type == RpcProtocol.ErrorType;
        if (!RpcProtocol.EsErrorDeUnaPeticionIlegible(evento, esError))
        {
            if (evento.CorrelationId != peticion.CorrelationId)
            {
                throw Invalida("su `correlationid` no es el de la petición: una respuesta hereda el de la petición");
            }

            if (evento.TenantId != peticion.TenantId)
            {
                throw Invalida("su `tenantid` no es el de la petición: una respuesta hereda el de la petición, sin modificar");
            }
        }

        // 5. Si es un error, su `data` cumple el esquema del error.
        if (esError && RpcProtocol.ErrorDataProblem(evento.Data) is { } problema)
        {
            throw Invalida($"el error no cumple su esquema ({problema})");
        }

        return (evento, esError);
    }

    /// <summary>El cuerpo, ¿parece el acuse de un stream de JetStream (<c>{"stream":…,"seq":…}</c>)?</summary>
    private static bool ParecePorAcuseDeStream(byte[] bytes)
    {
        try
        {
            using var doc = JsonDocument.Parse(bytes);
            return doc.RootElement.ValueKind == JsonValueKind.Object &&
                   doc.RootElement.TryGetProperty("stream", out var s) && s.ValueKind == JsonValueKind.String &&
                   doc.RootElement.TryGetProperty("seq", out var q) && q.ValueKind == JsonValueKind.Number;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static RpcClientOutcome? OutcomeOf(Exception e) =>
        e switch
        {
            RpcUnavailableException => RpcClientOutcome.Unavailable,
            RpcTimeoutException => RpcClientOutcome.Timeout,
            RpcInvalidReplyException => RpcClientOutcome.InvalidReply,
            SchemaValidationException or SchemaNotFoundException => RpcClientOutcome.InvalidSchema,
            RpcRetryableException => RpcClientOutcome.Retryable,
            // `permanent`: un error permanente de quien responde, `PERMISSION_DENIED`, `STALE_REQUEST`, `RPC_MESSAGE_TOO_LARGE` y un fallo de firma.
            RpcPermanentException or PermissionDeniedException or RpcMessageTooLargeException => RpcClientOutcome.Permanent,
            // Un fallo de transporte lo cuenta la conexión; INVALID_RPC_CALL no se cuenta: es de programación.
            _ => null,
        };

    // ─── responder ───────────────────────────────────────────────────────────

    /// <summary>
    /// Atiende una operación: <b>una suscripción al subject EXACTO</b> (<c>rpc.&lt;operación&gt;</c>, nunca <c>rpc.&lt;dominio&gt;.&gt;</c>: con el
    /// comodín, una operación que el servicio no atiende recibe interés y quien llama espera su timeout en vez de <c>no responders</c>, A-64) con
    /// el <b>nombre del servicio como grupo de cola</b>: dos instancias se reparten las peticiones (A-58).
    /// </summary>
    /// <remarks>
    /// Un dueño sin permiso de suscripción parece un servicio CAÍDO (<c>no responders</c>, A-73): <c>RespondAsync</c> <b>falla</b> con
    /// <c>PERMISSION_DENIED</c>, nombrando el subject, en vez de arrancar mudo.
    /// </remarks>
    /// <exception cref="PermissionDeniedException">El broker denegó la suscripción.</exception>
    /// <exception cref="InvalidRpcCallException">La operación está mal formada, o ya hay un <c>RespondAsync</c> de ella en este servicio.</exception>
    public async Task<IRpcResponder> RespondAsync(
        string operation,
        RpcHandler handler,
        RpcRespondOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(handler);
        options ??= new RpcRespondOptions();
        var o = _bus.Options;
        var p = RpcProtocol.ParseOperation(operation);
        if (options.MaxConcurrent < 1)
        {
            throw new InvalidRpcCallException("`MaxConcurrent` debe ser un entero ≥ 1 (256 por defecto).");
        }

        var classification = options.Classification is { } c ? RpcProtocol.AssertClassification(c) : (DataClassification?)null;
        var requestUri = SchemaFor(p.Operation, reply: false);
        var replyUri = SchemaFor(p.Operation, reply: true);

        // En modo estricto una operación sin esquema es un fallo de configuración: se dice al arrancar, no en cada petición.
        if (o.Validation is { Mode: ValidationMode.Strict, Bundle: { } bundle })
        {
            foreach (var uri in new[] { requestUri, replyUri })
            {
                if (!bundle.Schemas.ContainsKey(uri))
                {
                    throw new SchemaNotFoundException(p.Operation, uri);
                }
            }
        }

        var subject = "rpc." + p.Operation;
        var r = new Responder(this, p.Operation, subject, handler, classification, requestUri, replyUri, options.MaxConcurrent);
        if (!_responders.TryAdd(p.Operation, r))
        {
            throw new InvalidRpcCallException(
                $"ya hay un `RespondAsync` de \"{p.Operation}\" en este servicio. Dos suscripciones del mismo grupo de cola en una conexión se " +
                "repartirían las peticiones entre dos handlers: registra la operación una vez, o para el responder anterior.");
        }

        try
        {
            // Una suscripción denegada NO lanza al suscribirse: el `-ERR` llega por la conexión (A-8f, A-73, A-210). `PingAsync` es un PING/PONG y el
            // protocolo es ordenado: el `-ERR` llega antes que el PONG, y para entonces ya está en el logger de la librería.
            using var watch = _bus.Denials.StartWatch(d => d.Action == DeniedAction.Subscribe && d.Subject == subject);
            r.Sub = await _bus.Connection.SubscribeCoreAsync<byte[]>(
                subject,
                queueGroup: o.Service,
                opts: new NatsSubOpts { ChannelOpts = new NatsSubChannelOpts { Capacity = ChannelCapacity } },
                cancellationToken: cancellationToken).ConfigureAwait(false);
            await _bus.Connection.PingAsync(cancellationToken).ConfigureAwait(false);
            if (watch.Denied.IsCompleted)
            {
                await r.Sub.DisposeAsync().ConfigureAwait(false);
                throw new PermissionDeniedException(
                    o.Service,
                    DeniedOperation.Subscribe,
                    subject,
                    $"atender la operación \"{p.Operation}\"");
            }
        }
        catch
        {
            _responders.TryRemove(p.Operation, out _);
            throw;
        }

        r.Start();
        _bus.Track(r, () => r.StopAsync());
        return r;
    }

    /// <summary>Como <see cref="RespondAsync(string, RpcHandler, RpcRespondOptions?, CancellationToken)"/>, con tipos: la petición se deserializa y la respuesta se serializa.</summary>
    public Task<IRpcResponder> RespondAsync<TRequest, TResponse>(
        string operation,
        Func<TRequest, RpcContext, CancellationToken, Task<TResponse>> handler,
        RpcRespondOptions? options = null,
        CancellationToken cancellationToken = default)
        where TResponse : notnull
    {
        ArgumentNullException.ThrowIfNull(handler);
        return RespondAsync(
            operation,
            async (data, ctx, ct) =>
            {
                var peticion = data.Deserialize<TRequest>(Envelope.JsonOptions);
                return await handler(peticion!, ctx, ct).ConfigureAwait(false);
            },
            options,
            cancellationToken);
    }

    /// <summary>
    /// La cola de una suscripción tiene un límite y, llena, <b>descarta sin error</b> (A-92): se sube de los 1024 por defecto de la librería
    /// a 65 536, el mismo orden que <c>async-nats</c>, y se avisa del primer descarte.
    /// </summary>
    internal const int ChannelCapacity = 65_536;

    private ValueTask OnMessageDropped(object? sender, NatsMessageDroppedEventArgs e)
    {
        if (!e.Subject.StartsWith("rpc.", StringComparison.Ordinal))
        {
            return ValueTask.CompletedTask;
        }

        // Una línea cada 10 s como mucho: un responder saturado descartaría miles por segundo.
        var ahora = Environment.TickCount64;
        var ultimo = Interlocked.Read(ref _lastDropLog);
        if (ahora - ultimo > 10_000 && Interlocked.CompareExchange(ref _lastDropLog, ahora, ultimo) == ultimo)
        {
            _bus.Options.Logger?.Error(
                $"[flux] la cola de \"{e.Subject}\" está llena y la librería DESCARTA peticiones sin error: quien " +
                "llama verá RPC_TIMEOUT. Core NATS no tiene contrapresión: reparte la carga entre más instancias o sube `MaxConcurrent` " +
                "(11-request-reply.md §13, A-92).");
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>Para todos los responders: lo que hace <c>FluxBus.DisposeAsync</c> ANTES de cerrar la conexión.</summary>
    internal Task StopAllAsync(TimeSpan? timeout = null) =>
        Task.WhenAll(_responders.Values.ToList().Select(r => r.StopAsync(timeout)));

    private void Forget(Responder r)
    {
        _responders.TryRemove(new KeyValuePair<string, Responder>(r.Operation, r));
        _bus.Untrack(r);
    }

    // ─── el responder ────────────────────────────────────────────────────────

    private sealed class Responder : IRpcResponder
    {
        private readonly RpcClient _client;
        private readonly RpcHandler _handler;
        private readonly SemaphoreSlim _slots;
        private readonly ConcurrentDictionary<long, Task> _inFlight = new();
        private readonly CancellationTokenSource _cts = new();
        private long _seq;
        private Task _pump = Task.CompletedTask;
        private Task? _stopping;

        public Responder(
            RpcClient client,
            string operation,
            string subject,
            RpcHandler handler,
            DataClassification? classification,
            string requestUri,
            string replyUri,
            int maxConcurrent)
        {
            _client = client;
            Operation = operation;
            Subject = subject;
            _handler = handler;
            Classification = classification;
            RequestUri = requestUri;
            ReplyUri = replyUri;
            _slots = new SemaphoreSlim(maxConcurrent, maxConcurrent);
        }

        public string Operation { get; }

        public string Subject { get; }

        public RpcHandler Handler => _handler;

        public DataClassification? Classification { get; }

        public string RequestUri { get; }

        public string ReplyUri { get; }

        public INatsSub<byte[]> Sub { get; set; } = null!;

        public void Start() => _pump = Task.Run(PumpAsync);

        /// <summary>
        /// Recibe de la suscripción y lanza handlers hasta <c>MaxConcurrent</c>; el exceso espera en la cola de la propia suscripción. Termina
        /// cuando la suscripción se da de baja (<see cref="StopAsync"/>) o se cierra la conexión.
        /// </summary>
        private async Task PumpAsync()
        {
            try
            {
                await foreach (var m in Sub.Msgs.ReadAllAsync().ConfigureAwait(false))
                {
                    await _slots.WaitAsync().ConfigureAwait(false);
                    var id = Interlocked.Increment(ref _seq);
                    var hecho = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _inFlight[id] = hecho.Task;
                    var mensaje = m;
                    _ = Task.Run(async () =>
                    {
                        try
                        {
                            await _client.ServeAsync(this, mensaje, _cts.Token).ConfigureAwait(false);
                        }
                        finally
                        {
                            _inFlight.TryRemove(id, out _);
                            _slots.Release();
                            hecho.TrySetResult();
                        }
                    });
                }
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                _client._bus.Options.Logger?.Error(
                    $"[flux] la suscripción de \"{Operation}\" terminó con un error: {e.Message}");
            }

            // Pase lo que pase, una operación que ya no escucha deja de figurar como atendida.
            _client.Forget(this);
        }

        /// <summary>La parada ordenada de §5.5: dejar de escuchar → esperar a lo que está en vuelo (con tope) → el llamante cierra.</summary>
        public Task StopAsync(TimeSpan? timeout = null) => _stopping ??= StopCoreAsync(timeout ?? TimeSpan.FromMilliseconds(RpcProtocol.StopTimeoutMs));

        private async Task StopCoreAsync(TimeSpan timeout)
        {
            _client._responders.TryRemove(new KeyValuePair<string, Responder>(Operation, this));

            // 1. Dejar de escuchar: UNSUB, y un PING/PONG que espera a lo que ya viaja (el protocolo es ordenado: lo que el servidor ya envió
            // llega antes que el PONG). Las peticiones nuevas dan `no responders` al instante; una baja que descartase lo que aún llega la
            // perdería (A-62). La librería vacía el canal de la suscripción antes de terminar el bucle: lo que ya llegó se atiende.
            try
            {
                await Sub.UnsubscribeAsync().ConfigureAwait(false);

                // Sin conexión no hay nada en camino, y el PING esperaría a que volviera: cerrar DEBE terminar (03-delivery.md §2.5).
                if (_client._bus.Connected)
                {
                    using var plazo = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                    await _client._bus.Connection.PingAsync(plazo.Token).ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
                // ya cerrada (la conexión se cerró, o el broker la denegó): no hay nada que dejar de escuchar
            }

            // 2. Esperar a los handlers en vuelo, con un tope: una petición más lenta ya la dio por perdida quien llamó. Un margen breve cubre la
            // propagación asíncrona del interés en un cluster (A-70).
            var terminado = Task.Run(async () =>
            {
                try
                {
                    await _pump.ConfigureAwait(false);
                }
                catch (Exception)
                {
                }

                while (!_inFlight.IsEmpty)
                {
                    await Task.WhenAll(_inFlight.Values).ConfigureAwait(false);
                }

                await Task.Delay(RpcProtocol.StopMarginMs).ConfigureAwait(false);
            });
            var primero = await Task.WhenAny(terminado, Task.Delay(timeout)).ConfigureAwait(false);
            if (!ReferenceEquals(primero, terminado))
            {
                _client._bus.Options.Logger?.Warn(
                    $"[flux] \"{Operation}\": {_inFlight.Count} handler(s) siguen en vuelo tras {(int)timeout.TotalMilliseconds} ms; se deja de esperar. " +
                    "Una petición más lenta que el timeout máximo (25 s) ya la dio por perdida quien llamó.");
                await _cts.CancelAsync().ConfigureAwait(false);
            }

            _client.Forget(this);
            try
            {
                await Sub.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        public async ValueTask DisposeAsync() => await StopAsync().ConfigureAwait(false);
    }

    // ─── atender una petición ────────────────────────────────────────────────

    /// <summary>Un mensaje de la suscripción. NUNCA lanza: lo que falle aquí va al log, y el bucle sigue.</summary>
    private async Task ServeAsync(Responder r, NatsMsg<byte[]> m, CancellationToken ct)
    {
        var inicio = Stopwatch.GetTimestamp();
        RpcServerOutcome? outcome = null;
        try
        {
            outcome = await HandleAsync(r, m, ct).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            _bus.Options.Logger?.Error(
                $"[flux] fallo inesperado atendiendo \"{r.Operation}\": {e.Message}. Quien llamó verá un timeout.");
        }

        if (outcome is { } o)
        {
            _bus.Metrics.RpcServerRequest(r.Operation, o);
            _bus.Metrics.RpcDuration(r.Operation, "server", Stopwatch.GetElapsedTime(inicio).TotalSeconds);
        }
    }

    /// <summary>Los pasos de §5.1. Devuelve el <c>outcome</c> de la petición.</summary>
    private async Task<RpcServerOutcome> HandleAsync(Responder r, NatsMsg<byte[]> m, CancellationToken ct)
    {
        var o = _bus.Options;
        var op = r.Operation;
        var reply = m.ReplyTo;
        var bytes = m.Data ?? Array.Empty<byte>();

        // 2. Sin subject de respuesta no se atiende: nadie espera el resultado de una orden (`nats pub` a mano).
        if (string.IsNullOrEmpty(reply))
        {
            Poison(
                op,
                new PoisonException("la petición no trae subject de respuesta", "NO_REPLY_SUBJECT"),
                $"llegó una petición a \"{op}\" SIN subject de respuesta (¿un `nats pub` a mano?): no se atiende, porque nadie espera el resultado " +
                "de una orden y ejecutarla a ciegas la aplicaría sin que nadie lo sepa (11-request-reply.md §5.1).");
            return RpcServerOutcome.Poison;
        }

        // 3. Interpretar el sobre. Falla → un error `permanent` con el código del sobre. Sin sobre no hay nada que heredar.
        FluxEvent evento;
        try
        {
            evento = Envelope.ParseEvent(bytes);
        }
        catch (Exception e) when (e is ClassifiedException or EnvelopeException or JsonException)
        {
            var code = e is ClassifiedException c ? c.FluxCode : "MALFORMED_JSON";
            Poison(
                op,
                e as PoisonException ?? new PoisonException(e.Message, code, e),
                $"una petición a \"{op}\" no es un CloudEvent válido ({code}): se contesta con un error permanent.");
            await SendErrorAsync(
                reply, r, null, IdLegible(bytes), "permanent", code,
                $"la petición no es un CloudEvent válido de flux ({code}): se espera JSON con specversion, id, source, type, time, datacontenttype, " +
                "dataschema y data, más las cuatro extensiones obligatorias (correlationid, tenantid, producerversion, dataclassification) con " +
                "tipos exactos (01-envelope.md §3.1)").ConfigureAwait(false);
            return RpcServerOutcome.Poison;
        }

        // 4. `type` = el de la petición de ESTA operación.
        var tipo = RpcProtocol.RequestType(op);
        if (evento.Type != tipo)
        {
            Poison(
                op,
                new PoisonException($"type inesperado en una petición a \"{op}\"", "INVALID_RPC_CALL"),
                $"una petición a \"{op}\" trae `type` {RpcCita.De(Text.TruncateCodePoints(evento.Type, 100))} y se esperaba {RpcCita.De(tipo)}: se " +
                "contesta con INVALID_RPC_CALL.");
            await SendErrorAsync(
                reply, r, evento, null, "permanent", "INVALID_RPC_CALL",
                $"la petición llegó al subject de \"{op}\" con `type` {RpcCita.De(Text.TruncateCodePoints(evento.Type, 100))}, y el de la petición de esta " +
                $"operación es {RpcCita.De(tipo)}. Quien llama debe construirla con el SDK (11-request-reply.md §5.2)").ConfigureAwait(false);
            return RpcServerOutcome.Poison;
        }

        // 5. Con la firma en `require`: verificar, y la ventana de 300 s.
        try
        {
            o.Verifier?.Check(evento); // `warn` registra el fallo y sigue; `require` lanza
        }
        catch (ClassifiedException e)
        {
            o.Logger?.Error($"[flux] la petición a \"{op}\" ({evento.Id}) no pasó la verificación de su firma ({e.FluxCode}).");
            await SendErrorAsync(
                reply, r, evento, null, "permanent", e.FluxCode,
                $"la petición a \"{op}\" no pasó la verificación de su firma ({e.FluxCode}): con la firma en `require`, quien responde exige una " +
                "petición firmada con una clave que conozca (07-signing.md §7)").ConfigureAwait(false);
            return RpcServerOutcome.InvalidSignature;
        }

        if (o.Verifier is IVerificationModeProvider { Mode: VerificationMode.Require })
        {
            var ahora = Clock();
            var t = CanonicalTime.Normalize(evento.Time) is { } canonico ? Envelope.ParseTime(canonico) : (DateTimeOffset?)null;
            if (t is null || Math.Abs((ahora - t.Value).TotalSeconds) > RpcProtocol.StaleWindowSeconds)
            {
                var stale = new StaleRequestException(evento.Time, RpcProtocol.StaleWindowSeconds, Envelope.FormatTime(ahora));
                o.Logger?.Error(
                    $"[flux] STALE_REQUEST en \"{op}\" ({evento.Id}): `time` fuera de la ventana de {RpcProtocol.StaleWindowSeconds} s.");
                await SendErrorAsync(reply, r, evento, null, "permanent", "STALE_REQUEST", stale.Message).ConfigureAwait(false);
                return RpcServerOutcome.StaleRequest;
            }
        }

        // 6. Con L3: `data` contra el esquema de la petición. Falla → error `permanent` INVALID_SCHEMA con TODAS las rutas.
        var validador = o.Validation?.Validator;
        var cumple = true;
        if (validador is not null)
        {
            try
            {
                cumple = validador.Complies(evento with { DataSchema = r.RequestUri }, op, reading: false);
            }
            catch (Exception e) when (e is SchemaValidationException or SchemaNotFoundException)
            {
                var mensaje = e is SchemaValidationException sv
                    ? $"la petición no cumple {sv.DataSchema}: {string.Join(", ", sv.Errors)}"
                    : $"no hay esquema de la petición de \"{op}\" ({r.RequestUri}) en el bundle de quien responde";
                await SendErrorAsync(reply, r, evento, null, "permanent", ((ClassifiedException)e).FluxCode, mensaje).ConfigureAwait(false);
                return RpcServerOutcome.InvalidSchema;
            }
        }

        // 7. Invocar el handler con (data, ctx). Una llamada hecha desde él continúa la cadena.
        var ctx = new RpcContext(op, evento, evento.Id, evento.CorrelationId!, evento.TenantId!, evento.AggregateId, evento.Time);
        object? resultado;
        try
        {
            using (FluxContext.Push(FluxContext.FromEvent(evento)))
            {
                resultado = await r.Handler(evento.Data, ctx, ct).ConfigureAwait(false);
            }
        }
        catch (Exception e) when (e is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            var (clase, code, mensaje, espera) = ErrorOf(op, evento, e);
            await SendErrorAsync(reply, r, evento, null, clase, code, mensaje, espera).ConfigureAwait(false);
            return clase == "retryable" ? RpcServerOutcome.Retryable : RpcServerOutcome.Permanent;
        }

        // 8. Su resultado es un objeto. Con L3: contra el esquema de la respuesta.
        JsonElement dataRespuesta;
        try
        {
            dataRespuesta = resultado is null ? default : ToElement(resultado);
        }
        catch (Exception e) when (e is JsonException or NotSupportedException)
        {
            dataRespuesta = default;
        }

        if (dataRespuesta.ValueKind != JsonValueKind.Object)
        {
            var que = resultado is null ? "null" : dataRespuesta.ValueKind == JsonValueKind.Array ? "un array" : resultado.GetType().Name;
            await SendErrorAsync(
                reply, r, evento, null, "permanent", "INVALID_SCHEMA",
                $"la respuesta no es un objeto: el handler de \"{op}\" devolvió {que}. El fallo es de quien responde: la respuesta es un objeto " +
                "JSON en la raíz (01-envelope.md §4)").ConfigureAwait(false);
            return RpcServerOutcome.InvalidSchema;
        }

        if (validador is not null)
        {
            // El validador mira `dataschema` y `data` y nada más: se le da la respuesta con el esquema de ESTA operación.
            try
            {
                cumple &= validador.Complies(evento with { DataSchema = r.ReplyUri, Data = dataRespuesta }, op, reading: false);
            }
            catch (Exception e) when (e is SchemaValidationException or SchemaNotFoundException)
            {
                var mensaje = e is SchemaValidationException sv
                    ? $"la respuesta no cumple {sv.DataSchema}: {string.Join(", ", sv.Errors)}. El fallo es de quien responde, no de quien llama"
                    : $"no hay esquema de la respuesta de \"{op}\" ({r.ReplyUri}) en el bundle de quien responde";
                await SendErrorAsync(reply, r, evento, null, "permanent", ((ClassifiedException)e).FluxCode, mensaje).ConfigureAwait(false);
                return RpcServerOutcome.InvalidSchema;
            }
        }

        // 9. Construir la respuesta (§3.2), firmarla si procede, comprobar el tamaño y publicarla al `reply` de la petición.
        var respuesta = RpcProtocol.BuildReply(new RpcProtocol.ReplyInput
        {
            Request = RefOf(op, evento),
            Id = Protocol.NewEventId().ToString(),
            Source = _bus.Source,
            Time = Envelope.FormatTime(Clock()),
            ProducerVersion = o.Version,
            Classification = r.Classification ?? o.Classification ?? DataClassification.Internal,
            Data = dataRespuesta,
            DataSchema = r.ReplyUri,
            TraceParent = _bus.CurrentTraceparent() ?? evento.TraceParent,
        });
        byte[] salida;
        try
        {
            salida = Encode(respuesta, "respuesta", op);
        }
        catch (RpcMessageTooLargeException e)
        {
            // Si la respuesta no cabe, la librería lanza EN QUIEN RESPONDE y quien llama solo ve un timeout (A-65): se contesta con un error.
            o.Logger?.Error($"[flux] la respuesta de \"{op}\" a la petición {evento.Id} no cabe: {e.Message}");
            await SendErrorAsync(reply, r, evento, null, "permanent", "RPC_MESSAGE_TOO_LARGE", e.Message).ConfigureAwait(false);
            return RpcServerOutcome.Permanent;
        }

        await PublishReplyAsync(reply, salida, op).ConfigureAwait(false);
        return cumple ? RpcServerOutcome.Ok : RpcServerOutcome.InvalidSchema;
    }

    private static RpcProtocol.RequestRef RefOf(string operation, FluxEvent e) =>
        new(operation, e.Id, e.CorrelationId!, e.TenantId!, e.AggregateId, e.PartitionKey);

    /// <summary>
    /// El <c>id</c> de un mensaje que no se pudo leer como CloudEvent, <b>solo si es una cadena válida</b> (§5.2): no vacía, de 128 caracteres como
    /// máximo (puntos de código) y sin caracteres de control (U+0000–U+001F ni U+007F–U+009F). Es lo que el error cita como <c>causationid</c>.
    /// </summary>
    private static string? IdLegible(byte[] bytes)
    {
        try
        {
            using var doc = JsonDocument.Parse(bytes);
            if (doc.RootElement.ValueKind == JsonValueKind.Object &&
                doc.RootElement.TryGetProperty("id", out var v) &&
                v.ValueKind == JsonValueKind.String &&
                v.GetString() is { Length: >= 1 } id &&
                Text.CodePointLength(id) <= 128 &&
                !id.Any(char.IsControl))
            {
                return id;
            }
        }
        catch (JsonException)
        {
        }

        return null;
    }

    private static bool CodigoValido(string? c) =>
        c is { Length: > 0 and <= 64 } && RpcProtocol.ErrorDataProblem(
            JsonSerializer.SerializeToElement(new Dictionary<string, object> { ["class"] = "permanent", ["code"] = c, ["message"] = "x" })) is null;

    /// <summary>
    /// Un error del handler → el <c>data</c> de <c>com.flux.rpc.error.v1</c> (§5.3):
    /// <list type="bullet">
    /// <item>una excepción de la aplicación (<see cref="RetryableException"/>, <see cref="PermanentException"/>, <see cref="PoisonException"/>, o el error de una llamada anidada) → su clase, SU <c>code</c> y SU mensaje;</item>
    /// <item>una que el clasificador RECONOCE (un 503, <c>ECONNRESET</c>) → su clase y el código del clasificador, con un mensaje GENÉRICO;</item>
    /// <item>una DESCONOCIDA → <c>permanent</c>, <c>UNKNOWN</c>, «error interno del servicio». Su texto va al log, con el <c>id</c> de la petición.</item>
    /// </list>
    /// Lo desconocido es <c>permanent</c> y no «retryable acotado»: el presupuesto de 04-errors.md §2.1 se cuenta por entregas de un consumidor, y
    /// una llamada no tiene número de entrega. <c>poison</c> no viaja.
    /// </summary>
    private (string Clase, string Code, string Mensaje, int? RetryAfterMs) ErrorOf(string op, FluxEvent evento, Exception e)
    {
        var o = _bus.Options;
        var reservado = evento.DataClassification is DataClassification.Confidential or DataClassification.Restricted;

        string Mensaje(string m, string porDefecto) =>
            Text.TruncateCodePoints(string.IsNullOrWhiteSpace(m) ? porDefecto : m, 1000);

        if (e is RetryableException or PermanentException or PoisonException or RpcRetryableException or RpcPermanentException)
        {
            var c = (ClassifiedException)e;
            var clase = c.FluxClass == ErrorClass.Retryable ? "retryable" : "permanent";
            // §5.3: sin código propio, `RETRYABLE` o `PERMANENT`. Un `PoisonException` es `permanent` (`poison` no viaja).
            var porDefecto = clase == "retryable" ? "RETRYABLE" : "PERMANENT";
            var code = porDefecto;
            if (!string.IsNullOrEmpty(c.Code))
            {
                if (CodigoValido(c.Code))
                {
                    code = c.Code;
                }
                else
                {
                    o.Logger?.Warn(
                        $"[flux] el handler de \"{op}\" lanzó un error con el código {RpcCita.De(Text.TruncateCodePoints(c.Code, 70))}, que no cumple " +
                        $"^[A-Z][A-Z0-9]*(_[A-Z0-9]+)*$ (04-errors.md §7): se responde con {porDefecto}. Petición {evento.Id}.");
                }
            }

            int? espera = clase == "retryable" && e is IRetryAfterError { RetryAfter: { } t } && t >= TimeSpan.Zero
                ? (int)Math.Min(t.TotalMilliseconds, int.MaxValue)
                : null;
            return (clase, code, Mensaje(c.Message, RpcProtocol.DefaultErrorMessage), espera);
        }

        var c2 = _bus.Classifier.Classify(e);
        if (c2.Code != "UNKNOWN")
        {
            var clase = c2.Class == ErrorClass.Retryable ? "retryable" : "permanent";
            o.Logger?.Error(
                $"[flux] el handler de \"{op}\" falló con {c2.Code} ({clase}) en la petición {evento.Id}" + (reservado ? string.Empty : ": " + e.Message));
            return (
                clase,
                CodigoValido(c2.Code) ? c2.Code : clase == "retryable" ? "RETRYABLE" : "PERMANENT",
                clase == "retryable" ? "dependencia no disponible" : "una dependencia rechazó la operación",
                clase == "retryable" && c2.RetryAfter is { } t2 && t2 >= TimeSpan.Zero ? (int)Math.Min(t2.TotalMilliseconds, int.MaxValue) : null);
        }

        // DESCONOCIDO. La política configurable de 04-errors.md §2.1 se aplica así: `permanent` y `retryable-bounded` dan `permanent`;
        // `retryable` da `retryable`. El texto de la excepción puede llevar valores de `data`, rutas del servidor o datos personales.
        var claseUnk = c2.Class == ErrorClass.Retryable && c2.MaxAttempts <= 0 ? "retryable" : "permanent";
        o.Logger?.Error(
            $"[flux] el handler de \"{op}\" lanzó un error sin clasificar en la petición {evento.Id}: " +
            (reservado ? e.GetType().Name : $"{e.GetType().Name}: {e.Message}") +
            (reservado ? " (el mensaje se omite: la petición es confidential o restricted)" : string.Empty) +
            $". Quien llamó recibió `{claseUnk}` UNKNOWN con un mensaje genérico.");
        return (claseUnk, "UNKNOWN", "error interno del servicio", null);
    }

    /// <summary>
    /// Contesta con un error <c>com.flux.rpc.error.v1</c>, <b>siempre</b>: callar dejaría a quien llama esperando su timeout para un fallo que no se
    /// arregla esperando (§5.2). <paramref name="request"/> es el sobre de la petición, o <see langword="null"/> si no se pudo leer: entonces no hay
    /// <c>correlationid</c> ni <c>tenantid</c> que heredar, y el error lleva <c>correlationid</c> = su propio <c>id</c>, <c>tenantid</c> = <c>system</c> y
    /// <c>causationid</c> = el <c>id</c> de la petición solo si es una cadena válida (§5.2).
    /// </summary>
    private async Task SendErrorAsync(
        string replySubject,
        Responder r,
        FluxEvent? request,
        string? idDeLaPeticion,
        string clase,
        string code,
        string mensaje,
        int? retryAfterMs = null)
    {
        var o = _bus.Options;
        var op = r.Operation;
        var id = Protocol.NewEventId().ToString();
        var d = new Dictionary<string, object>(StringComparer.Ordinal)
        {
            ["class"] = clase,
            ["code"] = code,
            ["message"] = Text.TruncateCodePoints(string.IsNullOrWhiteSpace(mensaje) ? RpcProtocol.DefaultErrorMessage : mensaje, 1000),
        };
        if (retryAfterMs is { } espera)
        {
            d["retryAfterMs"] = (long)espera;
        }

        // Sin sobre que leer no hay nada que heredar (§5.2): `correlationid` propio, `system`, y el `id` de la petición solo si es válido.
        var referencia = request is not null
            ? RefOf(op, request)
            : new RpcProtocol.RequestRef(op, idDeLaPeticion ?? id, id, "system");
        FluxEvent evento;
        try
        {
            evento = RpcProtocol.BuildError(new RpcProtocol.ErrorInput
            {
                Request = referencia,
                Id = id,
                Source = _bus.Source,
                Time = Envelope.FormatTime(Clock()),
                ProducerVersion = o.Version,
                Error = JsonSerializer.SerializeToElement(d, Envelope.JsonOptions),
                TraceParent = request is not null ? _bus.CurrentTraceparent() ?? request.TraceParent : null,
            });
        }
        catch (InvalidRpcCallException e)
        {
            o.Logger?.Error($"[flux] no se pudo construir el error de \"{op}\": {e.Message}");
            return;
        }

        if (request is null && idDeLaPeticion is null)
        {
            evento = evento with { CausationId = null };
        }

        byte[] bytes;
        try
        {
            bytes = Encode(evento, "respuesta", op);
        }
        catch (RpcMessageTooLargeException e)
        {
            o.Logger?.Error($"[flux] no se pudo contestar con un error a \"{op}\": {e.Message}");
            return;
        }

        await PublishReplyAsync(replySubject, bytes, op).ConfigureAwait(false);
    }

    private async Task PublishReplyAsync(string replySubject, byte[] bytes, string op)
    {
        try
        {
            await _bus.Connection.PublishAsync(replySubject, bytes).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            // La conexión se cerró (o se está drenando) con la petición en la mano: quien llamó verá un timeout.
            _bus.Options.Logger?.Error(
                $"[flux] no se pudo publicar la respuesta de \"{op}\": {e.Message}. Quien llamó verá un timeout.");
        }
    }

    private void Poison(string op, PoisonException error, string log)
    {
        _bus.Options.Logger?.Error($"[flux] POISON en \"{op}\": {log}");
        // `Raw` va vacío a propósito: una petición PUEDE llevar datos personales (11-request-reply.md §3.6).
        _bus.Options.OnPoison?.Invoke(new PoisonInfo("rpc." + op, error, Array.Empty<byte>()));
    }

    // ─── sobre, tamaño, esquema ──────────────────────────────────────────────

    /// <summary>
    /// Los bytes del mensaje, firmado si procede, y su tamaño COMPROBADO antes de publicar: el mínimo entre 1 MiB y el <c>max_payload</c> que
    /// anuncia el broker, <b>las cabeceras incluidas</b> (no usamos ninguna). Si no cabe, <c>RPC_MESSAGE_TOO_LARGE</c>.
    /// </summary>
    private byte[] Encode(FluxEvent evento, string que, string operation)
    {
        var limite = RpcProtocol.EffectiveLimit(_bus.Connection.ServerInfo?.MaxPayload ?? 0);
        var sinFirma = RpcProtocol.Encode(evento);
        RpcProtocol.CheckSize(sinFirma, limite, que, operation);
        var signer = _bus.Options.Signer;
        if (signer is null)
        {
            return sinFirma;
        }

        FluxEvent firmado;
        try
        {
            firmado = signer.Sign(evento);
        }
        catch (EnvelopeException)
        {
            // El firmante serializa con el límite de 1 MiB de los eventos: un mensaje en el borde, con la firma encima, puede pasarse.
            throw new RpcMessageTooLargeException(sinFirma.Length + 200, limite, que, operation);
        }

        var bytes = RpcProtocol.Encode(firmado);
        RpcProtocol.CheckSize(bytes, limite, que, operation);
        return bytes;
    }

    /// <summary>El <c>dataschema</c>: índice <c>rpc</c> del bundle (sin red) o <c>SchemaBaseUrl</c> (<c>&lt;major&gt;.0.0</c>). Nunca por red.</summary>
    private string SchemaFor(string operation, bool reply)
    {
        var o = _bus.Options;
        if (o.Validation?.Bundle?.RpcSchemaUriFor(operation, reply) is { Length: > 0 } delBundle)
        {
            return delBundle;
        }

        // Con L3 activa y un bundle, una operación que NO está en su índice se dice como lo que es —`SCHEMA_NOT_FOUND`, que lanza el validador al
        // no encontrar la URI derivada—, y no como «no hay dataschema»: el bundle ya es la fuente de los esquemas.
        if (string.IsNullOrEmpty(o.SchemaBaseUrl) && o.Validation is { Bundle: not null, Mode: not ValidationMode.Off })
        {
            return RpcProtocol.DataSchema(operation, reply);
        }

        if (string.IsNullOrEmpty(o.SchemaBaseUrl))
        {
            throw new EnvelopeException(
                $"no hay dataschema para la operación \"{operation}\" ({(reply ? "respuesta" : "petición")}). Pasa un bundle con el índice `rpc` en " +
                "Validation.Bundle (ConnectAsync), o fija SchemaBaseUrl para derivar el `<major>.0.0`: ni el nombre de la operación ni nada de lo " +
                "que hay en el sobre permiten adivinar el host de tus esquemas.");
        }

        return RpcProtocol.DataSchema(operation, reply, o.SchemaBaseUrl);
    }

    private static JsonElement ToElement(object data) =>
        data is JsonElement e ? e : JsonSerializer.SerializeToElement(data, Envelope.JsonOptions);
}
