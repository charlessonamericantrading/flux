// Petición/respuesta — la parte PURA: validación, nombres y sobres. Sin red y sin reloj.
// Contrato normativo: specification/11-request-reply.md §2 a §4. Los mismos bytes que Node y Rust (arnés cruzado: `rpc-request`,
// `rpc-reply`, `rpc-error`, `rpc-operation` y `rpc-timeout`).
//
// Todo lo que se puede comprobar sin red se comprueba ANTES, y el primero que falla gana (§4.1, paso 0):
//   RESERVED_DOMAIN → INVALID_RPC_CALL (operación, timeout, `data` objeto) → INVALID_DATACLASSIFICATION → atributos vacíos / `time`.

using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace Flux;

/// <summary>Constantes, validación y constructores del sobre de petición/respuesta.</summary>
public static partial class RpcProtocol
{
    /// <summary>Timeout por defecto de un intento (ms).</summary>
    public const int TimeoutDefaultMs = 5_000;

    /// <summary>Timeout mínimo (ms).</summary>
    public const int TimeoutMinMs = 1;

    /// <summary>
    /// Timeout máximo (ms): por debajo del <c>ack_wait</c> de 30 s, para que una llamada hecha desde un handler de eventos no provoque
    /// su reentrega mientras espera (§4.2).
    /// </summary>
    public const int TimeoutMaxMs = 25_000;

    /// <summary>Ventana de <c>STALE_REQUEST</c> con la firma en <c>require</c> (s), simétrica (§7.4).</summary>
    public const int StaleWindowSeconds = 300;

    /// <summary>Handlers concurrentes por operación: el orden de <c>max_ack_pending</c> (§5.6).</summary>
    public const int MaxConcurrentHandlers = 256;

    /// <summary>Cuánto se espera a los handlers en vuelo al parar (ms): el timeout máximo (§5.5).</summary>
    public const int StopTimeoutMs = TimeoutMaxMs;

    /// <summary>Margen tras dejar de escuchar y antes de cerrar (ms): la propagación del interés en un cluster (A-70).</summary>
    public const int StopMarginMs = 25;

    /// <summary>1 MiB: el techo de un mensaje (01-envelope.md §7). El efectivo es el mínimo con el <c>max_payload</c> del broker.</summary>
    public const int MaxMessageBytes = 1_048_576;

    /// <summary>El <c>type</c> de todo error.</summary>
    public const string ErrorType = "com.flux.rpc.error.v1";

    /// <summary>El <c>dataschema</c> fijo del error: no depende del contrato de la operación.</summary>
    public const string ErrorDataSchema = "https://schemas.internal/system/rpc/error/1.0.0.json";

    /// <summary>La base de los <c>dataschema</c> sin bundle.</summary>
    public const string SchemaBase = "https://schemas.internal";

    /// <summary>Lo que se contesta cuando el handler lanza un mensaje vacío o solo de espacios (§3.3).</summary>
    public const string DefaultErrorMessage = "el servicio rechazó la petición";

    private const int ErrorCodeMax = 64;
    private const int ErrorMessageMax = 1000;

    // `rpc.operation.pattern`: el nombre de la operación —el subject sin `rpc.`— tiene la MISMA forma sintáctica que el subject de un
    // evento. Coincidencia COMPLETA (`\z`, no `$`: en .NET el `$` acepta un `\n` final) y solo `[a-z0-9]` ASCII (ni dígitos de otros
    // alfabetos ni ancho completo).
    [GeneratedRegex(@"^[a-z0-9]+(-[a-z0-9]+)*\.[a-z0-9]+(-[a-z0-9]+)*\.v[1-9][0-9]{0,3}\.[a-z0-9]+(-[a-z0-9]+)*\z", RegexOptions.CultureInvariant)]
    private static partial Regex OperationRegex();

    // `errors.codePattern`.
    [GeneratedRegex(@"^[A-Z][A-Z0-9]*(_[A-Z0-9]+)*\z", RegexOptions.CultureInvariant)]
    private static partial Regex ErrorCodeRegex();

    /// <summary>Una operación válida, descompuesta.</summary>
    /// <param name="Operation"><c>clientes.cliente.v1.calcular-descuento</c>: lo que reciben <c>RequestAsync</c> y <c>RespondAsync</c>.</param>
    /// <param name="Domain">El dominio.</param>
    /// <param name="Aggregate">El agregado.</param>
    /// <param name="Major">La versión mayor.</param>
    /// <param name="Name">El último token, en infinitivo.</param>
    public readonly record struct ParsedOperation(string Operation, string Domain, string Aggregate, int Major, string Name);

    // ─── validación ──────────────────────────────────────────────────────────

    /// <summary>
    /// Valida el nombre de una operación. Primero el dominio reservado (<c>RESERVED_DOMAIN</c>: también <c>rpc.</c> puesto por quien
    /// llama), después la forma (<c>INVALID_RPC_CALL</c>). Siempre antes de tocar la red.
    /// </summary>
    public static ParsedOperation ParseOperation(string? operation)
    {
        if (operation is null)
        {
            throw new InvalidRpcCallException(
                "la operación debe ser una cadena `<dominio>.<agregado>.v<major>.<operacion>`, y llegó null.");
        }

        ReservedDomainException.AssertNot(operation, "operación");
        if (!OperationRegex().IsMatch(operation))
        {
            var n = operation.Split('.').Length;
            var porQue =
                operation != operation.ToLowerInvariant()
                    ? "debe ir todo en minúsculas —NATS distingue mayúsculas, y una errata crea un subject al que nadie está suscrito, sin error—"
                    : operation.IndexOfAny(new[] { '*', '>' }) >= 0
                        ? "no admite comodines (`*`, `>`): el broker los aceptaría, y es una operación concreta la que se llama o se atiende"
                        : n != 4
                            ? $"debe tener exactamente 4 tokens, tiene {n.ToString(CultureInfo.InvariantCulture)}"
                            : "la versión mayor es `v` y un entero de 1 a 4 dígitos sin ceros a la izquierda (`v1`…`v9999`), y cada token va en " +
                              "kebab-case (letras minúsculas, dígitos y guiones)";
            var cita = operation.Length > 90 ? operation[..87] + "…" : operation;
            throw new InvalidRpcCallException(
                $"la operación {JsonSerializer.Serialize(cita)} no es válida: {porQue}. El nombre es " +
                "`<dominio>.<agregado>.v<major>.<operacion>` —el subject sin `rpc.`—, con la operación en infinitivo y kebab-case: " +
                "`clientes.cliente.v1.calcular-descuento` (11-request-reply.md §2.2).");
        }

        var p = operation.Split('.');
        return new ParsedOperation(operation, p[0], p[1], int.Parse(p[2][1..], CultureInfo.InvariantCulture), p[3]);
    }

    /// <summary>El timeout efectivo: <see langword="null"/> → 5000; un entero entre 1 y 25 000; cualquier otro valor es <c>INVALID_RPC_CALL</c> (no se recorta).</summary>
    public static int ResolveTimeout(int? timeoutMs)
    {
        if (timeoutMs is null)
        {
            return TimeoutDefaultMs;
        }

        if (timeoutMs < TimeoutMinMs || timeoutMs > TimeoutMaxMs)
        {
            throw TimeoutFuera(timeoutMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        return timeoutMs.Value;
    }

    /// <summary>
    /// Como <see cref="ResolveTimeout(int?)"/>, sobre un valor JSON cualquiera (el arnés cruzado): <see langword="null"/> de C# es
    /// «ausente»; un <c>null</c> de JSON <b>no</b> lo es y es inválido, igual que una cadena, un booleano, un array, un objeto o un
    /// número que no es un entero.
    /// </summary>
    public static int ResolveTimeout(JsonElement? timeoutMs)
    {
        if (timeoutMs is not { } v)
        {
            return TimeoutDefaultMs;
        }

        if (v.ValueKind == JsonValueKind.Number &&
            v.TryGetDouble(out var d) &&
            !double.IsInfinity(d) &&
            d == Math.Floor(d) &&
            d >= TimeoutMinMs &&
            d <= TimeoutMaxMs)
        {
            return (int)d;
        }

        throw TimeoutFuera(
            v.ValueKind == JsonValueKind.Number ? v.GetRawText() : v.ValueKind == JsonValueKind.Null ? "null" : $"un valor de tipo {v.ValueKind.ToString().ToLowerInvariant()}");
    }

    private static InvalidRpcCallException TimeoutFuera(string llego) =>
        new(
            $"`TimeoutMs` debe ser un entero entre {TimeoutMinMs.ToString(CultureInfo.InvariantCulture)} y " +
            $"{TimeoutMaxMs.ToString(CultureInfo.InvariantCulture)} (milisegundos; {TimeoutDefaultMs.ToString(CultureInfo.InvariantCulture)} por defecto) " +
            $"y llegó {llego}. No se recorta en silencio: un valor fuera de rango es un error. El máximo está por debajo del `ack_wait` de 30 s " +
            "para que una llamada hecha desde un handler de eventos no provoque su reentrega (11-request-reply.md §4.2).");

    /// <summary><c>data</c> es un objeto JSON en la raíz (01-envelope.md §4), o <c>INVALID_RPC_CALL</c>.</summary>
    public static JsonElement AssertObject(JsonElement data, string que)
    {
        if (data.ValueKind != JsonValueKind.Object)
        {
            throw new InvalidRpcCallException(
                $"{que} debe ser un objeto JSON en la raíz (ni array ni escalar), para poder añadir campos sin romper el contrato " +
                $"(01-envelope.md §4); llegó {Describe(data)}.");
        }

        return data;
    }

    private static string Describe(JsonElement e) =>
        e.ValueKind switch
        {
            JsonValueKind.Null or JsonValueKind.Undefined => "null",
            JsonValueKind.Array => "un array",
            _ => "un valor de tipo " + e.ValueKind.ToString().ToLowerInvariant(),
        };

    /// <summary>Las cuatro clasificaciones valen en rpc (a diferencia del estado); una fuera del enum es <c>INVALID_DATACLASSIFICATION</c>.</summary>
    public static DataClassification AssertClassification(DataClassification c)
    {
        if (c is not (DataClassification.Public or DataClassification.Internal or DataClassification.Confidential or DataClassification.Restricted))
        {
            throw new InvalidDataClassificationException(((int)c).ToString(CultureInfo.InvariantCulture), rpc: true);
        }

        return c;
    }

    // ─── nombres ─────────────────────────────────────────────────────────────

    /// <summary><c>rpc.clientes.cliente.v1.calcular-descuento</c>: el subject de NATS. Cinco tokens. <b>No</b> es el atributo <c>subject</c> del sobre.</summary>
    public static string Subject(string operation) => "rpc." + ParseOperation(operation).Operation;

    /// <summary><c>com.flux.rpc.&lt;dominio&gt;.&lt;agregado&gt;.&lt;operacion&gt;.request.v&lt;major&gt;</c>.</summary>
    public static string RequestType(string operation)
    {
        var p = ParseOperation(operation);
        return $"com.flux.rpc.{p.Domain}.{p.Aggregate}.{p.Name}.request.v{p.Major.ToString(CultureInfo.InvariantCulture)}";
    }

    /// <summary><c>com.flux.rpc.&lt;dominio&gt;.&lt;agregado&gt;.&lt;operacion&gt;.reply.v&lt;major&gt;</c>.</summary>
    public static string ReplyType(string operation)
    {
        var p = ParseOperation(operation);
        return $"com.flux.rpc.{p.Domain}.{p.Aggregate}.{p.Name}.reply.v{p.Major.ToString(CultureInfo.InvariantCulture)}";
    }

    /// <summary>
    /// <c>https://schemas.internal/rpc/&lt;dominio&gt;/&lt;agregado&gt;/&lt;operacion&gt;/{request,reply}/&lt;major&gt;.0.0.json</c>: lo que se
    /// puede asumir SIN bundle. El bundle conoce el MINOR real.
    /// </summary>
    public static string DataSchema(string operation, bool reply, string baseUrl = SchemaBase)
    {
        var p = ParseOperation(operation);
        return $"{baseUrl.TrimEnd('/')}/rpc/{p.Domain}/{p.Aggregate}/{p.Name}/{(reply ? "reply" : "request")}/" +
               $"{p.Major.ToString(CultureInfo.InvariantCulture)}.0.0.json";
    }

    // ─── el sobre ────────────────────────────────────────────────────────────

    /// <summary>
    /// Lo lógico de lo que comprueba todo constructor: que los atributos que rellena el SDK no lleguen vacíos y que <c>time</c> sea un
    /// instante (se normaliza a la forma canónica). Todo es <c>INVALID_RPC_CALL</c>: el conjunto de códigos de rpc es cerrado y agrupa «las
    /// equivocaciones de quien programa». Devuelve <c>time</c> canónico.
    /// </summary>
    private static string EntradaDelSobre((string Nombre, string? Valor, bool Extension)[] campos, string? time)
    {
        foreach (var (nombre, valor, extension) in campos)
        {
            if (string.IsNullOrEmpty(valor))
            {
                throw new InvalidRpcCallException(
                    $"`{nombre}` es obligatorio y llegó vacío: lo rellena el SDK a partir de ConnectOptions" +
                    (extension ? " (es una extensión obligatoria)" : string.Empty) +
                    "; si construyes el sobre a mano, rellénalo (01-envelope.md §3.1).");
            }
        }

        return CanonicalTime.Normalize(time) ??
               throw new InvalidRpcCallException(
                   "`time` no es un instante RFC 3339 válido: se escribe con exactamente 3 decimales y `Z` (01-envelope.md §2.2).");
    }

    /// <summary>Lo que un constructor de petición necesita. Todo viene dado: <c>id</c> y <c>time</c> no los pone el constructor.</summary>
    public sealed record RequestInput
    {
        /// <summary><c>clientes.cliente.v1.calcular-descuento</c>.</summary>
        public required string Operation { get; init; }

        /// <summary>El tenant.</summary>
        public required string TenantId { get; init; }

        /// <summary>El atributo <c>subject</c> del sobre (y <c>partitionkey</c>): la identidad del agregado. <b>No</b> es el subject de NATS.</summary>
        public string? AggregateId { get; init; }

        /// <summary>El <c>id</c>.</summary>
        public required string Id { get; init; }

        /// <summary>El <c>source</c> de quien llama.</summary>
        public required string Source { get; init; }

        /// <summary>RFC 3339 UTC; se normaliza a 3 decimales y <c>Z</c>.</summary>
        public required string Time { get; init; }

        /// <summary>El del evento o la petición en curso; si la llamada no nace de otro, <b>el <c>id</c> propio</b>.</summary>
        public required string CorrelationId { get; init; }

        /// <summary>El <c>id</c> del evento o la petición en curso; ausente si no hay.</summary>
        public string? CausationId { get; init; }

        /// <summary>La <c>producerversion</c>.</summary>
        public required string ProducerVersion { get; init; }

        /// <summary>La clasificación.</summary>
        public required DataClassification Classification { get; init; }

        /// <summary>Un objeto JSON.</summary>
        public required JsonElement Data { get; init; }

        /// <summary>Por defecto <c>https://schemas.internal/rpc/…/request/&lt;major&gt;.0.0.json</c>.</summary>
        public string? DataSchema { get; init; }

        /// <summary>El <c>traceparent</c>.</summary>
        public string? TraceParent { get; init; }

        /// <summary>El <c>tracestate</c>.</summary>
        public string? TraceState { get; init; }
    }

    /// <summary>
    /// El sobre de una petición: un CloudEvent normal con <c>type</c> <c>com.flux.rpc.….request.v&lt;M&gt;</c>, <c>subject</c> y
    /// <c>partitionkey</c> = <c>AggregateId</c> si se da (y <b>ninguno</b> si no: ni <c>null</c>), y <c>data</c> el ÚLTIMO atributo.
    /// <b>Pura y determinista</b>: valida lo mismo que <c>RequestAsync</c> (§4.1 paso 0, salvo L3).
    /// </summary>
    public static FluxEvent BuildRequest(RequestInput input)
    {
        ArgumentNullException.ThrowIfNull(input);
        var p = ParseOperation(input.Operation);
        AssertObject(input.Data, "`data`");
        var classification = AssertClassification(input.Classification);
        var time = EntradaDelSobre(
            new (string, string?, bool)[]
            {
                ("id", input.Id, false),
                ("source", input.Source, false),
                ("correlationid", input.CorrelationId, true),
                ("tenantid", input.TenantId, true),
                ("producerversion", input.ProducerVersion, true),
            },
            input.Time);
        return new FluxEvent
        {
            SpecVersion = Protocol.SpecVersion,
            Id = input.Id,
            Source = input.Source,
            Type = RequestType(p.Operation),
            Time = time,
            DataContentType = Protocol.DataContentType,
            DataSchema = input.DataSchema ?? DataSchema(p.Operation, reply: false),
            AggregateId = input.AggregateId,
            CorrelationId = input.CorrelationId,
            TenantId = input.TenantId,
            ProducerVersion = input.ProducerVersion,
            DataClassification = classification,
            CausationId = input.CausationId,
            PartitionKey = input.AggregateId,
            TraceParent = input.TraceParent,
            TraceState = input.TraceState,
            Data = input.Data,
        };
    }

    /// <summary>Lo que la respuesta HEREDA de la petición. El arnés lo da plano; el SDK lo saca del sobre recibido.</summary>
    /// <param name="Operation">La operación.</param>
    /// <param name="Id">El <c>id</c> de la petición.</param>
    /// <param name="CorrelationId">Su <c>correlationid</c>.</param>
    /// <param name="TenantId">Su <c>tenantid</c>.</param>
    /// <param name="Subject">Su atributo <c>subject</c>, si lo traía.</param>
    /// <param name="PartitionKey">Su <c>partitionkey</c>; si no, el <c>subject</c> (la convención de los eventos).</param>
    public sealed record RequestRef(
        string Operation,
        string Id,
        string CorrelationId,
        string TenantId,
        string? Subject = null,
        string? PartitionKey = null);

    /// <summary>Lo que un constructor de respuesta necesita.</summary>
    public sealed record ReplyInput
    {
        /// <summary>La petición de la que hereda.</summary>
        public required RequestRef Request { get; init; }

        /// <summary>El <c>id</c> NUEVO de la respuesta.</summary>
        public required string Id { get; init; }

        /// <summary>El <c>source</c> de quien responde.</summary>
        public required string Source { get; init; }

        /// <summary>RFC 3339 UTC.</summary>
        public required string Time { get; init; }

        /// <summary>La <c>producerversion</c> de quien responde.</summary>
        public required string ProducerVersion { get; init; }

        /// <summary>La clasificación de la operación.</summary>
        public required DataClassification Classification { get; init; }

        /// <summary>Un objeto JSON.</summary>
        public required JsonElement Data { get; init; }

        /// <summary>Por defecto <c>…/reply/&lt;major&gt;.0.0.json</c>.</summary>
        public string? DataSchema { get; init; }

        /// <summary>El <c>traceparent</c> de quien responde: de la misma traza, con su propio span. La respuesta NO lleva <c>tracestate</c>.</summary>
        public string? TraceParent { get; init; }
    }

    private static string? Particion(RequestRef r) => r.PartitionKey ?? r.Subject;

    /// <summary>
    /// El sobre de una respuesta: <b>hereda</b> <c>correlationid</c>, <c>tenantid</c>, <c>subject</c> y <c>partitionkey</c> de la
    /// petición, y su <c>causationid</c> es el <c>id</c> de la petición. <c>id</c> NUEVO: nunca el de la petición.
    /// </summary>
    public static FluxEvent BuildReply(ReplyInput input)
    {
        ArgumentNullException.ThrowIfNull(input);
        var p = ParseOperation(input.Request.Operation);
        AssertObject(input.Data, "la respuesta");
        var classification = AssertClassification(input.Classification);
        var time = EntradaDelSobre(
            new (string, string?, bool)[]
            {
                ("id", input.Id, false),
                ("source", input.Source, false),
                ("producerversion", input.ProducerVersion, true),
                ("request.id", input.Request.Id, false),
                ("request.correlationid", input.Request.CorrelationId, true),
                ("request.tenantid", input.Request.TenantId, true),
            },
            input.Time);
        return new FluxEvent
        {
            SpecVersion = Protocol.SpecVersion,
            Id = input.Id,
            Source = input.Source,
            Type = ReplyType(p.Operation),
            Time = time,
            DataContentType = Protocol.DataContentType,
            DataSchema = input.DataSchema ?? DataSchema(p.Operation, reply: true),
            AggregateId = input.Request.Subject,
            CorrelationId = input.Request.CorrelationId,
            TenantId = input.Request.TenantId,
            ProducerVersion = input.ProducerVersion,
            DataClassification = classification,
            CausationId = input.Request.Id,
            PartitionKey = Particion(input.Request),
            TraceParent = input.TraceParent,
            Data = input.Data,
        };
    }

    /// <summary>
    /// ¿Cumple <paramref name="d"/> el esquema del error (<c>schemas/system/rpc/error/1.0.0.json</c>)? Devuelve el primer problema, o
    /// <see langword="null"/>. Es la quinta comprobación de quien llama (§4.3) y lo que valida el constructor: se escribe a mano y no con un
    /// evaluador de esquemas porque L3 es opcional y esta comprobación no lo es.
    /// </summary>
    public static string? ErrorDataProblem(JsonElement d)
    {
        if (d.ValueKind != JsonValueKind.Object)
        {
            return "`data` del error no es un objeto";
        }

        var desconocidas = new List<string>();
        foreach (var propiedad in d.EnumerateObject())
        {
            if (propiedad.Name is not ("class" or "code" or "message" or "retryAfterMs"))
            {
                desconocidas.Add(propiedad.Name);
            }
        }

        if (desconocidas.Count > 0)
        {
            return $"el error lleva atributos que su esquema no admite ({string.Join(", ", desconocidas.Distinct())})";
        }

        var clase = Ultima(d, "class");
        if (clase is not { ValueKind: JsonValueKind.String } || clase.Value.GetString() is not ("retryable" or "permanent"))
        {
            return "`class` del error debe ser `retryable` o `permanent` (`poison` no viaja)";
        }

        var code = Ultima(d, "code");
        if (code is not { ValueKind: JsonValueKind.String } ||
            code.Value.GetString() is not { } texto ||
            texto.Length > ErrorCodeMax ||
            !ErrorCodeRegex().IsMatch(texto))
        {
            return "`code` del error debe ser un identificador estable en MAYÚSCULAS y guiones bajos (máx. 64)";
        }

        // `maxLength` de JSON Schema cuenta caracteres Unicode (puntos de código), no unidades UTF-16: mil emojis caben.
        var mensaje = Ultima(d, "message");
        if (mensaje is not { ValueKind: JsonValueKind.String } ||
            mensaje.Value.GetString() is not { } m ||
            m.Length < 1 ||
            Text.CodePointLength(m) > ErrorMessageMax)
        {
            return "`message` del error debe ser un texto de 1 a 1000 caracteres";
        }

        if (Ultima(d, "retryAfterMs") is { } espera)
        {
            // Un `null` NO es «ausente»: la clave está y no es un entero.
            if (espera.ValueKind != JsonValueKind.Number ||
                !espera.TryGetDouble(out var ms) ||
                double.IsInfinity(ms) ||
                ms != Math.Floor(ms) ||
                ms < 0)
            {
                return "`retryAfterMs` del error debe ser un entero ≥ 0";
            }

            if (clase.Value.GetString() != "retryable")
            {
                return "`retryAfterMs` solo tiene sentido con `class: retryable`";
            }
        }

        return null;
    }

    private static JsonElement? Ultima(JsonElement obj, string nombre)
    {
        JsonElement? ultimo = null;
        foreach (var p in obj.EnumerateObject())
        {
            if (p.Name == nombre)
            {
                ultimo = p.Value;
            }
        }

        return ultimo;
    }

    /// <summary>Lo que un constructor de error necesita.</summary>
    public sealed record ErrorInput
    {
        /// <summary>La petición a la que contesta.</summary>
        public required RequestRef Request { get; init; }

        /// <summary>El <c>id</c> NUEVO del error.</summary>
        public required string Id { get; init; }

        /// <summary>El <c>source</c> de quien responde.</summary>
        public required string Source { get; init; }

        /// <summary>RFC 3339 UTC.</summary>
        public required string Time { get; init; }

        /// <summary>La <c>producerversion</c> de quien responde.</summary>
        public required string ProducerVersion { get; init; }

        /// <summary><c>{ class, code, message, retryAfterMs? }</c>: se valida contra el esquema del error.</summary>
        public required JsonElement Error { get; init; }

        /// <summary>El <c>traceparent</c> de quien responde.</summary>
        public string? TraceParent { get; init; }
    }

    /// <summary>
    /// El sobre de un error <c>com.flux.rpc.error.v1</c>: lo que quien responde devuelve EN LUGAR de la respuesta, tanto el de un handler
    /// que lanzó como el que fabrica su SDK. <c>type</c>, <c>dataschema</c> y <c>dataclassification: internal</c> son FIJOS, y <c>data</c>
    /// lleva las claves en el orden <c>class, code, message, retryAfterMs</c> (<c>retryAfterMs: 0</c> se escribe: solo la ausencia lo omite).
    /// </summary>
    public static FluxEvent BuildError(ErrorInput input)
    {
        ArgumentNullException.ThrowIfNull(input);
        ParseOperation(input.Request.Operation);
        if (ErrorDataProblem(input.Error) is { } problema)
        {
            // Un error que no cumple su esquema es `INVALID_RPC_CALL` (04-errors.md §7): un código estable, no una excepción sin código.
            throw new InvalidRpcCallException("el error que se iba a contestar no cumple su esquema: " + problema);
        }

        var time = EntradaDelSobre(
            new (string, string?, bool)[]
            {
                ("id", input.Id, false),
                ("source", input.Source, false),
                ("producerversion", input.ProducerVersion, true),
                ("request.id", input.Request.Id, false),
                ("request.correlationid", input.Request.CorrelationId, true),
                ("request.tenantid", input.Request.TenantId, true),
            },
            input.Time);
        var d = new Dictionary<string, object>(StringComparer.Ordinal)
        {
            ["class"] = Ultima(input.Error, "class")!.Value.GetString()!,
            ["code"] = Ultima(input.Error, "code")!.Value.GetString()!,
            ["message"] = Ultima(input.Error, "message")!.Value.GetString()!,
        };
        if (Ultima(input.Error, "retryAfterMs") is { } espera)
        {
            d["retryAfterMs"] = (long)espera.GetDouble();
        }

        return new FluxEvent
        {
            SpecVersion = Protocol.SpecVersion,
            Id = input.Id,
            Source = input.Source,
            Type = ErrorType,
            Time = time,
            DataContentType = Protocol.DataContentType,
            DataSchema = ErrorDataSchema,
            AggregateId = input.Request.Subject,
            CorrelationId = input.Request.CorrelationId,
            TenantId = input.Request.TenantId,
            ProducerVersion = input.ProducerVersion,
            DataClassification = DataClassification.Internal,
            CausationId = input.Request.Id,
            PartitionKey = Particion(input.Request),
            TraceParent = input.TraceParent,
            Data = JsonSerializer.SerializeToElement(d, Envelope.JsonOptions),
        };
    }

    /// <summary>
    /// Los bytes del mensaje: la forma canónica, sin espacios y sin escapes <c>\u</c> (01-envelope.md §1.1). Sin límite de tamaño: lo
    /// comprueba quien envía (<see cref="CheckSize"/>).
    /// </summary>
    public static byte[] Encode(FluxEvent evento) => Envelope.SerializeUnbounded(evento);

    /// <summary>El límite efectivo de un mensaje: el mínimo entre 1 MiB y el <c>max_payload</c> del broker (§4.4).</summary>
    public static long EffectiveLimit(long maxPayload) => maxPayload > 0 ? Math.Min(MaxMessageBytes, maxPayload) : MaxMessageBytes;

    /// <summary>Falla con <c>RPC_MESSAGE_TOO_LARGE</c>, nombrando los bytes y el límite, ANTES de abrir nada.</summary>
    public static void CheckSize(byte[] bytes, long limit, string que, string operation)
    {
        if (bytes.Length > limit)
        {
            throw new RpcMessageTooLargeException(bytes.Length, limit, que, operation);
        }
    }

    /// <summary>
    /// ¿Es el error de una petición que quien responde no pudo leer (§5.2)? <b>Excepción única</b> de la comprobación 4 de §4.3, y estrecha a
    /// propósito: un <b>error</b>, con <c>tenantid</c> = <c>system</c> <b>y</b> <c>correlationid</c> igual a su propio <c>id</c>.
    /// </summary>
    public static bool EsErrorDeUnaPeticionIlegible(FluxEvent evento, bool esError) =>
        esError && evento.TenantId == "system" && evento.CorrelationId == evento.Id;
}
