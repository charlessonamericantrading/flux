// Errores de la capacidad `rpc` (petición/respuesta).
// Contrato normativo: specification/04-errors.md §7 y specification/11-request-reply.md §6.
//
// La lista es CERRADA: los seis códigos de abajo y ninguno más. Un caso que no encaje en ninguno es un hueco de la spec, no un código nuevo
// que este SDK pueda inventar. Lo que se reutiliza (`RESERVED_DOMAIN`, `INVALID_SCHEMA`, `INVALID_DATACLASSIFICATION`,
// `PERMISSION_DENIED`, los de la firma y los del sobre) vive donde ya estaba.
//
// Reglas comunes (04-errors.md §7, «Qué DEBE decir el mensaje»): el `code` es fijo y la aplicación no puede sustituirlo; el mensaje dice
// QUÉ está mal y CÓMO se arregla; y **ningún mensaje lleva valores de `data`**: acaba en logs, y una petición puede llevar datos
// personales (11-request-reply.md §3.6). Una operación, un `id` y un tenant sí pueden citarse.

using System.Globalization;
using System.Text.Json;

namespace Flux;

/// <summary>Cita un texto corto sin dejar que un valor largo o raro llene un log.</summary>
internal static class RpcCita
{
    public static string De(string? valor)
    {
        if (valor is null)
        {
            return "null";
        }

        var json = JsonSerializer.Serialize(valor);
        return json.Length > 90 ? json[..87] + "…\"" : json;
    }
}

/// <summary>
/// Nadie escucha la operación: el broker contestó <c>no responders</c> (estado 503) en milisegundos. <b>RETRYABLE</b>, inmediato: no
/// gasta el timeout. Es también lo que ve quien llama durante el hueco de un despliegue, o con una errata en la operación (la suscripción
/// de quien responde es al subject EXACTO: A-64).
/// </summary>
public sealed class RpcUnavailableException : ClassifiedException
{
    /// <summary>Construye la excepción.</summary>
    public RpcUnavailableException(string operation, Exception? innerException = null)
        : base(
            $"nadie escucha la operación \"{operation}\": el broker contestó `no responders`. Ningún servicio la atiende ahora mismo " +
            "(¿está desplegado y arrancado el servicio dueño? ¿el nombre y la versión mayor son los de su contrato? ¿hay un RespondAsync " +
            "para esta operación EXACTA?). Es reintentable, y falla al instante: no ha esperado al timeout (11-request-reply.md §4.3).",
            "RPC_UNAVAILABLE",
            innerException)
    {
        Operation = operation;
    }

    /// <summary>La operación (<c>clientes.cliente.v1.obtener</c>).</summary>
    public string Operation { get; }

    /// <inheritdoc />
    public override ErrorClass FluxClass => ErrorClass.Retryable;
}

/// <summary>
/// No llegó una respuesta en el timeout. <b>RETRYABLE</b> y <b>AMBIGUO</b>: la operación PUEDE haberse ejecutado (un responder lento la
/// ejecuta y su respuesta llega tarde, A-61; uno que muere con la petición, A-62; una instancia colgada, A-63; la ventana de un cluster
/// al irse el último, A-70).
/// </summary>
public sealed class RpcTimeoutException : ClassifiedException
{
    /// <summary>Construye la excepción.</summary>
    public RpcTimeoutException(string operation, int timeoutMs, Exception? innerException = null)
        : base(
            $"no llegó una respuesta a \"{operation}\" en {timeoutMs.ToString(CultureInfo.InvariantCulture)} ms. La operación PUEDE " +
            "haberse ejecutado: el que responde pudo ser más lento que el timeout, o morir con la petición en la mano. Un reintento debe ser " +
            "seguro: usa `Retries` (reutiliza el MISMO id) y que quien responde deduplique por el id de la petición (11-request-reply.md " +
            "§4.5). Si es un cálculo lento, sube `TimeoutMs` (máximo 25000).",
            "RPC_TIMEOUT",
            innerException)
    {
        Operation = operation;
        TimeoutMs = timeoutMs;
    }

    /// <summary>La operación.</summary>
    public string Operation { get; }

    /// <summary>El timeout de un intento, en milisegundos.</summary>
    public int TimeoutMs { get; }

    /// <inheritdoc />
    public override ErrorClass FluxClass => ErrorClass.Retryable;
}

/// <summary>
/// Con la firma en <c>require</c>, el <c>time</c> de la petición se aleja más de 300 s del reloj de quien responde. <b>PERMANENT</b>. Lo
/// produce quien responde, <b>dentro de un error</b> (<c>com.flux.rpc.error.v1</c>); quien llama lo recibe como un
/// <see cref="RpcPermanentException"/> con este código.
/// </summary>
public sealed class StaleRequestException : ClassifiedException
{
    /// <summary>Construye la excepción.</summary>
    public StaleRequestException(string time, int windowSeconds, string nowIso)
        : base(
            $"la petición lleva `time` {RpcCita.De(time)} y la hora local de quien responde es {nowIso}: se aleja más de " +
            $"{windowSeconds.ToString(CultureInfo.InvariantCulture)} s (por delante o por detrás). Con la firma en modo `require` la ventana " +
            "acota cuánto tiempo sirve una petición capturada, porque la firma por sí sola no impide reenviarla. Sincroniza los relojes " +
            "(NTP) de los dos servicios; reintentar la misma petición da lo mismo (11-request-reply.md §7.4).",
            "STALE_REQUEST",
            null)
    {
    }

    /// <inheritdoc />
    public override ErrorClass FluxClass => ErrorClass.Permanent;
}

/// <summary>
/// Lo que llegó NO es la respuesta a esta petición: no es un CloudEvent válido, su <c>type</c> no es el de la respuesta ni el del error,
/// su <c>causationid</c> no es el <c>id</c> de la petición, su <c>correlationid</c> o su <c>tenantid</c> no los hereda, o el <c>data</c>
/// del error no cumple su esquema. <b>PERMANENT</b>: es un incidente (un productor roto, un stream que captura <c>rpc.&gt;</c>, algo
/// hostil), no un fallo que esperar.
/// </summary>
public sealed class RpcInvalidReplyException : ClassifiedException
{
    /// <summary>Construye la excepción.</summary>
    /// <param name="operation">La operación.</param>
    /// <param name="motivo">Qué comprobación falló.</param>
    /// <param name="pistaStream">El cuerpo parece el acuse de un stream de JetStream.</param>
    /// <param name="innerException">La causa, si la hay.</param>
    public RpcInvalidReplyException(string operation, string motivo, bool pistaStream = false, Exception? innerException = null)
        : base(
            $"lo que llegó como respuesta a \"{operation}\" no es la respuesta a esta petición: {motivo}. " +
            (pistaStream
                ? "El cuerpo parece el acuse de un stream de JetStream (`{\"stream\":…,\"seq\":…}`): algún stream captura `rpc.>` y contesta a " +
                  "cada petición con su acuse —y guarda cada petición—. Ejecuta `flux doctor` (11-request-reply.md §8). "
                : "Una respuesta que no es de esta petición es un incidente (un productor roto, un stream mal puesto o algo hostil), no un " +
                  "fallo que esperar: reintentar no lo arregla (11-request-reply.md §4.3). ") +
            "Se cuenta como `invalid_reply`: es la alerta que debe despertar a alguien.",
            "RPC_INVALID_REPLY",
            innerException)
    {
        Operation = operation;
        Motivo = motivo;
    }

    /// <summary>La operación.</summary>
    public string Operation { get; }

    /// <summary>Qué comprobación falló.</summary>
    public string Motivo { get; }

    /// <inheritdoc />
    public override ErrorClass FluxClass => ErrorClass.Permanent;
}

/// <summary>
/// El mensaje serializado no cabe en el mínimo entre 1 MiB y el <c>max_payload</c> del broker. <b>PERMANENT</b>. En la petición lo lanza
/// quien llama <b>antes de abrir nada</b>; en la respuesta lo detecta quien responde y contesta con un error de este código: publicarla
/// lanzaría en quien responde y quien llama solo vería un timeout (A-65).
/// </summary>
public sealed class RpcMessageTooLargeException : ClassifiedException
{
    /// <summary>Construye la excepción.</summary>
    public RpcMessageTooLargeException(long bytes, long limit, string que, string operation)
        : base(
            $"la {que} de \"{operation}\" serializa a {bytes.ToString(CultureInfo.InvariantCulture)} bytes y el límite es " +
            $"{limit.ToString(CultureInfo.InvariantCulture)} (el mínimo entre 1 MiB y el max_payload que anuncia el broker; las cabeceras " +
            "cuentan). Aplica claim-check: guarda el contenido en un almacén de objetos y envía `{ uri, sha256, bytes }`, o pagina con un " +
            "cursor en `data` (01-envelope.md §7, 11-request-reply.md §4.4).",
            "RPC_MESSAGE_TOO_LARGE",
            null)
    {
        Bytes = bytes;
        Limit = limit;
    }

    /// <summary>Lo que ocupa el mensaje.</summary>
    public long Bytes { get; }

    /// <summary>El límite efectivo.</summary>
    public long Limit { get; }

    /// <inheritdoc />
    public override ErrorClass FluxClass => ErrorClass.Permanent;
}

/// <summary>
/// La llamada, o el registro de quien responde, está mal formada y se sabe <b>sin red</b>: la operación no cumple el patrón (cuatro
/// tokens, sin el prefijo <c>rpc.</c>, minúsculas y kebab-case), <c>TimeoutMs</c> no es un entero entre 1 y 25 000, o <c>data</c> no es un
/// objeto. En quien responde, además, un <c>type</c> que no es el de la petición de esa operación. <b>PERMANENT</b>: un error de
/// programación, no se cuenta. En un <i>constructor</i> del sobre: un atributo que rellena el SDK y llega vacío, un <c>time</c> que no es
/// un instante, o un error que no cumple su esquema.
/// </summary>
public sealed class InvalidRpcCallException : ClassifiedException
{
    /// <summary>Construye la excepción.</summary>
    public InvalidRpcCallException(string motivo, Exception? innerException = null)
        : base("llamada de petición/respuesta inválida: " + motivo, "INVALID_RPC_CALL", innerException)
    {
    }

    /// <inheritdoc />
    public override ErrorClass FluxClass => ErrorClass.Permanent;
}

/// <summary>
/// La respuesta del que contesta ya traía un error <c>com.flux.rpc.error.v1</c> con <c>class: retryable</c>: se convierte en una
/// excepción RETRYABLE que <b>conserva su <c>code</c></b> y su <c>retryAfterMs</c>. Un handler de eventos que llama a una operación hereda
/// la clasificación sin hacer nada: si el otro servicio dice <c>retryable</c>, el evento se reentrega con su backoff
/// (11-request-reply.md §3.3).
/// </summary>
public sealed class RpcRetryableException : ClassifiedException, IRetryAfterError
{
    /// <summary>Construye la excepción.</summary>
    public RpcRetryableException(string operation, string code, string message, int? retryAfterMs = null)
        : base(message, code, null)
    {
        Operation = operation;
        RetryAfter = retryAfterMs is { } ms ? TimeSpan.FromMilliseconds(ms) : null;
    }

    /// <summary>La operación que contestó.</summary>
    public string Operation { get; }

    /// <inheritdoc />
    public TimeSpan? RetryAfter { get; }

    /// <inheritdoc />
    public override ErrorClass FluxClass => ErrorClass.Retryable;
}

/// <summary>
/// Un error <c>com.flux.rpc.error.v1</c> con <c>class: permanent</c> —o un fallo de firma de la respuesta, que para quien llama es lo
/// mismo: reintentar da lo mismo—, convertido en una excepción PERMANENT que <b>conserva su <c>code</c></b>. Va a la DLQ en la primera
/// entrega si ocurre en un handler de eventos.
/// </summary>
public sealed class RpcPermanentException : ClassifiedException
{
    /// <summary>Construye la excepción.</summary>
    public RpcPermanentException(string operation, string code, string message)
        : base(message, code, null)
    {
        Operation = operation;
    }

    /// <summary>La operación que contestó.</summary>
    public string Operation { get; }

    /// <inheritdoc />
    public override ErrorClass FluxClass => ErrorClass.Permanent;
}
