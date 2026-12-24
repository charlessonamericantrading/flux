// Publicar sin dejar la duda a quien llama — 03-delivery.md §6.
//
// No se usa `PublishAsync` de NATS.Net: «nadie contesta» (no hay stream) y «el acuse se perdió» le salen con la misma excepción,
// NatsJSPublishNoResponseException (A-312), y aquí son respuestas opuestas. Un intento es una petición de core con la respuesta leída a mano.

using System.Diagnostics;
using System.Text.Json;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

namespace Flux;

internal static class Publisher
{
    /// <summary>
    /// Un intento. Vuelve si el broker dice que lo guardó (o que ya lo tenía) y lanza <see cref="NatsJSApiException"/> si dice que no.
    /// </summary>
    internal static async Task SendAsync(
        NatsConnection connection,
        string subject,
        byte[] payload,
        string msgId,
        NatsHeaders? extra,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        var headers = new NatsHeaders { ["Nats-Msg-Id"] = msgId };
        if (extra is not null)
        {
            foreach (var h in extra)
            {
                headers[h.Key] = h.Value;
            }
        }

        // El plazo va también en el token: sin conexión la petición espera a que vuelva y `Timeout` no llega a contar.
        using var plazo = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        plazo.CancelAfter(timeout);

        var reply = await connection.RequestAsync<byte[], byte[]>(
            subject,
            payload,
            headers: headers,
            replyOpts: new NatsSubOpts { Timeout = timeout },
            cancellationToken: plazo.Token).ConfigureAwait(false);

        using var doc = JsonDocument.Parse(reply.Data ?? throw new NatsNoReplyException());
        if (doc.RootElement.TryGetProperty("error", out var error))
        {
            throw new NatsJSApiException(new ApiError
            {
                Code = error.TryGetProperty("code", out var c) ? c.GetInt32() : 0,
                ErrCode = error.TryGetProperty("err_code", out var e) ? e.GetInt32() : 0,
                Description = error.TryGetProperty("description", out var d) ? d.GetString() ?? string.Empty : string.Empty,
            });
        }
    }

    /// <summary>
    /// Repite <paramref name="send"/> —SIEMPRE con los mismos bytes y el mismo <c>Nats-Msg-Id</c>— hasta saber qué ha pasado. Un
    /// <c>PublishAsync</c> que falla significa «no se ha publicado», salvo <c>PUBLISH_UNKNOWN</c> (A-267).
    /// </summary>
    internal static async Task UntilKnownAsync(
        Func<TimeSpan, Task> send,
        string subject,
        Func<bool> connected,
        Func<bool> closing,
        TimeSpan repeatMax,
        TimeSpan attemptTimeout,
        IFluxLogger? logger,
        CancellationToken cancellationToken)
    {
        var inicio = Stopwatch.GetTimestamp();
        for (var intento = 0; ; intento++)
        {
            Exception causa;
            try
            {
                var resta = repeatMax - Stopwatch.GetElapsedTime(inicio);
                await send(resta < attemptTimeout && resta > TimeSpan.Zero ? resta : attemptTimeout).ConfigureAwait(false);
                return;
            }
            catch (Exception e) when (Perdido(e, intento) && !cancellationToken.IsCancellationRequested)
            {
                causa = e;
            }

            if (intento == 0)
            {
                logger?.Warn(
                    $"[flux] publicación en \"{subject}\" sin acuse ({causa.Message}): se repite con el mismo id hasta que el broker conteste");
            }

            var espera = TimeSpan.FromMilliseconds(Math.Min(100 << Math.Min(intento, 6), 5_000) + Random.Shared.Next(250));
            try
            {
                await Task.Delay(espera < repeatMax ? espera : repeatMax, cancellationToken).ConfigureAwait(false);
                while (!connected() && !closing() && Stopwatch.GetElapsedTime(inicio) < repeatMax)
                {
                    await Task.Delay(25, cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException e)
            {
                throw Unknown(subject, e);
            }

            if (!connected() || closing() || Stopwatch.GetElapsedTime(inicio) >= repeatMax)
            {
                throw Unknown(subject, causa);
            }
        }
    }

    private static RetryableException Unknown(string subject, Exception causa) =>
        new(
            $"la publicación en \"{subject}\" se quedó sin acuse: PUEDE haberse publicado o no. Para poder repetirla sin crear un " +
            "segundo hecho hace falta el mismo id (01-envelope.md §2.6.1).",
            "PUBLISH_UNKNOWN",
            innerException: causa);

    // Con `discard: new` llega con 503, pero no es «ahora no puedo»: no se ha guardado (A-295).
    private const int StreamLleno = 10077;

    // Si no es un «no» del broker, no se sabe. «Nadie contesta» en el primer intento es que ningún stream captura el subject; en
    // los siguientes puede ser el broker todavía arrancando.
    private static bool Perdido(Exception e, int intento) => e switch
    {
        NatsNoRespondersException => intento > 0,
        NatsJSApiException api => api.Error.Code == 503 && api.Error.ErrCode != StreamLleno,
        NatsPayloadTooLargeException => false,
        NatsException or OperationCanceledException or TimeoutException or JsonException => true,
        _ => false,
    };
}
