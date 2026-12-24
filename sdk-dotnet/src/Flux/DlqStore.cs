// Guardar un mensaje muerto sin perderlo — 04-errors.md §3.1.

using System.Diagnostics;

namespace Flux;

internal static class DlqStore
{
    private const int RetryMinMs = 250;
    private const int RetryMaxMs = 5_000;

    /// <summary>
    /// Publica en la DLQ insistiendo, mientras el bucle de consumo mantiene vivo el mensaje con <c>WIP</c>. En la <b>última</b> entrega
    /// JetStream no va a repetir: se insiste hasta conseguirlo o hasta que se cierre el servicio, y ese consumo no avanza mientras.
    /// </summary>
    /// <returns><see langword="true"/> si se guardó; si no, NO hay que confirmar ni terminar el mensaje.</returns>
    internal static async Task<bool> StoreAsync(
        Func<Task> store,
        string what,
        int attempt,
        TimeSpan notLastBudget,
        CancellationToken stopping,
        IFluxLogger? logger)
    {
        var ultima = attempt >= Protocol.DefaultMaxDeliver;
        var inicio = Stopwatch.GetTimestamp();
        for (var intento = 1; ; intento++)
        {
            try
            {
                await store().ConfigureAwait(false);
                if (intento > 1)
                {
                    logger?.Warn($"[flux] {what}: guardado en la DLQ al intento {intento}.");
                }

                return true;
            }
            catch (Exception e)
            {
                var rendirse = stopping.IsCancellationRequested || (!ultima && Stopwatch.GetElapsedTime(inicio) >= notLastBudget);
                if (intento == 1 || intento % 10 == 0 || rendirse)
                {
                    logger?.Error(
                        $"[flux] no se pudo publicar en la DLQ {what} (intento {intento}): {e.Message}. " +
                        (!ultima
                            ? "El mensaje NO se termina; se reentregará."
                            : rendirse
                                ? "Era la ÚLTIMA entrega y el servicio se está parando: JetStream no lo repetirá. Recupéralo con `flux dlq rescue`."
                                : "Es la ÚLTIMA entrega y JetStream no lo repetirá: se sigue intentando, y este consumo no avanza hasta conseguirlo."));
                }

                if (rendirse)
                {
                    return false;
                }
            }

            try
            {
                await Task.Delay(Math.Min(RetryMaxMs, RetryMinMs << Math.Min(intento - 1, 5)), stopping).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Un último intento al parar.
            }
        }
    }
}
