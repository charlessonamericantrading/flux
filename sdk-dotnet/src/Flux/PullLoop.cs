// El bucle de consumo, uno para eventos y estado — 03-delivery.md §2.3 y §2.5.
//
// No se usa `ConsumeAsync` de NATS.Net: pide cientos de golpe, no envía `WIP` por lo que guarda y al pararlo no devuelve nada (A-310). Tampoco
// vale dar de baja el inbox con un pull vivo: la librería tira lo que llega después del `UNSUB` (A-311). Aquí se pide por lotes cortos y, al parar,
// se espera a que la petición en curso termine antes de devolver con `nak` lo que no se empezó.

using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Threading.Channels;
using NATS.Client.Core;

namespace Flux;

/// <summary>Los metadatos de una entrega, leídos del subject de su <c>ack</c>.</summary>
internal sealed record PulledMetadata(ulong NumDelivered, ulong NumPending, PulledSequence Sequence);

internal sealed record PulledSequence(ulong Stream);

/// <summary>Un mensaje pedido por <see cref="PullLoop"/>.</summary>
internal sealed class PulledMessage
{
    private readonly NatsConnection _connection;
    private readonly string _ack;

    internal PulledMessage(NatsConnection connection, NatsMsg<byte[]> message)
    {
        _connection = connection;
        _ack = message.ReplyTo!;
        Subject = message.Subject;
        Data = message.Data;
        Headers = message.Headers;
        Metadata = ParseAck(_ack);
    }

    public string Subject { get; }

    public byte[]? Data { get; }

    public NatsHeaders? Headers { get; }

    public PulledMetadata? Metadata { get; }

    public ValueTask AckAsync(CancellationToken cancellationToken = default) => SendAsync("+ACK", cancellationToken);

    public ValueTask AckProgressAsync(CancellationToken cancellationToken = default) => SendAsync("+WPI", cancellationToken);

    public ValueTask AckTerminateAsync(CancellationToken cancellationToken = default) => SendAsync("+TERM", cancellationToken);

    public ValueTask NakAsync(TimeSpan? delay = null, CancellationToken cancellationToken = default) =>
        SendAsync(
            delay is { } d ? "-NAK {\"delay\": " + (d.Ticks * 100L).ToString(CultureInfo.InvariantCulture) + "}" : "-NAK",
            cancellationToken);

    private ValueTask SendAsync(string body, CancellationToken cancellationToken) =>
        _connection.PublishAsync(_ack, Encoding.ASCII.GetBytes(body), cancellationToken: cancellationToken);

    // $JS.ACK.<stream>.<consumer>.<entregas>.<seq>.<seq consumidor>.<ts>.<pendientes>, o con dominio y cuenta delante.
    private static PulledMetadata? ParseAck(string subject)
    {
        var t = subject.Split('.');
        var i = t.Length == 9 ? 4 : t.Length >= 11 ? 6 : -1;
        return i > 0 &&
               ulong.TryParse(t[i], out var entregas) &&
               ulong.TryParse(t[i + 1], out var seq) &&
               ulong.TryParse(t[i + 4], out var pendientes)
            ? new PulledMetadata(entregas, pendientes, new PulledSequence(seq))
            : null;
    }
}

/// <summary>Pide, reparte de uno en uno y mantiene vivo lo que tiene en la mano.</summary>
internal sealed class PullLoop
{
    /// <summary>Lo que se deja viva una petición. Es también lo que puede tardar <see cref="StopAsync"/> sin mensajes.</summary>
    private static readonly TimeSpan Expires = TimeSpan.FromSeconds(1);

    private const int MaxBatch = 100;
    private const double TargetBatchMs = 1000;

    // Quien se para a sí mismo desde su handler no debe esperarse a sí mismo.
    private static readonly AsyncLocal<PullLoop?> Running = new();

    private readonly NatsConnection _connection;
    private readonly IFluxLogger? _logger;
    private readonly string _next;
    private readonly string _durable;
    private readonly string _what;
    private readonly string _inbox;
    private readonly Func<PulledMessage, CancellationToken, Task> _dispatch;
    private readonly Func<CancellationToken, Task> _verify;
    private readonly TimeSpan _wipInterval;
    private readonly TimeSpan _shutdownWait;

    private readonly object _gate = new();
    private readonly Queue<PulledMessage> _held = new();
    private readonly CancellationTokenSource _stopping = new();
    private readonly CancellationTokenSource _handlers = new();
    private readonly CancellationTokenSource _closed = new();
    private TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private PulledMessage? _active;
    private Request? _request;
    private string? _interrupted;
    private bool _returning;
    private int _interruptions;
    private long _requests;
    private double? _avgMs;
    private INatsSub<byte[]>? _sub;
    private Task _run = Task.CompletedTask;
    private Task _reader = Task.CompletedTask;
    private Task _wip = Task.CompletedTask;
    private Task? _stop;

    private sealed class Request
    {
        public required long Id { get; init; }

        public required int Batch { get; init; }

        public required long Sent { get; init; }

        public int Received { get; set; }

        public long LastSeen { get; set; }

        // Con la máquina cargada el lector va por detrás: mientras sigan llegando sus mensajes no se da por perdida.
        public bool Expired => Stopwatch.GetElapsedTime(Math.Max(Sent, LastSeen)) > Expires + TimeSpan.FromSeconds(1);
    }

    internal PullLoop(
        FluxBus bus,
        string stream,
        string durable,
        string what,
        Func<PulledMessage, CancellationToken, Task> dispatch,
        Func<CancellationToken, Task> verify)
    {
        _connection = bus.Connection;
        _logger = bus.Options.Logger;
        _wipInterval = bus.Options.WipInterval;
        _shutdownWait = bus.Options.ShutdownWait;
        _next = $"$JS.API.CONSUMER.MSG.NEXT.{stream}.{durable}";
        _durable = durable;
        _what = what;
        // Bajo `_INBOX.<servicio>.`, que es lo que concede la ACL, pero fuera del multiplexor de la librería: este reparte por
        // subject, y un mensaje de JetStream llega con el del stream.
        _inbox = $"{bus.InboxPrefix}.flux-pull.{Guid.NewGuid():N}";
        _dispatch = dispatch;
        _verify = verify;
    }

    /// <summary>Si ya se ha pedido la parada.</summary>
    internal bool Stopped => _stopping.IsCancellationRequested;

    /// <summary>Se cancela al pedir la parada: corta las esperas que no son del handler.</summary>
    internal CancellationToken Stopping => _stopping.Token;

    internal async Task StartAsync(CancellationToken cancellationToken)
    {
        _sub = await _connection.SubscribeCoreAsync<byte[]>(
                _inbox + ".*",
                opts: new NatsSubOpts { ChannelOpts = new NatsSubChannelOpts { Capacity = MaxBatch * 8 } },
                cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        _reader = Task.Run(ReadAsync, CancellationToken.None);
        _wip = Task.Run(KeepAliveAsync, CancellationToken.None);
        _run = Task.Run(RunAsync, CancellationToken.None);
    }

    /// <summary>
    /// Deja de pedir, devuelve lo que no se empezó y espera al handler en curso y a su <c>ack</c>, con tope — 03-delivery.md §2.5.
    /// </summary>
    internal Task StopAsync()
    {
        var self = Running.Value == this;
        lock (_gate)
        {
            _stop ??= StopCoreAsync(self);
            return self ? Task.CompletedTask : _stop;
        }
    }

    private bool Connected => _connection.ConnectionState == NatsConnectionState.Open;

    private void Signal()
    {
        TaskCompletionSource anterior;
        lock (_gate)
        {
            anterior = _changed;
            _changed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        anterior.TrySetResult();
    }

    private async Task StopCoreAsync(bool self)
    {
        await Task.Yield();
        await _stopping.CancelAsync().ConfigureAwait(false);
        Signal();

        // Primero la petición en curso: con ella viva, un `nak` volvería a quien lo manda.
        for (;;)
        {
            Task cambio;
            lock (_gate)
            {
                cambio = _changed.Task;
                if (_request is null || _request.Expired || !Connected)
                {
                    break;
                }
            }

            await Task.WhenAny(cambio, Task.Delay(50)).ConfigureAwait(false);
        }

        await ReturnHeldAsync().ConfigureAwait(false);

        if (!self)
        {
            if (await Task.WhenAny(_run, Task.Delay(_shutdownWait)).ConfigureAwait(false) != _run)
            {
                _logger?.Warn(
                    $"[flux] el handler de {_what} sigue en marcha {_shutdownWait.TotalSeconds:0.###} s después de pedir la parada: " +
                    "se cancela su token y se cierra sin esperarlo. Si no llega a confirmar, el mensaje se reentregará (03-delivery.md §2.5).");
                await _handlers.CancelAsync().ConfigureAwait(false);
            }
        }

        await ReturnHeldAsync().ConfigureAwait(false);
        if (Connected)
        {
            // Quien cierra la conexión a continuación tiraría los `ack` y `nak` que aún no han salido; el viaje de ida y vuelta lo asegura.
            try
            {
                using var plazo = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                await _connection.PingAsync(plazo.Token).ConfigureAwait(false);
            }
            catch (Exception e) when (e is NatsException or OperationCanceledException)
            {
            }
        }

        await _closed.CancelAsync().ConfigureAwait(false);
        await Task.WhenAll(_reader, _wip).ConfigureAwait(false);
        if (_sub is not null)
        {
            await _sub.DisposeAsync().ConfigureAwait(false);
        }
    }

    private async Task ReturnHeldAsync()
    {
        PulledMessage[] devueltos;
        lock (_gate)
        {
            _returning = true; // lo que llegue a partir de ahora lo devuelve el lector según llega
            devueltos = [.. _held];
            _held.Clear();
        }

        foreach (var m in devueltos)
        {
            if (!Connected)
            {
                return; // no hay a quién devolverlo: caducará su ack_wait
            }

            try
            {
                await m.NakAsync().ConfigureAwait(false);
            }
            catch (NatsException)
            {
            }
        }
    }

    private async Task ReadAsync()
    {
        try
        {
            await foreach (var m in _sub!.Msgs.ReadAllAsync(_closed.Token).ConfigureAwait(false))
            {
                PulledMessage? sobra = null;
                lock (_gate)
                {
                    var code = m.Headers?.Code ?? 0;
                    if (code != 0)
                    {
                        // Un estado cierra SU petición; el de una anterior ya no dice nada. 100 es un latido.
                        if (code != 100 && _request is not null &&
                            m.Subject.EndsWith("." + _request.Id.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal))
                        {
                            if (code is 404 or 408)
                            {
                                _interruptions = 0;
                            }
                            else
                            {
                                _interrupted = code.ToString(CultureInfo.InvariantCulture) + " " +
                                               (code == 503 ? "No Responders" : m.Headers!.MessageText);
                            }

                            _request = null;
                        }
                    }
                    else if (m.ReplyTo is not null)
                    {
                        _interruptions = 0;
                        var pedido = new PulledMessage(_connection, m);
                        if (_returning)
                        {
                            sobra = pedido;
                        }
                        else
                        {
                            _held.Enqueue(pedido);
                        }

                        if (_request is not null)
                        {
                            _request.LastSeen = Stopwatch.GetTimestamp();
                        }

                        if (_request is not null && ++_request.Received >= _request.Batch)
                        {
                            _request = null;
                        }
                    }
                }

                if (sobra is not null)
                {
                    await sobra.NakAsync().ConfigureAwait(false);
                }

                Signal();
            }
        }
        catch (NatsException)
        {
        }
        catch (OperationCanceledException)
        {
        }
        catch (ChannelClosedException)
        {
        }
    }

    private async Task KeepAliveAsync()
    {
        try
        {
            using var timer = new PeriodicTimer(_wipInterval);
            while (await timer.WaitForNextTickAsync(_closed.Token).ConfigureAwait(false))
            {
                PulledMessage[] enMano;
                lock (_gate)
                {
                    enMano = _active is null ? [.. _held] : [_active, .. _held];
                }

                foreach (var m in enMano)
                {
                    if (!Connected)
                    {
                        break;
                    }

                    try
                    {
                        await m.AckProgressAsync(_closed.Token).ConfigureAwait(false);
                    }
                    catch (NatsException)
                    {
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    // Lo que cabe en ~1 s de trabajo según lo que viene tardando el handler; 1 mientras no se sabe.
    private int NextBatch() =>
        _avgMs is { } ms ? (int)Math.Clamp(Math.Floor(TargetBatchMs / Math.Max(ms, 0.001)), 1, MaxBatch) : 1;

    private async Task RunAsync()
    {
        Running.Value = this;
        while (!Stopped)
        {
            try
            {
                if (_connection.ConnectionState == NatsConnectionState.Closed)
                {
                    _logger?.Error($"[flux] {_what} deja de consumir: la conexión se cerró sin pedirlo.");
                    return;
                }

                PulledMessage? siguiente = null;
                string? causa = null;
                Task cambio;
                lock (_gate)
                {
                    cambio = _changed.Task;
                    if (!Stopped && _held.TryDequeue(out siguiente))
                    {
                        _active = siguiente;
                    }
                    else if (_interrupted is not null)
                    {
                        causa = _interrupted;
                    }
                    else if (_request?.Expired == true)
                    {
                        _request = null;
                    }
                }

                if (siguiente is not null)
                {
                    await OneAsync(siguiente).ConfigureAwait(false);
                }
                else if (causa is not null)
                {
                    await ReopenAsync(causa).ConfigureAwait(false);
                }
                else if (_request is null && Connected)
                {
                    await RequestAsync().ConfigureAwait(false);
                }
                else
                {
                    await Task.WhenAny(cambio, Task.Delay(100, _stopping.Token)).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (Stopped)
            {
            }
            catch (Exception e)
            {
                _logger?.Warn($"[flux] se interrumpió el consumo de {_what} ({_durable}): {e.GetType().Name}: {e.Message}. Se reintenta.");
                await Task.Delay(500).ConfigureAwait(false);
            }
        }
    }

    private async Task RequestAsync()
    {
        Request peticion;
        lock (_gate)
        {
            if (Stopped)
            {
                return;
            }

            peticion = _request = new Request { Id = ++_requests, Batch = NextBatch(), Sent = Stopwatch.GetTimestamp() };
        }

        var cuerpo = string.Create(
            CultureInfo.InvariantCulture, $"{{\"batch\":{peticion.Batch},\"expires\":{Expires.Ticks * 100L}}}");
        await _connection.PublishAsync(
                _next,
                Encoding.ASCII.GetBytes(cuerpo),
                replyTo: _inbox + "." + peticion.Id.ToString(CultureInfo.InvariantCulture))
            .ConfigureAwait(false);
    }

    private async Task OneAsync(PulledMessage message)
    {
        var comienzo = Stopwatch.GetTimestamp();
        try
        {
            await _dispatch(message, _handlers.Token).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            // Un fallo inesperado del despacho no puede romper el bucle: un consumidor muerto con la conexión viva parece sano.
            _logger?.Error($"[flux] fallo inesperado despachando {_what}: {e.Message}. El mensaje no se confirma y será reentregado.");
        }
        finally
        {
            lock (_gate)
            {
                _active = null;
            }

            // Media móvil: reacciona en pocos mensajes sin que uno solo decida el lote.
            var ms = Stopwatch.GetElapsedTime(comienzo).TotalMilliseconds;
            _avgMs = _avgMs is { } previa ? (previa * 0.7) + (ms * 0.3) : ms;
        }
    }

    // El durable se borró, el stream cambió de líder, JetStream no contesta… Se reabre con espera creciente y diciéndolo. Solo
    // usa CONSUMER.INFO: recrear el durable es cosa de operación (06-security.md §3.6).
    private async Task ReopenAsync(string causa)
    {
        var borrado = causa.Contains("Deleted", StringComparison.OrdinalIgnoreCase) || causa.StartsWith("503", StringComparison.Ordinal);
        _logger?.Warn(borrado
            ? $"[flux] el durable {_durable} se borró con {_what} en marcha ({causa}): se vuelve a abrir el consumo cuando exista de nuevo."
            : $"[flux] se interrumpió el consumo de {_what} ({_durable}): {causa}. Se vuelve a abrir.");

        var motivo = causa;
        for (var intento = 1; !Stopped; intento++)
        {
            _interruptions++;
            var espera = TimeSpan.FromMilliseconds(Math.Min(5_000, 100 * Math.Pow(2, Math.Min(_interruptions - 1, 6))));
            await Task.Delay(espera, _stopping.Token).ConfigureAwait(false);
            try
            {
                await _verify(_stopping.Token).ConfigureAwait(false);
                _logger?.Warn($"[flux] consumo de {_durable} reabierto (intento {intento}).");
                lock (_gate)
                {
                    _interrupted = null;
                }

                return;
            }
            catch (Exception e) when (e is not OperationCanceledException || !Stopped)
            {
                // La primera vez, cada 10 intentos y SIEMPRE que la causa cambia.
                if (intento == 1 || intento % 10 == 0 || e.Message != motivo)
                {
                    _logger?.Warn($"[flux] no se pudo reabrir el consumo de {_durable} (intento {intento}): {e.Message}. Se reintenta.");
                    motivo = e.Message;
                }
            }
        }

        _logger?.Warn($"[flux] {_what} se detuvo sin haber podido reabrir el consumo de {_durable}");
    }
}
