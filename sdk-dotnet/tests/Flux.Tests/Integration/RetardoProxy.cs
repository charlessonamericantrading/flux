using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;

namespace Flux.Tests.Integration;

/// <summary>Un intermediario TCP que retrasa lo que va del broker al cliente.</summary>
internal sealed class RetardoProxy : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource _cts = new();
    private readonly int _broker;

    public RetardoProxy(int broker)
    {
        _broker = broker;
        _listener.Start();
        _ = Task.Run(AceptarAsync);
    }

    public TimeSpan Retardo { get; set; }

    public string Url => $"nats://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";

    private async Task AceptarAsync()
    {
        while (!_cts.IsCancellationRequested)
        {
            var cliente = await _listener.AcceptTcpClientAsync(_cts.Token);
            var broker = new TcpClient();
            await broker.ConnectAsync(IPAddress.Loopback, _broker);
            _ = CopiarAsync(cliente, broker, () => TimeSpan.Zero);
            _ = CopiarAsync(broker, cliente, () => Retardo);
        }
    }

    private async Task CopiarAsync(TcpClient de, TcpClient a, Func<TimeSpan> retardo)
    {
        var cola = Channel.CreateUnbounded<(DateTime Cuando, byte[] Datos)>();
        var escribir = Task.Run(async () =>
        {
            await foreach (var (cuando, datos) in cola.Reader.ReadAllAsync(_cts.Token))
            {
                var falta = cuando - DateTime.UtcNow;
                if (falta > TimeSpan.Zero)
                {
                    await Task.Delay(falta, _cts.Token);
                }

                await a.GetStream().WriteAsync(datos, _cts.Token);
            }
        });
        try
        {
            var buffer = new byte[65536];
            int n;
            while ((n = await de.GetStream().ReadAsync(buffer, _cts.Token)) > 0)
            {
                cola.Writer.TryWrite((DateTime.UtcNow + retardo(), buffer[..n]));
            }
        }
        catch (Exception e) when (e is IOException or OperationCanceledException or ObjectDisposedException)
        {
        }

        cola.Writer.TryComplete();
    }

    public async ValueTask DisposeAsync()
    {
        await _cts.CancelAsync();
        _listener.Stop();
    }
}
