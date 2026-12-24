using System.Collections.Concurrent;

namespace Flux;

/// <summary>
/// Llama al código del usuario mientras se resuelve un evento —métricas, avisos y reglas del clasificador— sin que decida qué pasa con
/// ese evento: si lanza, se dice en el log y el evento sigue su curso — 04-errors.md §3.2.
/// </summary>
internal sealed class UserCode
{
    private readonly IFluxLogger? _logger;
    private readonly ConcurrentDictionary<string, int> _failures = new(StringComparer.Ordinal);

    internal UserCode(IFluxLogger? logger) => _logger = logger;

    internal void Run(string name, Action f)
    {
        try
        {
            f();
        }
        catch (Exception e)
        {
            // Una métrica rota lanza en cada evento: el primer aviso basta, y uno de cada mil recuerda que sigue rota.
            if (_failures.AddOrUpdate(name, 1, static (_, n) => n + 1) % 1000 == 1)
            {
                _logger?.Error($"[flux] {name} lanzó y se ignora (el evento sigue su curso): {e.Message}");
            }
        }
    }

    /// <summary>Las mismas opciones con los avisos y las reglas aislados. Las métricas las aísla <see cref="TenantLabels"/>.</summary>
    internal ConnectOptions Isolate(ConnectOptions options)
    {
        var (poison, dlq) = (options.OnPoison, options.OnDlq);
        return options with
        {
            OnPoison = poison is null ? null : i => Run("OnPoison", () => poison(i)),
            OnDlq = dlq is null ? null : i => Run("OnDlq", () => dlq(i)),
            Classifier = options.Classifier is not { Rules.Count: > 0 } c
                ? options.Classifier
                : c with { Rules = c.Rules.Select(Isolate).ToArray() },
        };
    }

    // Una regla que lanza cede a la siguiente.
    private Func<Exception, Classification?> Isolate(Func<Exception, Classification?> rule, int i) => error =>
    {
        Classification? r = null;
        Run($"la regla {i} del clasificador", () => r = rule(error));
        return r;
    };
}
