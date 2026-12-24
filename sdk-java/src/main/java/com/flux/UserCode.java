/*
 * El codigo del usuario que el SDK llama mientras resuelve un evento —metricas, avisos y reglas del clasificador— no decide
 * que pasa con ese evento: si lanza, se dice en el log y el evento sigue su curso.
 * Contrato normativo: specification/04-errors.md §3.2 (A-288)
 */
package com.flux;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

final class UserCode {

    private final BiConsumer<System.Logger.Level, String> log;
    private final Map<String, AtomicLong> failures = new ConcurrentHashMap<>();

    UserCode(BiConsumer<System.Logger.Level, String> log) {
        this.log = log;
    }

    MetricsSink metrics(MetricsSink sink) {
        return (MetricsSink) Proxy.newProxyInstance(MetricsSink.class.getClassLoader(), new Class<?>[] {MetricsSink.class},
                (proxy, method, args) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return switch (method.getName()) {
                            case "equals" -> proxy == args[0];
                            case "hashCode" -> System.identityHashCode(proxy);
                            default -> "isolated " + sink;
                        };
                    }
                    try {
                        method.invoke(sink, args);
                    } catch (InvocationTargetException e) {
                        failed("metrics." + method.getName(), e.getCause());
                    }
                    return null; // todos los metodos del sumidero son `void`
                });
    }

    <T> Consumer<T> consumer(String name, Consumer<T> f) {
        return f == null ? null : value -> run(name, () -> f.accept(value));
    }

    FluxBus.PoisonListener onPoison(FluxBus.PoisonListener f) {
        return f == null ? null : info -> run("onPoison", () -> f.onPoison(info));
    }

    FluxBus.DlqListener onDlq(FluxBus.DlqListener f) {
        return f == null ? null : info -> run("onDlq", () -> f.onDlq(info));
    }

    /** Una regla que lanza cede a la siguiente. */
    Classifier.Rule rule(int index, Classifier.Rule f) {
        return error -> {
            try {
                Optional<FluxErrors.Classification> result = f.apply(error);
                return result != null ? result : Optional.empty();
            } catch (Throwable t) {
                failed("la regla " + index + " del clasificador", t);
                return Optional.empty();
            }
        };
    }

    private void run(String name, Runnable f) {
        try {
            f.run();
        } catch (Throwable t) {
            failed(name, t);
        }
    }

    /** `Throwable` y no `RuntimeException`: un `NoClassDefFoundError` del usuario perdia el evento igual. */
    private void failed(String name, Throwable t) {
        if (t instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
        // Una metrica rota lanza en cada evento: el primer aviso basta, y uno de cada mil recuerda que sigue rota.
        if (failures.computeIfAbsent(name, k -> new AtomicLong()).getAndIncrement() % 1000 == 0) {
            log.accept(System.Logger.Level.ERROR, name + " lanzo y se ignora (el evento sigue su curso): " + t);
        }
    }
}
