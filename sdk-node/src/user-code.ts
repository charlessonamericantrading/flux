/**
 * El código del usuario que el SDK llama mientras resuelve un evento —métricas, avisos y reglas del clasificador— no decide qué pasa
 * con ese evento: si lanza, se dice en el log y el evento sigue su curso — 04-errors.md §3.2.
 */

import type { ConnectOptions } from "./client.js";

const motivo = (e: unknown) => (e instanceof Error ? e.message : String(e));

/** `f`, sin que pueda lanzar. Devuelve `undefined` si lanzó: para una regla del clasificador, eso es ceder. */
function aislada<A extends unknown[], R>(nombre: string, f: (...a: A) => R, logger: ConnectOptions["logger"]): (...a: A) => R | undefined {
  let fallos = 0;
  const avisa = (e: unknown) => {
    // Una métrica rota lanza en cada evento: el primer aviso basta, y uno de cada mil recuerda que sigue rota.
    if (fallos++ % 1000 === 0) logger?.error(`[flux] ${nombre} lanzó y se ignora (el evento sigue su curso): ${motivo(e)}`);
  };
  return (...a) => {
    try {
      const r = f(...a);
      // Una función `async` cabe donde se espera `void`; su rechazo, sin nadie escuchando, tumbaría el proceso.
      if (r instanceof Promise) r.catch(avisa);
      return r;
    } catch (e) {
      avisa(e);
      return undefined;
    }
  };
}

/** Las mismas opciones, con todo ese código aislado. */
export function isolateUserCode(opts: ConnectOptions): ConnectOptions {
  const { logger, metrics, onPoison, onDlq, signing, classifier } = opts;
  const envueltas = new Map<PropertyKey, unknown>();
  return {
    ...opts,
    ...(onPoison && { onPoison: aislada("onPoison", onPoison, logger) }),
    ...(onDlq && { onDlq: aislada("onDlq", onDlq, logger) }),
    ...(signing?.onFailure && { signing: { ...signing, onFailure: aislada("signing.onFailure", signing.onFailure, logger) } }),
    ...(classifier?.rules && {
      classifier: { ...classifier, rules: classifier.rules.map((r, i) => aislada(`la regla ${i} del clasificador`, r, logger)) },
    }),
    ...(metrics && {
      metrics: new Proxy(metrics, {
        get(m, k) {
          const v = Reflect.get(m, k, m) as unknown;
          if (typeof v !== "function") return v;
          if (!envueltas.has(k)) envueltas.set(k, aislada(`metrics.${String(k)}`, v.bind(m), logger));
          return envueltas.get(k);
        },
      }),
    }),
  };
}

/**
 * Un handler que no es una función se rechaza al suscribirse. Sin esto —basta con dar las opciones y el handler al revés, desde
 * JavaScript— el durable se crea, cada evento falla y la historia entera acaba en la DLQ (A-331).
 */
export function assertHandler(handler: unknown, firma: string): void {
  if (typeof handler === "function") return;
  throw new TypeError(`${firma}: el handler debe ser una función, y llegó ${handler === null ? "null" : typeof handler}.`);
}
