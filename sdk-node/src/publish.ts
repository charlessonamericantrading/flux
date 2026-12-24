/**
 * Publicar sin dejar la duda a quien llama.
 * Contrato normativo: specification/03-delivery.md §6
 */

import { RetryableError } from "./errors.js";
import { isNoResponders, permissionViolation } from "./security.js";

/** Lo que `publish()` espera a que vuelva la conexión antes de decir que no ha enviado nada. */
export const PUBLISH_CONNECT_WAIT_MS = 5_000;
/**
 * Lo que insiste con un acuse perdido. La mitad de `duplicate_window`: dentro de ella el broker descarta la segunda copia; más
 * allá, repetir podría guardar dos.
 */
export const PUBLISH_REPEAT_MAX_MS = 60_000;

// Sin `unref()`: quien llama está esperando este resultado, y el proceso no debe terminar antes.
const dormir = (ms: number) => new Promise<void>((r) => void setTimeout(r, ms));
const espera = (intento: number) => Math.min(100 * 2 ** Math.min(intento, 6), 5_000) + Math.random() * 250;

/** El broker contestó que NO lo guardó. Un 503 de la API no lo dice: es «ahora no puedo». */
function rechazado(e: unknown): boolean {
  if (permissionViolation(e)) return true;
  const x = e as { name?: unknown; status?: unknown } | null;
  return typeof x?.status === "number" && x.status !== 503;
}

export interface PublishContext {
  readonly subject: string;
  readonly connected: () => boolean;
  readonly closing: () => boolean;
  readonly logger: Pick<Console, "warn"> | undefined;
  /** Solo para las pruebas. */
  readonly connectWaitMs?: number;
  readonly repeatMaxMs?: number;
}

/**
 * Ejecuta `send` —un intento, SIEMPRE con los mismos bytes y el mismo `Nats-Msg-Id`— hasta saber qué ha pasado.
 *
 * Un `publish()` que falla significa «no se ha publicado». La excepción es un acuse que se pierde: el evento puede estar guardado, y
 * si la aplicación lo repitiera saldría con otro `id`, que es un segundo hecho que nadie puede deduplicar (A-267). Por eso lo repite
 * el SDK. Solo si el broker sigue sin contestar al cabo de un minuto falla, y entonces dice que no lo sabe.
 */
export async function publishUntilKnown(send: () => Promise<unknown>, ctx: PublishContext): Promise<void> {
  const inicio = Date.now();
  const conexion = async (hasta: number) => {
    while (!ctx.connected() && !ctx.closing() && Date.now() < hasta) await dormir(25);
    return ctx.connected();
  };
  if (!(await conexion(inicio + (ctx.connectWaitMs ?? PUBLISH_CONNECT_WAIT_MS)))) {
    throw new RetryableError(
      `sin conexión con el broker: NO se ha publicado nada en "${ctx.subject}". Se puede repetir sin riesgo (03-delivery.md §6).`,
      { code: "NOT_CONNECTED" },
    );
  }
  const limite = inicio + (ctx.repeatMaxMs ?? PUBLISH_REPEAT_MAX_MS);
  for (let intento = 0; ; intento++) {
    try {
      await send();
      return;
    } catch (e) {
      // «Nadie contesta» en el primer intento es que ningún stream captura el subject. En el segundo puede ser el broker todavía
      // arrancando: no dice nada del primero.
      const nadie = isNoResponders(e) || (e as { status?: unknown } | null)?.status === 503;
      if (rechazado(e) || (nadie && intento === 0)) throw e;
      if (intento === 0) {
        ctx.logger?.warn(
          `[flux] publicación en "${ctx.subject}" sin acuse (${(e as Error)?.message ?? e}): se repite con el mismo id hasta que el broker conteste`,
        );
      }
      await dormir(Math.min(espera(intento), Math.max(0, limite - Date.now())));
      if (!(await conexion(limite)) || ctx.closing() || Date.now() >= limite) {
        throw new RetryableError(
          `la publicación en "${ctx.subject}" se quedó sin acuse: PUEDE haberse publicado o no. Para poder repetirla sin crear un ` +
            `segundo hecho, publica con \`externalKey\` y \`time\`: el id será el mismo (01-envelope.md §2.6.1).`,
          { code: "PUBLISH_UNKNOWN", cause: e },
        );
      }
    }
  }
}
