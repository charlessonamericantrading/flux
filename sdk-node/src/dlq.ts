/**
 * Guardar un mensaje muerto sin perderlo.
 * Contrato normativo: specification/04-errors.md §3.1
 */

import { CONSUMER_DEFAULTS, MAX_MESSAGE_BYTES } from "./protocol.js";
import type { FluxEvent } from "./envelope.js";
import { aJson } from "./raw.js";
import { dormirSinRetener } from "./pull.js";

const RETRY_MIN_MS = 250;
const RETRY_MAX_MS = 5_000;
/** En una entrega que no es la última basta con esto: si la DLQ sigue sin contestar, el mensaje se reentrega. */
const NOT_LAST_BUDGET_MS = 15_000;

/**
 * El `Nats-Msg-Id` de una entrada de la DLQ. Lleva la **secuencia** del mensaje: sin ella, un evento reproducido que vuelve
 * a fallar en menos de 2 minutos se descarta por duplicado del primero y su segundo fallo no queda en ninguna parte.
 */
export function dlqMsgId(id: string, consumer: string, streamSequence: number): string {
  return `dlq-${id}-${consumer}-${streamSequence}`;
}

/** Lo que ocupan las cabeceras además del `Nats-Msg-Id`: la línea de versión, los nombres y `Nats-TTL`. */
const HEADER_ROOM = 128;

/**
 * Un evento que con sus extensiones `dlq*` ya no cabe en el broker se guarda sin su `data`, con la referencia a dónde está
 * el original. `publish()` deja sitio para ellas, así que solo ocurre con un productor que no lo hace.
 *
 * El broker cuenta las cabeceras dentro de su `max_payload`: una copia que solo cupiera sin ellas no entraría nunca (A-278).
 */
export function fitDlqEvent(
  event: FluxEvent,
  from: { stream: string; seq: number },
  msgID: string,
  maxPayload: number | undefined,
): FluxEvent {
  const limite = Math.min(MAX_MESSAGE_BYTES, maxPayload ?? MAX_MESSAGE_BYTES) - HEADER_ROOM - Buffer.byteLength(msgID);
  if (Buffer.byteLength(aJson(event)) <= limite) return event;
  return {
    ...event, // `data` conserva su sitio, que es el último
    data: { omitido: "data", stream: from.stream, seq: from.seq, bytes: Buffer.byteLength(JSON.stringify(event.data)) },
  };
}

/**
 * Publica en la DLQ insistiendo, mientras el bucle de consumo mantiene vivo el mensaje con `WIP`. Devuelve si lo consiguió.
 *
 * En la **última** entrega JetStream no va a repetir: no confirmar y esperar es perder el evento, y el log decía «se
 * reentregará» (A-268). Ahí se insiste hasta conseguirlo o hasta que el servicio se pare. Ese consumo no avanza mientras
 * tanto, y es a propósito: parar es mejor que perder.
 */
export async function storeInDlq(
  store: () => Promise<unknown>,
  ctx: {
    /** Qué se guarda, para el log. Sin valores de `data`. */
    readonly que: string;
    readonly attempt: number;
    readonly stopped: () => boolean;
    readonly logger: Pick<Console, "warn" | "error"> | undefined;
  },
): Promise<boolean> {
  const ultima = ctx.attempt >= CONSUMER_DEFAULTS.maxDeliver;
  const inicio = Date.now();
  for (let intento = 1; ; intento++) {
    try {
      await store();
      if (intento > 1) ctx.logger?.warn(`[flux] ${ctx.que}: guardado en la DLQ al intento ${intento}.`);
      return true;
    } catch (e) {
      const motivo = e instanceof Error ? e.message : String(e);
      const rendirse = ctx.stopped() || (!ultima && Date.now() - inicio >= NOT_LAST_BUDGET_MS);
      if (intento === 1 || intento % 10 === 0 || rendirse) {
        ctx.logger?.error(
          `[flux] no se pudo publicar en la DLQ ${ctx.que} (intento ${intento}): ${motivo}. ` +
            (!ultima
              ? "El mensaje NO se termina; se reentregará."
              : rendirse
                ? "Era la ÚLTIMA entrega y el servicio se está parando: JetStream no lo repetirá. Recupéralo con `flux dlq rescue`."
                : "Es la ÚLTIMA entrega y JetStream no lo repetirá: se sigue intentando, y este consumo no avanza hasta conseguirlo."),
        );
      }
      if (rendirse) return false;
      await dormirSinRetener(Math.min(RETRY_MAX_MS, RETRY_MIN_MS * 2 ** Math.min(intento - 1, 5)));
    }
  }
}
