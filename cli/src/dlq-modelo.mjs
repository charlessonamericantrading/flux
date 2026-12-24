/**
 * Lo que una entrada de la DLQ es y lo que hay que hacer con ella, sin red (specification/04-errors.md §3 y §4).
 * Funciones puras: cada regla se prueba sin broker.
 */

import { conDataOriginal } from "./raw.mjs";
import { canon } from "./state-model.mjs";
import { ahoraRfc3339, uuidv7 } from "./rpc-model.mjs";

const enc = new TextEncoder();
const dec = new TextDecoder("utf-8", { fatal: true });

const EXTENSIONES = ["dlqreason", "dlqattempts", "dlqconsumer", "dlqerror", "dlqtime"];

/** El evento sin sus extensiones `dlq*`; el `id` original se conserva y `data` sigue siendo el último atributo. */
export function sinExtensiones(event) {
  const limpio = { ...event };
  for (const x of EXTENSIONES) delete limpio[x];
  return limpio;
}

/**
 * `{ ttl }` para `js.publish`, según la clasificación (06-security.md §5). También al reproducir y al rescatar: sin la cabecera, un
 * evento que se prometió borrar a los 7 días viviría otros 30.
 */
export function ttlDe(event) {
  const s = canon().ttl[event?.dataclassification];
  return s === undefined ? {} : { ttl: String(s) };
}

/**
 * El `Nats-Msg-Id` de un replay. **No es el `id`**: con él, el broker descarta por duplicado todo lo reproducido a menos de 2 minutos
 * de publicarse, y la herramienta decía «republicado» (A-269). El `id` del SOBRE no cambia.
 */
export const msgIdReplay = (seqDlq, id) => `replay-${seqDlq}-${id}`;

/** El subject de destino sale del `type`, no del subject de DLQ: es la fuente fiable. */
export function destino(event) {
  const m = /^com\.flux\.([a-z0-9-]+)\.([a-z0-9-]+)\.([a-z0-9-]+)\.v([1-9][0-9]*)$/.exec(event?.type ?? "");
  if (m) return `${m[1]}.${m[2]}.v${m[4]}.${m[3]}`;
  throw new Error(`no se puede derivar el subject original de type="${event?.type}"`);
}

/**
 * ¿Se guardó sin su `data` porque no cabía (04-errors.md §3.1)? Devuelve dónde está el original. Reproducir la entrada tal cual
 * publicaría la referencia como si fuera el dato.
 */
export function dataOmitido(event) {
  const d = event?.data;
  if (d === null || typeof d !== "object" || Array.isArray(d)) return null;
  const claves = Object.keys(d).sort().join();
  return claves === "bytes,omitido,seq,stream" && d.omitido === "data" && Number.isInteger(d.seq) && /^EVT_/.test(d.stream)
    ? { stream: d.stream, seq: d.seq }
    : null;
}

// ─── Rescate de lo que murió sin llegar a la DLQ (04-errors.md §4.2) ─────────────────────────────

/** El aviso `MAX_DELIVERIES` de JetStream, o `null` si no lo es. */
export function leerAviso(a) {
  if (typeof a?.stream !== "string" || typeof a.consumer !== "string" || !Number.isInteger(a.stream_seq)) return null;
  return { stream: a.stream, consumidor: a.consumer, seq: a.stream_seq, entregas: Number.isInteger(a.deliveries) ? a.deliveries : 0 };
}

/**
 * La entrada de la DLQ de un mensaje abandonado: `{ subject, msgID, event }`, y `texto` si lleva el `data` original. Es la que habría escrito el SDK si el proceso no hubiese
 * muerto, con el mismo `Nats-Msg-Id`: si llegó a escribirla justo antes, el broker descarta esta por duplicada.
 */
export function entradaDeRescate(aviso, { subject, data: bytes }) {
  const { stream, consumidor, seq, entregas } = aviso;
  const dlq = {
    dlqreason: "retryable",
    dlqattempts: entregas,
    dlqconsumer: consumidor,
    dlqerror: `MAX_DELIVERIES: ${entregas} entregas y nadie lo confirmó: el proceso murió, o no respondió, al tratarlo`,
    dlqtime: ahoraRfc3339(),
  };
  const original = leerSobre(bytes);

  if (stream.startsWith("STATE_")) {
    // La DLQ de estado NUNCA lleva el dato, ni la firma de un dato que no está (10-state.md §6).
    const [, dom, agr, v, tenant, clave] = subject.split(".");
    const { data: _d, signkeyid: _k, signature: _s, ...sobre } = original
      ? sinExtensiones(original)
      : sobreSintetico({ tenant, clave, clasificacion: "internal" });
    return {
      subject: `dlq.state.${dom}.${agr}.${v}`,
      msgID: `dlq-${sobre.id}-${consumidor}-${seq}`,
      event: { ...sobre, ...dlq, data: { key: clave, revision: seq } },
    };
  }

  if (!original) {
    // Ni siquiera es un CloudEvent: se guarda el cuerpo tal cual, como hace un SDK con un POISON, y con su razón.
    return {
      subject: `dlq.${subject}`,
      msgID: `poison-${stream}-${consumidor}-${seq}`,
      event: {
        ...sobreSintetico({ tenant: "system", clasificacion: "confidential" }),
        ...dlq,
        dlqreason: "poison",
        data: { originalSubject: subject, rawBase64: Buffer.from(bytes).toString("base64").slice(0, 700_000), rawBytes: bytes.byteLength },
      },
    };
  }

  const { data, ...sobre } = sinExtensiones(original);
  const event = { ...sobre, ...dlq, data };
  const texto = conDataOriginal(event, dec.decode(bytes));
  const msgID = `dlq-${original.id}-${consumidor}-${seq}`;
  // El broker cuenta también las cabeceras: el `Nats-Msg-Id`, y 128 bytes para lo demás.
  const cabe = enc.encode(texto).byteLength + enc.encode(msgID).byteLength + 128 <= canon().maxMensaje;
  return {
    subject: `dlq.${subject}`,
    msgID,
    event: cabe ? event : { ...event, data: { omitido: "data", stream, seq, bytes: enc.encode(JSON.stringify(data)).byteLength } },
    ...(cabe && { texto }),
  };
}

/** Un cuerpo que es, al menos, un sobre con el que se puede trabajar. */
function leerSobre(bytes) {
  try {
    const e = JSON.parse(dec.decode(bytes));
    return e !== null && typeof e === "object" && typeof e.id === "string" && typeof e.type === "string" && "data" in e ? e : null;
  } catch {
    return null;
  }
}

function sobreSintetico({ tenant, clave, clasificacion }) {
  return {
    specversion: "1.0",
    id: uuidv7(),
    source: "/operacion/flux-cli",
    type: "com.flux.system.poison.capturado.v1",
    ...(clave !== undefined && { subject: clave, partitionkey: clave }),
    time: ahoraRfc3339(),
    datacontenttype: "application/json",
    dataschema: "https://schemas.internal/system/poison/capturado/1.0.0.json",
    correlationid: uuidv7(),
    tenantid: tenant,
    producerversion: "flux-cli",
    dataclassification: clasificacion,
  };
}
