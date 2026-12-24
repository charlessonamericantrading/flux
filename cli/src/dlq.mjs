/**
 * `flux dlq` — triar y reproducir eventos muertos.
 *
 * "Una DLQ que nadie mira es una pérdida de datos con pasos extra" (04-errors.md §4).
 * Estos comandos existen para que mirarla sea barato.
 *
 * Todos devuelven el código de salida: lo que falla sale con 1, para que lo vea un script y no solo una persona.
 */

import { setTimeout as esperar } from "node:timers/promises";
import { createInterface } from "node:readline/promises";
import { c, OK, FAIL, WARN, fmtAge, reasonColor, table } from "./ui.mjs";
import { conDataOriginal } from "./raw.mjs";
import { canon, resumenDlqEstado } from "./state-model.mjs";
import { dataOmitido, destino, entradaDeRescate, leerAviso, msgIdReplay, sinExtensiones, ttlDe } from "./dlq-modelo.mjs";

const dec = new TextDecoder();

/**
 * Lee la DLQ sin consumirla: un consumidor efímero no altera el estado de nadie. `null` si el stream no existe —y solo entonces: un
 * permiso denegado no es «no existe»—. La lista lleva en `total` cuántos hay, que pueden ser más que `limit`.
 */
async function readDlq(js, jsm, stream, { limit = 500, subject } = {}) {
  let info;
  try {
    info = await jsm.streams.info(stream);
  } catch (e) {
    if (e?.status === 404) return null;
    throw e;
  }
  if (info.state.messages === 0) return [];

  const consumer = await jsm.consumers.add(stream, {
    ack_policy: "none",          // efímero y de solo lectura
    deliver_policy: "all",
    replay_policy: "instant",
    inactive_threshold: 30 * 1e9,
    ...(subject && { filter_subject: subject }),
  });

  const events = [];
  events.total = consumer.num_pending;
  try {
    // Se piden los que HAY (`num_pending` del consumidor recién creado, con su filtro), no
    // `limit`: un fetch de 500 sobre una DLQ de 3 espera su `expires` entero (5 s) por si llegan más.
    const hay = Math.min(limit, consumer.num_pending);
    if (hay === 0) return events;
    const c2 = await js.consumers.get(stream, consumer.name);
    const batch = await c2.fetch({ max_messages: hay, expires: 5000 });
    for await (const m of batch) {
      try {
        const json = dec.decode(m.data);
        events.push({ seq: m.seq, subject: m.subject, event: JSON.parse(json), json });
      } catch {
        events.push({ seq: m.seq, subject: m.subject, event: null, raw: dec.decode(m.data) });
      }
      if (events.length >= limit) break;
    }
  } finally {
    await jsm.consumers.delete(stream, consumer.name).catch(() => {});
  }
  return events;
}

// ─── ls ──────────────────────────────────────────────────────────────────────

export async function dlqList(js, jsm, domain, { limit }) {
  const stream = `DLQ_${domain.replace(/-/g, "_").toUpperCase()}`;
  const events = await readDlq(js, jsm, stream, { limit });

  if (events === null) return noExisteStream(stream);
  if (events.length === 0) return console.log(`${OK} ${stream} está vacía`), 0;

  // Agrupar por (subject, razón, código de error): un incidente produce N eventos
  // idénticos, y verlos uno a uno esconde que son el mismo problema.
  const grupos = new Map();
  for (const { subject, event } of events) {
    const reason = event?.dlqreason ?? "?";
    const code = (event?.dlqerror ?? "").split(":")[0] || "?";
    const key = `${subject}|${reason}|${code}`;
    const g = grupos.get(key) ?? {
      subject, reason, code, count: 0, primero: null, ultimo: null, attempts: new Set(),
    };
    g.count++;
    if (event?.dlqattempts !== undefined) g.attempts.add(event.dlqattempts);
    const t = event?.dlqtime;
    if (t) {
      if (!g.primero || t < g.primero) g.primero = t;
      if (!g.ultimo || t > g.ultimo) g.ultimo = t;
    }
    grupos.set(key, g);
  }

  const rows = [...grupos.values()]
    .sort((a, b) => b.count - a.count)
    .map((g) => [
      String(g.count),
      reasonColor(g.reason)(g.reason),
      g.subject.replace(/^dlq\./, ""),
      g.code,
      [...g.attempts].sort().join(","),
      g.ultimo ? fmtAge(g.ultimo) : c.gray("?"),
    ]);

  console.log(table(rows, ["N", "RAZÓN", "SUBJECT", "CÓDIGO", "INTENTOS", "ÚLTIMO"]));
  console.log(
    c.gray(
      `\n${events.length} evento(s) leídos de ${stream}. ` +
        `Detalle: flux dlq inspect ${domain} --subject <subject>`,
    ),
  );
  avisarSiFaltan(events);

  const poison = [...grupos.values()].filter((g) => g.reason === "poison");
  if (poison.length) {
    console.log(
      `\n${FAIL} ${c.magenta("POISON detectado")} — casi siempre significa que un productor ` +
        `está roto o que alguien publicó a mano en el subject equivocado (04-errors.md §1.3)`,
    );
  }
  return 0;
}

/** Lo que no se ha leído se DICE: «500 reproducidos» de 3 000 se leía como «todos». */
function avisarSiFaltan(events) {
  if (events.total > events.length) console.log(`${WARN} solo los ${events.length} primeros de ${events.total}: usa --limit ${events.total} para verlos todos`);
}

function noExisteStream(stream) {
  console.error(`${FAIL} no existe el stream ${stream}: ¿el dominio está bien escrito? ¿se aprovisionó (\`flux provision\`)?`);
  return 1;
}

// ─── inspect ─────────────────────────────────────────────────────────────────

export async function dlqInspect(js, jsm, domain, { subject, limit, showData }) {
  const stream = `DLQ_${domain.replace(/-/g, "_").toUpperCase()}`;
  const events = await readDlq(js, jsm, stream, {
    limit,
    subject: subject ? (subject.startsWith("dlq.") ? subject : `dlq.${subject}`) : undefined,
  });

  if (events === null) return noExisteStream(stream);
  if (!events.length) return console.log(`${OK} nada que inspeccionar en ${stream}`), 0;

  for (const { seq, subject: s, event, raw } of events) {
    console.log(c.bold(`\n─── seq ${seq}  ${s} ───`));
    if (!event) {
      console.log(`${FAIL} no es JSON: ${c.gray(raw?.slice(0, 200))}`);
      continue;
    }
    const rc = reasonColor(event.dlqreason);
    console.log(`  razón       ${rc(event.dlqreason)}  tras ${event.dlqattempts} intento(s)`);
    console.log(`  error       ${event.dlqerror ?? c.gray("—")}`);
    console.log(`  consumidor  ${event.dlqconsumer ?? c.gray("—")}`);
    console.log(`  id          ${event.id}  ${c.gray(fmtAge(event.dlqtime ?? event.time))}`);
    console.log(`  correlation ${event.correlationid ?? c.gray("—")}`);
    console.log(`  productor   ${event.source} ${c.gray(`v${event.producerversion ?? "?"}`)}`);
    if (s.startsWith("dlq.state.")) {
      // DLQ de estado: su `data` es { key, revision } (10-state.md §6), no el dato, así que se
      // enseña aunque el sobre conserve `confidential`; y se da la ÚNICA recuperación válida.
      const r = resumenDlqEstado(event);
      console.log(
        r.ok
          ? `  estado      clave ${c.bold(r.key)} · revisión ${r.revision} · tenant ${event.tenantid ?? "?"}`
          : `  estado      ${c.red(`data con campos de más (${r.extra.join(", ")}): viola 10-state.md §6, no se imprime`)}`,
      );
      const servicio = (event.dlqconsumer ?? "").split("__")[0];
      console.log(
        c.gray(
          `  recuperar   flux state resync ${servicio || "<servicio>"} ${s.replace(/^dlq\.state\./, "")}` +
            `${event.tenantid ? ` --tenant ${event.tenantid}` : ""}   (el estado no se reproduce: dlq replay lo rechaza)`,
        ),
      );
    } else if (!showData && (event.dataclassification === "restricted" || event.dataclassification === "confidential")) {
      // No se imprime el payload de datos sensibles: la terminal acaba en un log. (`--show-data`
      // se anunciaba aquí pero la función no lo leía: nunca llegaba a imprimirse.)
      console.log(
        `  data        ${c.yellow(`[oculto: dataclassification=${event.dataclassification}]`)} ` +
          c.gray("usa --show-data si de verdad lo necesitas"),
      );
    } else {
      console.log(`  data        ${JSON.stringify(event.data)}`);
    }
  }
  return 0;
}

// ─── replay ──────────────────────────────────────────────────────────────────

/**
 * El estado NO se reproduce desde la DLQ (10-state.md §6, PLAN 2.5): republicar un valor viejo
 * pisaría uno más nuevo —la DLQ guarda el FALLO, no el estado—, y ahora ni siquiera tiene el
 * dato (su `data` es `{ key, revision }`). La recuperación es `flux state resync`, que entrega
 * de nuevo el último valor de cada clave por el camino normal: lo ACTUAL, no lo que había
 * cuando falló.
 *
 * Sin esto, `replay` derivaría el destino de `type` y publicaría
 * `state.clientes.v1.cliente`: una clave fantasma en el stream de estado.
 */
const MENSAJE_ESTADO =
  "dlq replay no reproduce estado (dlq.state.>)\n" +
  "  Republicar un valor viejo pisaría uno nuevo, y la DLQ de estado ni siquiera lo guarda:\n" +
  "  su data es { key, revision }, no el dato (10-state.md §6).\n" +
  "  Para recuperar un observador que perdió su copia:\n" +
  "    flux state resync <servicio> <contrato> [--tenant t]\n" +
  "  Entrega otra vez el último valor de cada clave por el camino normal: aplica lo ACTUAL.";

const esDeEstado = (event, subject) =>
  /^dlq\.state\./.test(subject ?? "") || /^com\.flux\.state\./.test(event?.type ?? "");

export async function dlqReplay(js, jsm, domain, { subject, limit, confirm, yes }) {
  // Antes de leer nada: ni `--subject dlq.state.…` / `state.…`, ni el «dominio» `state`.
  if (domain === "state" || /^(dlq\.)?state(\.|$)/.test(subject ?? "")) throw new Error(MENSAJE_ESTADO);

  const stream = `DLQ_${domain.replace(/-/g, "_").toUpperCase()}`;
  // Sin --subject se reproduce `dlq.<dominio>.>` y NO el stream entero: un DLQ_<DOM> de un
  // dominio con estado captura además `dlq.state.<dom>.>`, que no se reproduce.
  const filtro = subject
    ? subject.startsWith("dlq.") ? subject : `dlq.${subject}`
    : `dlq.${domain}.>`;

  const events = await readDlq(js, jsm, stream, { limit, subject: filtro });

  // Los mensajes de estado que haya en esta DLQ se NOMBRAN, no se callan: quien reproduce «todo»
  // debe saber que hay observadores con fallos pendientes que esto no arregla.
  let deEstado = events?.filter((e) => esDeEstado(e.event, e.subject)).length ?? 0;
  if (!subject) {
    const i = await jsm.streams
      .info(stream, { subjects_filter: `dlq.state.${domain}.>` })
      .catch(() => null);
    deEstado += Object.values(i?.state.subjects ?? {}).reduce((a, n) => a + n, 0);
  }
  if (deEstado) {
    console.log(
      `${WARN} ${deEstado} mensaje(s) de la DLQ de estado (dlq.state.${domain}.>) NO se reproducen: ` +
        `${c.cyan("flux state resync <servicio> <contrato> [--tenant t]")} recupera lo actual (10-state.md §6)`,
    );
  }

  if (events === null) return noExisteStream(stream);
  if (!events.length) return console.log(`${OK} nada que reproducir en ${stream}`), 0;

  avisarSiFaltan(events);
  const poison = events.filter((e) => !e.event || e.event.dlqreason === "poison").length;
  const reproducibles = [];
  const fallos = [];
  for (const { seq, event, json, subject: s } of events) {
    if (!event || event.dlqreason === "poison" || esDeEstado(event, s)) continue;
    try {
      reproducibles.push({ seq, event, json, dest: destino(event) });
    } catch (e) {
      fallos.push({ id: event.id, error: e.message }); // uno ilegible no impide reproducir los demás
    }
  }

  console.log(
    `${reproducibles.length} evento(s) reproducibles` +
      (poison ? c.gray(`, ${poison} POISON omitido(s) — no son eventos válidos`) : ""),
  );

  const porSubject = new Map();
  for (const { dest } of reproducibles) porSubject.set(dest, (porSubject.get(dest) ?? 0) + 1);
  for (const [s, n] of porSubject) console.log(`  ${String(n).padStart(5)} → ${s}`);

  if (!confirm) {
    console.log(
      `\n${c.bold("Simulación.")} Nada se ha publicado. Para ejecutarlo de verdad:\n` +
        `  ${c.cyan(`flux dlq replay ${domain}${subject ? ` --subject ${subject}` : ""} --confirm`)}`,
    );
    return informarFallos(fallos);
  }
  if (!reproducibles.length) return informarFallos(fallos);

  // Las dos comprobaciones que 04-errors.md §4.1 exige antes de reproducir. Son
  // preguntas que solo un humano puede responder, así que se preguntan.
  if (!yes) {
    if (!process.stdin.isTTY) {
      console.error(`${FAIL} sin terminal interactiva no se puede pedir confirmación: añade --yes si de verdad quieres ejecutarlo.`);
      return 1;
    }
    console.log(
      `\n${c.bold("Antes de reproducir:")}\n` +
        `  1. ¿Se ha arreglado la causa? Reproducir contra el mismo bug devuelve\n` +
        `     los eventos a la DLQ y ensucia el rastro.\n` +
        `  2. ¿El consumidor es idempotente para estos id? El replay CONSERVA el id\n` +
        `     original; si el handler llegó a aplicar un efecto parcial, la tabla de\n` +
        `     eventos procesados es lo único que impide duplicarlo.`,
    );
    const rl = createInterface({ input: process.stdin, output: process.stdout });
    const r = await rl.question(`\nPublicar ${reproducibles.length} evento(s)? [escribe "si"] `);
    rl.close();
    if (r.trim().toLowerCase() !== "si") return console.log(`${WARN} cancelado`), 1;
  }

  let ok = 0;
  const enc = new TextEncoder();
  for (const { seq, event, json, dest } of reproducibles) {
    try {
      const bytes = await originalOmitido(jsm, event);
      // El `id` del sobre es el ORIGINAL: regenerarlo rompería la idempotencia de todos los consumidores aguas abajo y
      // convertiría una recuperación en un incidente nuevo. El `Nats-Msg-Id` no puede serlo — 04-errors.md §4.1.
      const acuse = await js.publish(dest, bytes ?? enc.encode(conDataOriginal(sinExtensiones(event), json)), {
        msgID: msgIdReplay(seq, event.id),
        ...ttlDe(event),
      });
      if (acuse.duplicate) throw new Error("el broker lo descartó por DUPLICADO: ya se reprodujo hace menos de 2 minutos");
      ok++;
    } catch (e) {
      fallos.push({ id: event.id, error: e.message });
    }
  }

  if (ok) console.log(`\n${OK} ${ok} evento(s) republicados conservando su id original`);
  const codigo = informarFallos(fallos);
  console.log(
    c.gray(
      "\nLos originales siguen en la DLQ: este comando copia, no mueve. Bórralos con\n" +
        `  nats stream purge ${stream} --subject '<subject>'  cuando confirmes que se procesaron.`,
    ),
  );
  return codigo;
}

function informarFallos(fallos) {
  if (!fallos.length) return 0;
  console.log(`\n${FAIL} ${fallos.length} NO se ha(n) reproducido:`);
  for (const f of fallos.slice(0, 10)) console.log(`  ${f.id}  ${f.error}`);
  if (fallos.length > 10) console.log(c.gray(`  … y ${fallos.length - 10} más`));
  return 1;
}

/** Los bytes del evento original si la DLQ lo guardó sin su `data` porque no cabía; `null` si la entrada está completa. */
async function originalOmitido(jsm, event) {
  const donde = dataOmitido(event);
  if (!donde) return null;
  const m = await jsm.streams.getMessage(donde.stream, { seq: donde.seq });
  let id;
  try {
    id = JSON.parse(dec.decode(m.data)).id;
  } catch {
    id = undefined;
  }
  if (id !== event.id) throw new Error(`la DLQ lo guardó sin su data (no cabía) y el original ya no está en ${donde.stream}, secuencia ${donde.seq}`);
  return m.data;
}

// ─── rescue ──────────────────────────────────────────────────────────────────

const PAUSA_WATCH_MS = 10_000;

/**
 * `flux dlq rescue`: copia a la DLQ los mensajes que agotaron sus entregas sin que nadie los confirmara (04-errors.md §4.2).
 *
 * Si lo que falla es el PROCESO —se queda sin memoria al leer ese evento—, nadie escribe en la DLQ: tras la sexta muerte
 * JetStream lo abandona y solo queda un aviso en `SYS_ADVISORIES`. Un aviso resuelto se BORRA: lo que hay en el stream es
 * siempre lo pendiente, y `flux doctor` falla mientras quede alguno. Si no se consigue copiar, el aviso se queda.
 *
 * Ejecuta sin preguntar: copia, no publica nada que nadie vaya a consumir, y su sitio es un cron o un `--watch`.
 */
export async function dlqRescue({ nc, js, jsm }, { watch, dryRun } = {}) {
  let cerrada = false;
  nc.closed().then(() => (cerrada = true));
  if (watch) console.log(`${OK} vigilando ${canon().avisos} cada ${PAUSA_WATCH_MS / 1000} s · ${c.gray("Ctrl+C para salir")}`);
  for (;;) {
    let codigo;
    try {
      codigo = await pasadaDeRescate(js, jsm, { dryRun, silencio: watch });
    } catch (e) {
      if (!watch) throw e;
      console.error(`${FAIL} ${e.message}`); // un corte se pasa: la próxima vuelta lo reintenta
    }
    if (!watch) return codigo;
    await esperar(PAUSA_WATCH_MS);
    if (cerrada) return console.error(`${FAIL} la conexión con el broker se cerró`), 1;
  }
}

async function pasadaDeRescate(js, jsm, { dryRun, silencio }) {
  const stream = canon().avisos;
  const avisos = await readDlq(js, jsm, stream, { limit: 10_000 });
  if (avisos === null) {
    throw new Error(`no existe ${stream}: sin él, los avisos de los eventos abandonados se pierden. Créalo con \`flux provision\` (02-naming.md §3.4)`);
  }
  if (!avisos.length) {
    if (!silencio) console.log(`${OK} no hay avisos en ${stream}: ningún evento se ha quedado sin procesar en silencio`);
    return 0;
  }

  let mal = 0;
  for (const { seq, event } of avisos) {
    const aviso = leerAviso(event);
    try {
      const r = aviso ? await rescatar(js, jsm, aviso, dryRun) : { icono: WARN, texto: "no es un aviso MAX_DELIVERIES: se descarta" };
      if (r.icono === FAIL) mal++;
      console.log(`  ${r.icono} ${aviso ? `${aviso.stream} seq ${aviso.seq}  ${aviso.consumidor}` : `aviso ${seq}`}  ${r.texto}`);
      if (!dryRun) await jsm.streams.deleteMessage(stream, seq);
    } catch (e) {
      mal++;
      console.error(`  ${FAIL} ${aviso.stream} seq ${aviso.seq}  ${aviso.consumidor}  no se pudo rescatar: ${e.message}. El aviso se conserva`);
    }
  }
  if (dryRun) console.log(`\n${c.bold("Simulación.")} No se ha copiado ni borrado nada.`);
  return mal ? 1 : 0;
}

/** Qué se hace con UN aviso. Lanza si no se pudo copiar (el aviso se conserva); `FAIL` es una pérdida que ya no tiene arreglo. */
async function rescatar(js, jsm, aviso, dryRun) {
  if (aviso.stream.startsWith("DLQ_")) return { icono: WARN, texto: "es una entrada de la DLQ que nadie confirma: sigue ahí, revísala con `flux dlq ls`" };
  const estado = aviso.stream.startsWith("STATE_");
  if (!estado && !aviso.stream.startsWith("EVT_")) return { icono: WARN, texto: "no es un stream de flux: se descarta el aviso" };

  const m = await jsm.streams.getMessage(aviso.stream, { seq: aviso.seq });
  if (!m) {
    return estado
      ? { icono: OK, texto: "un valor más nuevo lo sustituyó: el observador ya lo recibirá" }
      : { icono: FAIL, texto: "el evento ya no existe (caducó o se borró): PERDIDO" };
  }
  const { subject, msgID, event, texto } = entradaDeRescate(aviso, m);
  if (dryRun) return { icono: c.cyan("·"), texto: `se copiaría a ${subject}` };
  const acuse = await js.publish(subject, new TextEncoder().encode(texto ?? JSON.stringify(event)), { msgID, ...(estado ? {} : ttlDe(event)) });
  return { icono: OK, texto: acuse.duplicate ? `ya estaba en ${subject}` : `→ ${subject}` };
}
