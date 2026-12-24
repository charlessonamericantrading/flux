/**
 * `flux dlq replay` y `flux dlq rescue` contra un nats-server real (04-errors.md §4.1 y §4.2): que lo que la herramienta dice que ha
 * hecho sea lo que hay en el stream. Los eventos se escriben a mano, sin ningún SDK.
 */

import { after, before, beforeEach, describe, test } from "node:test";
import assert from "node:assert/strict";
import { entradaDeRescate } from "../src/dlq-modelo.mjs";
import { nanos } from "@nats-io/transport-node";

import {
  REQUIRE, arrancaBroker, conecta, creaAvisos, creaDlq, creaDurable, creaEvt, creaStreamEstado, detectarBroker, dormir, escribeEstado,
  flux, fluxVivo, vaciaBroker,
} from "./helpers.mjs";

const hay = detectarBroker();
const enc = new TextEncoder();
const dec = new TextDecoder();
const SUBJECT = "pedidos.pedido.v1.creado";
const DURABLE = "avisos-api__pedidos_pedido_v1_creado";
const MUERTO = { dlqreason: "permanent", dlqattempts: 1, dlqconsumer: DURABLE, dlqerror: "X: y", dlqtime: "2026-08-20T10:25:40.117Z" };

let n = 0;
/** Un evento, con `data` el último; `extra` va justo antes. */
const evento = ({ data = { pedidoId: "ped-abc" }, clasificacion = "internal", ...extra } = {}) => ({
  specversion: "1.0", id: `01924f8e-7c3a-7b2d-9e14-${String(++n).padStart(12, "0")}`, source: "/produccion/pedidos-api",
  type: "com.flux.pedidos.pedido.creado.v1", time: "2026-08-20T10:25:39.412Z", datacontenttype: "application/json",
  correlationid: "01924f8e-7c3a-7b2d-9e14-3f8a1c9d0e55", tenantid: "acme", producerversion: "3.4.1", dataclassification: clasificacion,
  ...extra, data,
});

if (!hay.ok) {
  if (REQUIRE) test("hay un nats-server (FLUX_REQUIRE_BROKER=1)", () => assert.fail(hay.motivo));
  else test("flux dlq contra NATS real", { skip: hay.motivo }, () => {});
}

test("la entrada de un rescate cabe en el broker CON sus cabeceras, o se guarda sin `data` (A-278)", () => {
  const MAX = 1_048_576;
  const aviso = { stream: "EVT_PEDIDOS", consumidor: "facturacion-api__pedidos_pedido_v1_creado", seq: 7, entregas: 6 };
  const evento = (n) => ({ specversion: "1.0", id: "019f0000-0000-7000-8000-000000000001", type: "com.flux.pedidos.pedido.v1.creado", dataclassification: "confidential", data: { x: "a".repeat(n) } });
  const rescata = (n) => entradaDeRescate(aviso, { subject: "pedidos.pedido.v1.creado", data: Buffer.from(JSON.stringify(evento(n))) });
  const mide = (e) => Buffer.byteLength(JSON.stringify(e.event));
  const fijo = mide(rescata(0));

  const justo = rescata(MAX - fijo); // el cuerpo mide 1 MiB, sin sitio para las cabeceras
  assert.equal(justo.event.data.omitido, "data");
  const cabe = rescata(MAX - fijo - 128 - justo.msgID.length);
  assert.equal(cabe.event.data.omitido, undefined, "si cabe, se guarda entero");
  const cabeceras = `NATS/1.0\r\nNats-Msg-Id: ${cabe.msgID}\r\nNats-TTL: 604800\r\n\r\n`.length;
  assert.ok(mide(cabe) + cabeceras <= MAX);
});

describe("flux dlq contra NATS real", { skip: !hay.ok }, () => {
  let broker, conn;
  const cli = (...args) => flux(broker.url, args);
  before(async () => {
    broker = await arrancaBroker();
    conn = await conecta(broker.url);
  });
  after(async () => {
    await conn?.nc.close();
    await broker?.parar();
  });
  beforeEach(async () => {
    await vaciaBroker(conn.jsm);
    await creaEvt(conn.jsm, "pedidos");
    await creaDlq(conn.jsm, "pedidos");
    await creaAvisos(conn.jsm);
  });

  const publica = (subject, e, msgID = e.id) => conn.js.publish(subject, enc.encode(JSON.stringify(e)), { msgID });
  const cuantos = async (s) => (await conn.jsm.streams.info(s)).state.messages;
  const mensaje = async (stream, seq) => {
    const m = await conn.jsm.streams.getMessage(stream, { seq });
    return m && { subject: m.subject, texto: dec.decode(m.data), event: JSON.parse(dec.decode(m.data)), cabecera: (k) => m.header?.get(k) };
  };
  const replay = (...args) => cli("dlq", "replay", "pedidos", "--confirm", "--yes", ...args);

  describe("replay", () => {
    test("un evento publicado hace un segundo se reproduce DE VERDAD, con su id y su caducidad (A-269)", async () => {
      const e = evento({ clasificacion: "confidential" });
      await publica(SUBJECT, e);
      await publica(`dlq.${SUBJECT}`, { ...e, data: undefined, ...MUERTO, data: e.data });
      const r = await replay();
      assert.equal(r.code, 0, r.out + r.err);
      assert.match(r.out, /1 evento\(s\) republicados/);
      assert.equal(await cuantos("EVT_PEDIDOS"), 2, "el broker lo ha guardado, no descartado");
      const m = await mensaje("EVT_PEDIDOS", 2);
      assert.equal(m.texto, JSON.stringify(e), "byte a byte el original, sin las dlq*");
      assert.equal(m.cabecera("Nats-Msg-Id"), `replay-1-${e.id}`);
      assert.equal(m.cabecera("Nats-TTL"), "604800");
    });

    test("`data` sale con los mismos bytes: un `2.0` no se convierte en `2`, y la firma sigue valiendo (A-296)", async () => {
      const data = '{"pesoKg":2.0,"b":1,"10":1E5,"x":12345678901234567890,"dlqtime":"es del dato"}';
      const con = (e) => JSON.stringify(e).replace(/"data":.*$/, `"data":${data}}`);
      const e = evento();
      await conn.js.publish(`dlq.${SUBJECT}`, enc.encode(con({ ...e, data: undefined, ...MUERTO, data: 0 })));
      const r = await replay();
      assert.equal(r.code, 0, r.out + r.err);
      assert.equal((await mensaje("EVT_PEDIDOS", 1)).texto, con(e));
    });

    test("lo que el broker descarta por duplicado NO se cuenta como republicado, y sale con 1", async () => {
      const e = evento();
      await publica(`dlq.${SUBJECT}`, { ...e, data: undefined, ...MUERTO, data: e.data });
      assert.equal((await replay()).code, 0);
      const otra = await replay();
      assert.equal(otra.code, 1, otra.out);
      assert.match(otra.out, /1 NO se ha\(n\) reproducido[\s\S]*DUPLICADO/);
      assert.doesNotMatch(otra.out, /republicados/);
      assert.equal(await cuantos("EVT_PEDIDOS"), 1);
    });

    test("un `data` omitido porque no cabía se recupera del original; si ya no está, se dice y no se publica la referencia", async () => {
      const e = evento({ data: { pedidoId: "ped-abc", nota: "x".repeat(2000) } });
      await publica(SUBJECT, e);
      const sinData = (x, seq) => ({ ...x, data: undefined, ...MUERTO, data: { omitido: "data", stream: "EVT_PEDIDOS", seq, bytes: 2030 } });
      await publica(`dlq.${SUBJECT}`, sinData(e, 1));
      await publica(`dlq.${SUBJECT}`, sinData(evento(), 99));
      const r = await replay();
      assert.equal(r.code, 1, r.out);
      assert.match(r.out, /1 evento\(s\) republicados/);
      assert.match(r.out, /el original ya no está en EVT_PEDIDOS, secuencia 99/);
      assert.equal(await cuantos("EVT_PEDIDOS"), 2);
      assert.equal((await mensaje("EVT_PEDIDOS", 2)).texto, JSON.stringify(e));
    });

    test("una entrada ilegible no impide reproducir las demás", async () => {
      await publica(`dlq.${SUBJECT}`, { ...evento(), type: "otra.cosa", ...MUERTO });
      await publica(`dlq.${SUBJECT}`, { ...evento(), ...MUERTO });
      const r = await replay();
      assert.equal(r.code, 1);
      assert.match(r.out, /no se puede derivar el subject original/);
      assert.equal(await cuantos("EVT_PEDIDOS"), 1);
    });

    test("con más entradas que --limit dice cuántas faltan", async () => {
      for (let i = 0; i < 3; i++) await publica(`dlq.${SUBJECT}`, { ...evento(), ...MUERTO });
      const r = await replay("--limit", "2");
      assert.equal(r.code, 0, r.err);
      assert.match(r.out, /solo los 2 primeros de 3/);
      assert.equal(await cuantos("EVT_PEDIDOS"), 2);
    });

    test("un fallo sale con 1: un dominio que no existe, y --confirm sin terminal ni --yes", async () => {
      for (const accion of ["ls", "inspect", "replay"]) {
        const r = await cli("dlq", accion, "pedido");
        assert.equal(r.code, 1, accion);
        assert.match(r.err, /no existe el stream DLQ_PEDIDO/);
      }
      await publica(`dlq.${SUBJECT}`, { ...evento(), ...MUERTO });
      const r = await cli("dlq", "replay", "pedidos", "--confirm");
      assert.equal(r.code, 1);
      assert.match(r.err, /añade --yes/);
      assert.equal(await cuantos("EVT_PEDIDOS"), 0);
      assert.equal((await cli("dlq", "ls", "pedidos")).code, 0);
    });
  });

  test("un rescate guarda `data` como estaba, byte a byte (A-296)", () => {
    const data = '{ "pesoKg":2.0,"b":1,"10":1E5 }';
    const aviso = { stream: "EVT_PEDIDOS", consumidor: DURABLE, seq: 7, entregas: 6 };
    const { texto, event } = entradaDeRescate(aviso, { subject: SUBJECT, data: enc.encode(JSON.stringify(evento({ data: 0 })).replace(/0}$/, `${data}}`)) });
    assert.ok(texto.endsWith(`,"data":${data}}`), texto);
    assert.deepEqual(JSON.parse(texto), event);
  });

  describe("rescue", () => {
    /** Entrega `veces` el mensaje sin confirmarlo, como un proceso que muere al tratarlo, y espera el aviso de JetStream. */
    async function abandona(stream, durable, filtro, veces = 2) {
      await creaDurable(conn.jsm, stream, durable, filtro, { ack_wait: nanos(400), backoff: undefined, max_deliver: veces, deliver_policy: "all" });
      const antes = await cuantos("SYS_ADVISORIES");
      const k = await conn.js.consumers.get(stream, durable);
      for (let i = 0; i < 60 && (await cuantos("SYS_ADVISORIES")) === antes; i++) {
        for await (const _ of await k.fetch({ max_messages: 1, expires: 1000 })) void _;
      }
      assert.equal(await cuantos("SYS_ADVISORIES"), antes + 1, "JetStream avisa de que lo abandona");
    }

    test("un evento cuyo proceso murió: doctor falla, rescue lo pasa a la DLQ, replay lo devuelve (A-270)", async () => {
      const e = evento({ clasificacion: "restricted" });
      await publica(SUBJECT, e);
      await abandona("EVT_PEDIDOS", DURABLE, SUBJECT);
      assert.equal(await cuantos("DLQ_PEDIDOS"), 0, "sin rescate no hay ningún rastro en la DLQ");
      const antes = await cli("doctor");
      assert.equal(antes.code, 1);
      assert.match(antes.out, /SYS_ADVISORIES\s+1 evento\(s\) abandonados sin rescatar/);

      const ensayo = await cli("dlq", "rescue", "--dry-run");
      assert.equal(ensayo.code, 0);
      assert.match(ensayo.out, /se copiaría a dlq\.pedidos/);
      assert.equal((await cuantos("DLQ_PEDIDOS")) + (await cuantos("SYS_ADVISORIES")), 1, "la simulación no cambia nada");

      const r = await cli("dlq", "rescue");
      assert.equal(r.code, 0, r.out + r.err);
      const m = await mensaje("DLQ_PEDIDOS", 1);
      assert.equal(m.subject, `dlq.${SUBJECT}`);
      assert.equal(m.cabecera("Nats-Msg-Id"), `dlq-${e.id}-${DURABLE}-1`);
      assert.equal(m.cabecera("Nats-TTL"), "86400");
      const { dlqtime, dlqerror, ...resto } = m.event;
      assert.match(dlqerror, /^MAX_DELIVERIES: 2 entregas/);
      assert.match(dlqtime, /^\d{4}-.*Z$/);
      assert.deepEqual(resto, { ...e, dlqreason: "retryable", dlqattempts: 2, dlqconsumer: DURABLE });
      assert.equal(Object.keys(m.event).at(-1), "data", "`data` va el último");

      assert.equal(await cuantos("SYS_ADVISORIES"), 0);
      assert.doesNotMatch((await cli("doctor")).out, /sin rescatar/);
      assert.match((await cli("dlq", "rescue")).out, /no hay avisos/);
      assert.equal((await replay()).code, 0);
      assert.equal(await cuantos("EVT_PEDIDOS"), 2);
    });

    test("de un estado se guarda la clave y la revisión, nunca el dato; si ya lo sustituyó otro valor no hay nada que rescatar", async () => {
      await creaStreamEstado(conn.jsm, "clientes");
      await creaDlq(conn.jsm, "clientes");
      const pon = (clave, version) => escribeEstado(conn, { contrato: "clientes.cliente.v1", tenant: "acme", clave, version });
      await pon("cli-abc", 1);
      await abandona("STATE_CLIENTES", "a-web__state_clientes_cliente_v1", "state.clientes.cliente.v1.acme.*");
      const r = await cli("dlq", "rescue");
      assert.equal(r.code, 0, r.out + r.err);
      const m = await mensaje("DLQ_CLIENTES", 1);
      assert.equal(m.subject, "dlq.state.clientes.cliente.v1");
      assert.deepEqual(m.event.data, { key: "cli-abc", revision: 1 });
      assert.doesNotMatch(m.texto, /example\.com/);

      await pon("cli-def", 1);
      await abandona("STATE_CLIENTES", "b-web__state_clientes_cliente_v1", "state.clientes.cliente.v1.acme.cli-def");
      await pon("cli-def", 2);
      const s = await cli("dlq", "rescue");
      assert.equal(s.code, 0);
      assert.match(s.out, /un valor más nuevo lo sustituyó/);
      assert.equal(await cuantos("DLQ_CLIENTES"), 1);
    });

    test("un evento que ya no existe se dice PERDIDO y sale con 1; uno que no se pudo copiar conserva su aviso", async () => {
      await publica(SUBJECT, evento());
      await abandona("EVT_PEDIDOS", DURABLE, SUBJECT);
      await conn.jsm.streams.delete("DLQ_PEDIDOS");
      const sinDlq = await cli("dlq", "rescue");
      assert.equal(sinDlq.code, 1);
      assert.match(sinDlq.err, /no se pudo rescatar[\s\S]*El aviso se conserva/);
      assert.equal(await cuantos("SYS_ADVISORIES"), 1);

      await conn.jsm.streams.deleteMessage("EVT_PEDIDOS", 1);
      const ido = await cli("dlq", "rescue");
      assert.equal(ido.code, 1);
      assert.match(ido.out, /PERDIDO/);
      assert.equal(await cuantos("SYS_ADVISORIES"), 0);
    });

    test("un cuerpo que no es un evento se guarda entero, como POISON", async () => {
      await conn.js.publish(SUBJECT, enc.encode("{esto no es json"));
      await abandona("EVT_PEDIDOS", DURABLE, SUBJECT);
      assert.equal((await cli("dlq", "rescue")).code, 0);
      const { event, cabecera } = await mensaje("DLQ_PEDIDOS", 1);
      assert.equal(event.dlqreason, "poison");
      assert.equal(event.dataclassification, "confidential", "no se sabe qué hay dentro");
      assert.equal(cabecera("Nats-TTL"), "604800");
      assert.equal(Buffer.from(event.data.rawBase64, "base64").toString(), "{esto no es json");
    });

    test("--watch rescata lo que llega después de arrancar", async () => {
      const vivo = fluxVivo(broker.url, ["dlq", "rescue", "--watch"]);
      try {
        assert.ok(await vivo.hasta((o) => /vigilando SYS_ADVISORIES/.test(o.out)), vivo.salida.err);
        await dormir(300);
        await publica(SUBJECT, evento());
        await abandona("EVT_PEDIDOS", DURABLE, SUBJECT);
        assert.ok(await vivo.hasta((o) => /→ dlq\.pedidos\.pedido\.v1\.creado/.test(o.out), 15_000), vivo.salida.out + vivo.salida.err);
        assert.equal(await cuantos("DLQ_PEDIDOS"), 1);
      } finally {
        await vivo.parar();
      }
    });

    test("sin SYS_ADVISORIES, rescue y doctor fallan y dicen cómo se arregla", async () => {
      await conn.jsm.streams.delete("SYS_ADVISORIES");
      const r = await cli("dlq", "rescue");
      assert.equal(r.code, 1);
      assert.match(r.err, /flux provision/);
      const d = await cli("doctor");
      assert.equal(d.code, 1);
      assert.match(d.out, /SYS_ADVISORIES\s+no existe/);
    });
  });
});
