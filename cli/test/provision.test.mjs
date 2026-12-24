/**
 * `flux provision` contra un nats-server real: lo que el manifiesto dice de más desde la v1.1 (06-security.md §3.0 y §3.8) y lo que
 * cambia en un broker que ya existe. Lo demás —permisos incluidos— lo prueba `scripts/verify-acl.mjs`.
 */

import { after, before, beforeEach, describe, test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { nanos } from "@nats-io/transport-node";

import { REQUIRE, arrancaBroker, conecta, creaEvt, detectarBroker, dormir, flux, vaciaBroker } from "./helpers.mjs";

const hay = detectarBroker();
const SUBJECT = "pedidos.pedido.v1.creado";
const DUEÑOS = [{ name: "pedidos-api", owns: ["pedidos"] }, { name: "crm-api", owns: ["clientes"] }];

if (!hay.ok) {
  if (REQUIRE) test("hay un nats-server (FLUX_REQUIRE_BROKER=1)", () => assert.fail(hay.motivo));
  else test("flux provision contra NATS real", { skip: hay.motivo }, () => {});
}

describe("flux provision contra NATS real", { skip: !hay.ok }, () => {
  let broker, conn;
  const dir = mkdtempSync(join(tmpdir(), "flux-prov-"));
  before(async () => {
    broker = await arrancaBroker();
    conn = await conecta(broker.url);
  });
  after(async () => {
    await conn?.nc.close();
    await broker?.parar();
    rmSync(dir, { recursive: true, force: true });
  });
  beforeEach(() => vaciaBroker(conn.jsm));

  const provision = (servicios, ...args) => {
    const f = join(dir, "services.json");
    writeFileSync(f, JSON.stringify({ environment: "produccion", services: [...DUEÑOS, ...servicios] }));
    return flux(broker.url, ["provision", f, ...args]);
  };
  const durables = async (stream) => {
    const out = {};
    for await (const k of conn.jsm.consumers.list(stream)) out[k.name] = k.config;
    return out;
  };
  const historia = async (n) => {
    await creaEvt(conn.jsm, "pedidos");
    for (let i = 0; i < n; i++) await conn.js.publish(SUBJECT, "{}");
  };

  test("un durable por tenant y por copia, y NUNCA el que no lleva sufijo", async () => {
    const r = await provision([
      { name: "facturacion-api", consumes: [{ subject: SUBJECT, tenants: ["globex", "acme-corp"] }] },
      { name: "tienda-web", watches: [{ contract: "clientes.cliente.v1", tenants: ["acme"], replicas: 2 }] },
    ]);
    assert.equal(r.code, 0, r.out + r.err);
    const evt = await durables("EVT_PEDIDOS");
    assert.deepEqual(Object.keys(evt).sort(), ["facturacion-api__pedidos_pedido_v1_creado__acme_corp", "facturacion-api__pedidos_pedido_v1_creado__globex"]);
    for (const c of Object.values(evt)) assert.deepEqual([c.filter_subject, c.deliver_policy], [SUBJECT, "all"]);
    const estado = await durables("STATE_CLIENTES");
    assert.deepEqual(Object.keys(estado).sort(), ["tienda-web__state_clientes_cliente_v1__acme__R0", "tienda-web__state_clientes_cliente_v1__acme__R1"]);
    for (const c of Object.values(estado)) assert.deepEqual([c.filter_subject, c.deliver_policy], ["state.clientes.cliente.v1.acme.*", "last_per_subject"]);

    const otra = await provision([
      { name: "facturacion-api", consumes: [{ subject: SUBJECT, tenants: ["globex", "acme-corp"] }] },
      { name: "tienda-web", watches: [{ contract: "clientes.cliente.v1", tenants: ["acme"], replicas: 2 }] },
    ]);
    assert.equal(otra.code, 0);
    assert.match(otra.out, /Sin cambios/);
    const d = await flux(broker.url, ["doctor"]);
    assert.equal(d.code, 0, `lo que provision crea, doctor lo da por bueno:\n${d.out}`);
    assert.doesNotMatch(d.out, /✗/);
    const resync = await flux(broker.url, ["state", "resync", "tienda-web", "clientes.cliente.v1", "--tenant", "acme", "--replica", "1"]);
    assert.equal(resync.code, 0, resync.err);
    assert.match(resync.out, /durable\s+tienda-web__state_clientes_cliente_v1__acme__R1/);
  });

  test("avisa de cuánta historia recibirá un durable nuevo, también en la simulación; con `from: new` no recibe ninguna", async () => {
    await historia(3);
    const todo = [{ name: "avisos-api", consumes: [SUBJECT] }];
    for (const extra of [["--dry-run"], []]) {
      const r = await provision(todo, ...extra);
      assert.equal(r.code, 0, r.out + r.err);
      assert.match(r.out, /avisos-api__pedidos_pedido_v1_creado[\s\S]*recibirá los 3 eventos que ya guarda el stream[\s\S]*"from": "new"/);
    }
    assert.doesNotMatch((await provision(todo)).out, /recibirá los/, "solo al crearlo");

    const nuevo = await provision([{ name: "correo-api", consumes: [{ subject: SUBJECT, from: "new" }] }]);
    assert.equal(nuevo.code, 0, nuevo.out);
    assert.doesNotMatch(nuevo.out, /recibirá los/);
    const i = await conn.jsm.consumers.info("EVT_PEDIDOS", "correo-api__pedidos_pedido_v1_creado");
    assert.deepEqual([i.config.deliver_policy, i.num_pending], ["new", 0]);
    await conn.js.publish(SUBJECT, "{}");
    // El broker confirma la publicación ANTES de sumarla a lo pendiente del durable: se espera, sin aflojar el valor.
    const pendientes = async () => (await conn.jsm.consumers.info("EVT_PEDIDOS", "correo-api__pedidos_pedido_v1_creado")).num_pending;
    for (let i = 0; i < 100 && (await pendientes()) === 0; i++) await dormir(20);
    assert.equal(await pendientes(), 1);

    const cambia = await provision([{ name: "correo-api", consumes: [SUBJECT] }]);
    assert.equal(cambia.code, 1, "un durable que ya existe no se toca: se informa");
    assert.match(cambia.out, /deliver_policy: existente new, deseado all/);
  });

  test("activa `allow_msg_ttl` en un stream de antes sin perder un mensaje, y lo demás que difiera solo lo informa", async () => {
    // Se crean una sola vez: crear, borrar y volver a crear el mismo nombre sin pausa devuelve a veces los mensajes viejos (A-279).
    const base = { storage: "file", retention: "limits", discard: "old", num_replicas: 1 };
    await conn.jsm.streams.add({ ...base, name: "EVT_PEDIDOS", subjects: ["pedidos.>"], max_age: nanos(7 * 86_400_000), duplicate_window: nanos(120_000) });
    await conn.jsm.streams.add({ ...base, name: "DLQ_PEDIDOS", subjects: ["dlq.pedidos.>"], max_age: nanos(90 * 86_400_000) });
    for (let i = 0; i < 4; i++) await conn.js.publish(SUBJECT, "{}");

    const ensayo = await provision([], "--dry-run");
    assert.match(ensayo.out, /SE AMPLIARÍA\s+EVT_PEDIDOS\s+\+ allow_msg_ttl/);
    assert.notEqual((await conn.jsm.streams.info("EVT_PEDIDOS")).config.allow_msg_ttl, true);

    const r = await provision([]);
    assert.equal(r.code, 1, "max_age difiere y no se toca");
    assert.match(r.out, /AMPLIADO\s+EVT_PEDIDOS\s+\+ allow_msg_ttl/);
    assert.match(r.out, /DIFIERE\s+EVT_PEDIDOS[\s\S]*max_age: existente 7d, deseado 30d/);
    const evt = await conn.jsm.streams.info("EVT_PEDIDOS");
    assert.deepEqual([evt.config.allow_msg_ttl, evt.state.messages, evt.config.max_age], [true, 4, nanos(7 * 86_400_000)]);
    assert.equal((await conn.jsm.streams.info("DLQ_PEDIDOS")).config.allow_msg_ttl, true);
  });

  test("crea SYS_ADVISORIES, donde JetStream deja los avisos", async () => {
    assert.equal((await provision([])).code, 0);
    const { config } = await conn.jsm.streams.info("SYS_ADVISORIES");
    assert.deepEqual(config.subjects, ["$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.>"]);
    assert.deepEqual([config.storage, config.max_age], ["file", nanos(90 * 86_400_000)]);
  });
});
