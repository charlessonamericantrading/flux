import assert from "node:assert/strict";
import { test } from "node:test";
import { publishUntilKnown } from "../src/publish.js";

const base = { subject: "pedidos.pedido.v1.creado", connected: () => true, closing: () => false, logger: undefined };
const con = (name: string, extra: object = {}) => Object.assign(new Error(name), { name, ...extra });

test("sin conexión falla sin haber enviado nada, y lo dice", async () => {
  let envios = 0;
  await assert.rejects(
    publishUntilKnown(async () => void envios++, { ...base, connected: () => false, connectWaitMs: 60 }),
    (e: Error & { opts?: { code?: string } }) => e.opts?.code === "NOT_CONNECTED" && /NO se ha publicado/.test(e.message),
  );
  assert.equal(envios, 0);
});

test("espera a una conexión que vuelve pronto", async () => {
  let arriba = false;
  setTimeout(() => (arriba = true), 80);
  let envios = 0;
  await publishUntilKnown(async () => void envios++, { ...base, connected: () => arriba });
  assert.equal(envios, 1);
});

test("un acuse perdido se repite hasta que el broker contesta; lo que contesta que no, no", async () => {
  // «Nadie contesta» en el segundo intento es el broker arrancando: no dice nada del primero.
  const fallos = [con("TimeoutError"), con("NoRespondersError"), con("JetStreamApiError", { status: 503, code: 10008 })];
  let envios = 0;
  await publishUntilKnown(async () => {
    envios++;
    const f = fallos.shift();
    if (f) throw f;
  }, base);
  assert.equal(envios, 4);

  for (const no of [
    con("JetStreamApiError", { status: 400, code: 10077 }),
    con("PermissionViolationError", { operation: "publish", subject: base.subject }),
    con("NoRespondersError"),
  ]) {
    let n = 0;
    await assert.rejects(publishUntilKnown(async () => { n++; throw no; }, base), no);
    assert.equal(n, 1, no.name);
  }
});

test("si el broker no contesta nunca, dice que no lo sabe", async () => {
  await assert.rejects(
    publishUntilKnown(async () => { throw con("TimeoutError"); }, { ...base, repeatMaxMs: 300 }),
    (e: Error & { opts?: { code?: string } }) => e.opts?.code === "PUBLISH_UNKNOWN" && /PUEDE haberse publicado/.test(e.message),
  );
});
