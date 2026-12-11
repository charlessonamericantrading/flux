/**
 * `creaStream` (helpers.mjs), SIN broker: la carrera de nats-server al borrar y recrear streams
 * (Apéndice A, A-250) no se puede provocar a voluntad contra un servidor real —sale ~1 vez cada mil
 * ciclos—, así que lo que se comprueba aquí es la REGLA de reintento con un `jsm` de mentira: qué se
 * repite, cuántas veces y qué NO se esconde.
 */

import { test, describe } from "node:test";
import assert from "node:assert/strict";

import { creaStream } from "./helpers.mjs";

/** El error que ve el cliente: `JetStreamApiError` con el código de la API, sin el motivo real. */
const fallo = (code, message = "error creating store for stream") => Object.assign(new Error(message), { name: "JetStreamApiError", code });

/** Un `jsm` cuyo `streams.add` responde, en orden, lo que se le da (un Error se lanza). */
function jsmQue(...respuestas) {
  const llamadas = [];
  return {
    llamadas,
    streams: {
      add: async (cfg) => {
        llamadas.push(cfg);
        const r = respuestas.shift();
        if (r instanceof Error) throw r;
        return r ?? { config: cfg };
      },
    },
  };
}

describe("creaStream: tolera la carrera del servidor al recrear un stream (A-250), y nada más", () => {
  test("sin fallo: una sola llamada, con la configuración tal cual", async () => {
    const jsm = jsmQue();
    const cfg = { name: "STATE_X", subjects: ["state.x.>"] };
    const r = await creaStream(jsm, cfg);
    assert.equal(jsm.llamadas.length, 1);
    assert.deepEqual(r.config, cfg);
  });

  test("un 10049 se repite y, cuando el servidor ya ha terminado de limpiar, devuelve el stream", async () => {
    const jsm = jsmQue(fallo(10049), fallo(10049), { config: { name: "STATE_X" } });
    const r = await creaStream(jsm, { name: "STATE_X", subjects: ["state.x.>"] });
    assert.equal(jsm.llamadas.length, 3);
    assert.equal(r.config.name, "STATE_X");
  });

  test("otro error (aquí 10065, subjects que se solapan) sale a la primera: no se reintenta lo que no es esa carrera", async () => {
    const jsm = jsmQue(fallo(10065, "subjects overlap with an existing stream"), { config: {} });
    await assert.rejects(creaStream(jsm, { name: "X", subjects: ["a.>"] }), (e) => e.code === 10065);
    assert.equal(jsm.llamadas.length, 1);
  });

  test("un error que ni siquiera es de la API (sin código) tampoco se reintenta", async () => {
    const jsm = jsmQue(new Error("connection closed"), { config: {} });
    await assert.rejects(creaStream(jsm, { name: "X" }), /connection closed/);
    assert.equal(jsm.llamadas.length, 1);
  });

  test("un 10049 que NO se va no se esconde: tras `intentos` llamadas el error sale tal cual (un disco lleno sigue siendo un fallo)", async () => {
    const jsm = jsmQue(...Array.from({ length: 10 }, () => fallo(10049)));
    await assert.rejects(creaStream(jsm, { name: "X" }, { intentos: 4 }), (e) => e.code === 10049 && /error creating store for stream/.test(e.message));
    assert.equal(jsm.llamadas.length, 4);
  });
});
