import { describe, test } from "node:test";
import assert from "node:assert/strict";

import { buildEvent, parseEvent, serialize, stripDlqExtensions, toDlqEvent } from "../src/envelope.js";
import { textoDeData } from "../src/raw.js";

const SOBRE =
  '{"specversion":"1.0","id":"x","source":"/produccion/pedidos-api","type":"com.flux.pedidos.pedido.creado.v1",' +
  '"time":"2025-08-20T10:25:39.410Z","datacontenttype":"application/json","dataschema":"u","correlationid":"c",' +
  '"tenantid":"acme","producerversion":"1","dataclassification":"internal"';
const leer = (texto: string) => parseEvent(new TextEncoder().encode(texto));
const escribir = (e: Parameters<typeof serialize>[0]) => new TextDecoder().decode(serialize(e));

describe("`data` sale como llegó — 01-envelope.md §2.5", () => {
  test("lo que `JSON.stringify` cambiaría", () => {
    for (const data of ['{"a":2.0}', '{"a":1E5}', '{"a":-0.0}', '{"a":12345678901234567890}', '{"b":1,"10":2}', '{ "a" : "\\u00e1\\/" }', '{"a":1,"a":2}']) {
      const texto = `${SOBRE},"data":${data}}`;
      assert.notEqual(JSON.stringify(JSON.parse(texto)), texto, "el caso no prueba nada");
      const e = leer(texto);
      assert.equal(escribir(e), texto);
      const muerto = toDlqEvent(e, { reason: "permanent", attempts: 1, consumer: "c", error: "E" });
      assert.ok(escribir(muerto).endsWith(`,"data":${data}}`));
      assert.equal(escribir(stripDlqExtensions(muerto)), texto);
    }
  });

  test("solo vale para el evento recibido: publicar su `data`, cambiado o no, escribe lo que hay en memoria", () => {
    const e = leer(`${SOBRE},"data":{"a":2.0}}`) as ReturnType<typeof buildEvent<{ a: number }>>;
    e.data.a = 3;
    const nuevo = buildEvent({
      subject: "pedidos.pedido.v1.creado", data: e.data, id: "y", source: "s", producerversion: "1", tenantid: "t",
      dataclassification: "internal", dataschema: "u", correlationid: "c",
    });
    assert.ok(escribir(nuevo).endsWith(',"data":{"a":3}}'));
    assert.ok(escribir({ ...e, data: { a: 4 } }).endsWith(',"data":{"a":4}}'));
  });

  test("encuentra el `data` de la raíz, esté donde esté", () => {
    for (const [json, data] of [
      ['{"data":{}}', "{}"],
      ['{"data":1}', "1"],
      ['{ "a":{"data":1,"x":["]}",{"data":2}]} , "data" : [ 1, {"b":"}\\"{"} ] \n}', '[ 1, {"b":"}\\"{"} ]'],
      ['{"data":true,"z":null}', "true"],
      ['{"data":"a\\\\","z":"data"}', '"a\\\\"'],
      ['{"d\\u0061ta":{"x":1}}', '{"x":1}'],
      ['{"data":{"x":1},"data":-1.50 }', "-1.50"],
    ]) {
      assert.equal(textoDeData(json), data, json);
      assert.deepEqual(JSON.parse(data), (JSON.parse(json) as { data: unknown }).data);
    }
    assert.equal(textoDeData('{"dato":{"data":1}}'), undefined);
    assert.equal(textoDeData("{}"), undefined);
  });
});
