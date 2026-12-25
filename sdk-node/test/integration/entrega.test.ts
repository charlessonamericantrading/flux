/**
 * Entrega sin pérdidas silenciosas, contra un nats-server REAL y con los plazos canónicos.
 *
 * Cada caso reproduce un fallo encontrado al revisar el proyecto (docs/plan-v1.1/PLAN.md, A-260 a A-272): falla con el
 * código anterior y pasa con el actual. Los que necesitan llegar a la última entrega o a que caduque `ack_wait` están en
 * `entrega-plazos.test.ts`, que acorta los plazos.
 */

import { afterEach, beforeEach, describe, test } from "node:test";
import assert from "node:assert/strict";
import { sign } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { connect as abrir, createServer, type Socket } from "node:net";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { connect as natsConnect, type NatsConnection } from "@nats-io/transport-node";
import { jetstream, jetstreamManager, type JetStreamManager } from "@nats-io/jetstream";

import {
  connect,
  ConsumerConfigMismatchError,
  generateKeyPair,
  InvalidReplicaError,
  InvalidTenantFilterError,
  MAX_EVENT_BYTES,
  NotProvisionedError,
  PermanentError,
  RetryableError,
  type ConnectOptions,
  type FluxBus,
  type MetricsSink,
  type SchemaBundle,
} from "../../src/index.js";
import { NO_METRICS } from "../../src/metrics.js";
import { describeBroker, dormir, esperarHasta, mensajesDe, startBroker, type Broker } from "./broker.js";

const SUBJECT = "pedidos.pedido.v1.creado";
const CONTRATO = "clientes.cliente.v1";
const config = ({ port, store }: { port: number; store: string }) =>
  `listen: "127.0.0.1:${port}"\njetstream { store_dir: "${store}" }\n`;

/** El bundle del repo, subiendo desde el fichero compilado. */
function bundleDelRepo(): SchemaBundle {
  for (let d = dirname(fileURLToPath(import.meta.url)); d !== dirname(d); d = dirname(d)) {
    const f = join(d, "schemas", "bundle.json");
    if (existsSync(f)) return JSON.parse(readFileSync(f, "utf8")) as SchemaBundle;
  }
  throw new Error("no se encontró schemas/bundle.json");
}

const PEDIDO = {
  pedidoId: "ped-abc",
  clienteId: "cli-abc",
  totalCents: 100,
  moneda: "EUR",
  aggregateVersion: 1,
  lineas: [{ sku: "a", cantidad: 1, precioUnitarioCents: 100 }],
};

/** Un intermediario que puede tragarse lo que contesta el broker y cortar las conexiones. */
async function intermediario(destino: number) {
  const vivos = new Set<Socket>();
  const p = {
    mudo: false,
    /** Lo que tarda en llegar al cliente lo que envía el broker. */
    retrasoMs: 0,
    port: 0,
    corta: () => vivos.forEach((s) => s.destroy()),
    cierra: () => (p.corta(), servidor.close()),
  };
  const servidor = createServer((cliente) => {
    const broker = abrir(destino, "127.0.0.1");
    for (const [s, otro] of [[cliente, broker], [broker, cliente]] as const) {
      vivos.add(s);
      s.on("error", () => {});
      s.on("close", () => (vivos.delete(s), otro.destroy()));
    }
    cliente.pipe(broker);
    broker.on("data", (d) => {
      if (p.mudo) return;
      if (p.retrasoMs) setTimeout(() => cliente.destroyed || cliente.write(d), p.retrasoMs);
      else cliente.write(d);
    });
  });
  await new Promise<void>((r) => servidor.listen(0, "127.0.0.1", r));
  p.port = (servidor.address() as { port: number }).port;
  return p;
}

describeBroker("entrega sin pérdidas silenciosas", () => {
  let broker: Broker;
  let nc: NatsConnection;
  let jsm: JetStreamManager;
  const abiertos: FluxBus[] = [];

  const abrir = async (service: string, extra: Partial<ConnectOptions> = {}, url = broker.url): Promise<FluxBus> => {
    const bus = await connect({ servers: url, service, environment: "test", version: "1.0.0", schemaBaseUrl: "https://schemas.internal", ...extra });
    abiertos.push(bus);
    return bus;
  };
  const logs = () => {
    const l: string[] = [];
    return { l, logger: { warn: (m: string) => void l.push(m), error: (m: string) => void l.push(m) } };
  };

  // Un broker por prueba: borrar y recrear el mismo stream sin pausa devuelve a veces los mensajes viejos (A-279).
  beforeEach(async () => {
    broker = await startBroker(config);
    nc = await natsConnect({ servers: broker.url });
    jsm = await jetstreamManager(nc);
  });
  afterEach(async () => {
    await Promise.all(abiertos.splice(0).map((b) => b.close().catch(() => {})));
    await nc?.close();
    await broker?.stop();
  });

  // ─── tenant ────────────────────────────────────────────────────────────────

  test("dos copias del servicio, una por tenant: cada una recibe TODO lo suyo (A-261)", { timeout: 30_000 }, async () => {
    const vistos: Record<string, string[]> = { acme: [], globex: [] };
    const durables: string[] = [];
    for (const tenantId of ["acme", "globex"]) {
      const bus = await abrir("facturacion-api", { tenantId });
      const sub = await bus.subscribe(SUBJECT, async (e) => void vistos[tenantId].push(e.tenantid));
      durables.push(sub.durable);
    }
    const productor = await abrir("pedidos-api");
    for (let i = 0; i < 50; i++) for (const tenantId of ["acme", "globex"]) await productor.publish(SUBJECT, { i }, { tenantId });

    await esperarHasta(() => vistos.acme.length >= 50 && vistos.globex.length >= 50, 8_000);
    assert.deepEqual([vistos.acme.length, vistos.globex.length], [50, 50], "ninguna copia confirma y descarta lo de la otra");
    assert.ok(vistos.acme.every((t) => t === "acme") && vistos.globex.every((t) => t === "globex"));
    assert.deepEqual(durables, ["facturacion-api__pedidos_pedido_v1_creado__acme", "facturacion-api__pedidos_pedido_v1_creado__globex"]);
  });

  test("la etiqueta `consumer` de las métricas NO lleva el tenant", { timeout: 30_000 }, async () => {
    const etiquetas = new Set<string>();
    const metrics: MetricsSink = { ...NO_METRICS, eventConsumed: (_s, c) => void etiquetas.add(c), consumerPending: (_s, c) => void etiquetas.add(c) };
    const bus = await abrir("facturacion-api", { tenantId: "acme", metrics });
    let n = 0;
    await bus.subscribe(SUBJECT, async () => void n++);
    await bus.publish(SUBJECT, { i: 1 });
    assert.ok(await esperarHasta(() => n === 1 && etiquetas.size > 0, 5_000));
    assert.deepEqual([...etiquetas], ["facturacion-api__pedidos_pedido_v1_creado"]);
  });

  test("un tenant que no puede ir en un nombre se rechaza al suscribirse, salvo con `durable` explícito", { timeout: 30_000 }, async () => {
    const bus = await abrir("facturacion-api");
    for (const tenantId of ["Acme", "a.b", "*", "x".repeat(65)]) {
      await assert.rejects(bus.subscribe(SUBJECT, async () => {}, { tenantId }), InvalidTenantFilterError, tenantId);
    }
    const sub = await bus.subscribe(SUBJECT, async () => {}, { tenantId: "Acme", durable: "facturacion-api__para_Acme" });
    assert.equal(sub.durable, "facturacion-api__para_Acme");
  });

  // ─── durables ──────────────────────────────────────────────────────────────

  test("un handler que no es una función se rechaza al suscribirse, y no deja ningún consumidor creado (A-331)", { timeout: 30_000 }, async () => {
    const bus = await abrir("facturacion-api");
    const alReves = { from: "all" } as unknown as () => Promise<void>;
    await assert.rejects(bus.subscribe(SUBJECT, alReves, {}), (e: unknown) => e instanceof TypeError && /debe ser una función, y llegó object/.test(e.message));
    await assert.rejects(bus.state.watch("clientes.cliente.v1", undefined as never), TypeError);
    const streams: string[] = [];
    for await (const s of jsm.streams.list()) streams.push(s.config.name);
    assert.deepEqual(streams, []);
  });

  test("el aviso de un reintento dice el motivo, y en un evento `confidential` solo el tipo de error (A-331)", { timeout: 30_000 }, async () => {
    const { l, logger } = logs();
    const bus = await abrir("pedidos-api", { logger });
    await bus.subscribe(SUBJECT, async () => {
      throw new RangeError("la tarjeta 4111 no vale");
    });
    await bus.publish(SUBJECT, { i: 1 });
    assert.ok(await esperarHasta(() => l.some((m) => /RETRYABLE UNKNOWN .*reintento en \d+ms: la tarjeta 4111 no vale$/.test(m)), 10_000), l.join("\n"));
    l.length = 0;
    await bus.publish(SUBJECT, { i: 2 }, { classification: "confidential" });
    assert.ok(await esperarHasta(() => l.some((m) => /: RangeError \(el mensaje se omite: el evento es confidential\)$/.test(m)), 10_000), l.join("\n"));
    assert.ok(!l.some((m) => m.includes("4111")));
  });

  test("el mismo `durable` para dos subjects se rechaza: el segundo no recibiría nada suyo (A-262)", { timeout: 30_000 }, async () => {
    const bus = await abrir("facturacion-api");
    await bus.subscribe(SUBJECT, async () => {}, { durable: "comun" });
    await assert.rejects(
      bus.subscribe("pedidos.pedido.v1.cancelado", async () => {}, { durable: "comun" }),
      (e: unknown) => e instanceof ConsumerConfigMismatchError && e.differences.some((d) => d.field === "filter_subject"),
    );
  });

  test("`from: new` no entrega la historia; sin él, sí; y pedir otra cosa que la que hay falla", { timeout: 30_000 }, async () => {
    const bus = await abrir("pedidos-api");
    for (let i = 0; i < 20; i++) await bus.publish(SUBJECT, { i });
    const nuevo = await abrir("avisos-api");
    const proyeccion = await abrir("informes-api");
    const correos: number[] = [];
    const filas: number[] = [];
    await nuevo.subscribe<{ i: number }>(SUBJECT, async (e) => void correos.push(e.data.i), { from: "new" });
    await proyeccion.subscribe<{ i: number }>(SUBJECT, async (e) => void filas.push(e.data.i));
    await bus.publish(SUBJECT, { i: 99 });
    assert.ok(await esperarHasta(() => filas.length === 21 && correos.length === 1, 5_000), `${correos.length} correos, ${filas.length} filas`);
    assert.deepEqual(correos, [99], "quien actúa no repite un mes de pedidos");

    const otro = await abrir("avisos-api");
    await assert.rejects(
      otro.subscribe(SUBJECT, async () => {}, { from: "all" }),
      (e: unknown) => e instanceof ConsumerConfigMismatchError && e.differences.some((d) => d.field === "deliver_policy"),
    );
    // Sin pedir nada manda el durable que hay: en producción lo fija el manifiesto.
    await (await otro.subscribe(SUBJECT, async () => {})).unsubscribe();
  });

  test("un durable borrado con la suscripción abierta: se dice y se reanuda al recrearlo", { timeout: 40_000 }, async () => {
    const { l, logger } = logs();
    const bus = await abrir("facturacion-api", { logger });
    const vistos: number[] = [];
    const sub = await bus.subscribe<{ i: number }>(SUBJECT, async (e) => void vistos.push(e.data.i));
    await bus.publish(SUBJECT, { i: 1 });
    assert.ok(await esperarHasta(() => vistos.length === 1, 5_000));

    const { config: canonica } = await jsm.consumers.info("EVT_PEDIDOS", sub.durable);
    await jsm.consumers.delete("EVT_PEDIDOS", sub.durable);
    // Casi siempre al instante. Si el borrado coincide con una petición nueva, nadie la contesta y lo delata el latido (A-285).
    const aviso = (m: string) => m.includes(sub.durable) && /se borró|se interrumpió/.test(m);
    assert.ok(await esperarHasta(() => l.some(aviso), 15_000), `debe avisar: ${l.join(" | ")}`);
    await jsm.consumers.add("EVT_PEDIDOS", canonica);
    await bus.publish(SUBJECT, { i: 2 });
    assert.ok(await esperarHasta(() => vistos.includes(2), 8_000), `debe reanudar en segundos: ${JSON.stringify(vistos)}\n${l.join("\n")}`);
  });

  test("cada petición lleva latido: una que se pierde sin respuesta se nota en 15 s o menos (A-285)", { timeout: 20_000 }, async () => {
    const peticiones: { expires: number; idle_heartbeat?: number }[] = [];
    nc.subscribe("$JS.API.CONSUMER.MSG.NEXT.>", { callback: (_e, m) => void peticiones.push(m.json()) });
    await nc.flush();
    const bus = await abrir("facturacion-api");
    await bus.subscribe(SUBJECT, async () => {});
    assert.ok(await esperarHasta(() => peticiones.length > 0, 5_000));
    const latidoMs = (peticiones[0].idle_heartbeat ?? Infinity) / 1e6;
    assert.ok(3 * latidoMs < 15_000, `con un latido de ${latidoMs} ms tarda ${3 * latidoMs}`); // la librería espera a que falten tres
  });

  // ─── parada ────────────────────────────────────────────────────────────────

  test("`close()` espera al handler y a su ack, y devuelve lo que tenía pedido sin empezar", { timeout: 40_000 }, async () => {
    const productor = await abrir("pedidos-api");
    const bus = await abrir("facturacion-api");
    let rapidos = true;
    const hechos: number[] = [];
    let empezado = 0;
    await bus.subscribe<{ i: number }>(SUBJECT, async (e) => {
      empezado++;
      if (!rapidos) await dormir(700);
      hechos.push(e.data.i);
    });
    // Un calentamiento rápido hace que el SDK pida lotes grandes: así hay mensajes en la mano al cerrar.
    for (let i = 0; i < 30; i++) await productor.publish(SUBJECT, { i });
    assert.ok(await esperarHasta(() => hechos.length === 30, 5_000));
    rapidos = false;
    for (let i = 100; i < 110; i++) await productor.publish(SUBJECT, { i });
    assert.ok(await esperarHasta(() => empezado === 31, 5_000));
    await bus.close();
    assert.equal(hechos.length, 31, "el handler en curso termina antes de que `close()` vuelva");

    // Otra copia toma el resto YA, no a los 30 s de ack_wait; y el que terminó no se repite.
    const otra = await abrir("facturacion-api");
    const resto: number[] = [];
    const t0 = Date.now();
    await otra.subscribe<{ i: number }>(SUBJECT, async (e) => void resto.push(e.data.i));
    assert.ok(await esperarHasta(() => resto.length === 9, 10_000), `llegaron ${resto.length} de 9 en ${Date.now() - t0} ms`);
    await dormir(200);
    assert.deepEqual([...resto].sort((a, b) => a - b), [101, 102, 103, 104, 105, 106, 107, 108, 109]);
  });

  test("lo que ya viaja hacia una copia que se cierra lo toma otra YA, no a los 30 s", { timeout: 30_000 }, async () => {
    const paso = await intermediario(broker.port);
    try {
      const productor = await abrir("pedidos-api");
      const bus = await abrir("facturacion-api", {}, `nats://127.0.0.1:${paso.port}`);
      let n = 0;
      await bus.subscribe<{ i: number }>(SUBJECT, async () => void n++);
      for (let i = 0; i < 30; i++) await productor.publish(SUBJECT, { i });
      assert.ok(await esperarHasta(() => n === 30, 5_000));
      const durable = "facturacion-api__pedidos_pedido_v1_creado";
      await esperarHasta(async () => (await jsm.consumers.info("EVT_PEDIDOS", durable)).num_ack_pending === 0, 2_000);
      paso.retrasoMs = 400;
      for (let i = 100; i < 110; i++) await productor.publish(SUBJECT, { i });
      const { num_ack_pending } = await jsm.consumers.info("EVT_PEDIDOS", durable);
      assert.ok(num_ack_pending > 0, "el broker ya los ha enviado");
      assert.equal(n, 30, "y aún no han llegado");
      await bus.close();

      const otra = await abrir("facturacion-api");
      const resto: number[] = [];
      await otra.subscribe<{ i: number }>(SUBJECT, async (e) => void resto.push(e.data.i));
      const faltan = 10 - (n - 30);
      assert.ok(await esperarHasta(() => resto.length >= faltan, 5_000), `llegaron ${resto.length} de ${faltan}`);
    } finally {
      paso.cierra();
    }
  });

  test("`close()` con el broker caído termina, y deja de reconectar", { timeout: 20_000 }, async () => {
    const paso = await intermediario(broker.port);
    const bus = await abrir("facturacion-api", {}, `nats://127.0.0.1:${paso.port}`);
    await bus.subscribe(SUBJECT, async () => {});
    paso.cierra();
    assert.ok(await esperarHasta(() => !bus.connected, 5_000));
    const t0 = Date.now();
    await bus.close();
    assert.ok(Date.now() - t0 < 5_000, `${Date.now() - t0} ms`);
    let intentos = 0;
    const oyente = createServer((s) => void (intentos++, s.destroy()));
    await new Promise<void>((r) => oyente.listen(paso.port, "127.0.0.1", r));
    await dormir(2_500);
    oyente.close();
    assert.equal(intentos, 0, "sigue intentando conectar después de cerrarse");
  });

  test("un handler que cierra su propia suscripción no se espera a sí mismo", { timeout: 15_000 }, async () => {
    const bus = await abrir("facturacion-api");
    let cerrada = false;
    const sub = await bus.subscribe(SUBJECT, async () => {
      await sub.unsubscribe();
      cerrada = true;
    });
    await bus.publish(SUBJECT, { i: 1 });
    assert.ok(await esperarHasta(() => cerrada, 5_000), "sin la excepción, esperaría 25 s a que terminara él mismo");
  });

  // ─── conexión ──────────────────────────────────────────────────────────────

  test("con el broker muerto, `connected` es false y la métrica lo dice; al volver, también (A-266)", { timeout: 40_000 }, async () => {
    const propio = await startBroker(config);
    const estados: number[] = [];
    const { l, logger } = logs();
    const bus = await abrir("facturacion-api", { logger, metrics: { ...NO_METRICS, connectionState: (s) => void estados.push(s) } }, propio.url);
    assert.equal(bus.connected, true);
    await propio.stop();
    assert.ok(await esperarHasta(() => !bus.connected, 5_000), "sigue diciendo que está conectado");
    assert.ok(await esperarHasta(() => estados.at(-1) !== 1, 1_000), `métrica: ${estados}`);
    const vuelto = await startBroker(config, { port: propio.port });
    try {
      assert.ok(await esperarHasta(() => bus.connected, 10_000), "debe volver a estar conectado");
      assert.equal(estados.at(-1), 1);
      assert.equal(l.filter((m) => /perdida/.test(m)).length, 1, "un aviso por caída, no uno por intento");
      assert.equal(l.filter((m) => /recuperada/.test(m)).length, 1);
      await bus.close();
      assert.equal(bus.connected, false);
      assert.equal(estados.at(-1), 0);
    } finally {
      await vuelto.stop();
    }
  });

  // ─── retención ─────────────────────────────────────────────────────────────

  test("un acuse perdido lo resuelve `publish()` con el mismo id: una sola copia y ningún error falso (A-267)", { timeout: 40_000 }, async () => {
    const paso = await intermediario(broker.port);
    try {
      const { l, logger } = logs();
      const bus = await abrir("pedidos-api", { logger }, `nats://127.0.0.1:${paso.port}`);
      await bus.publish(SUBJECT, { i: 1 });
      paso.mudo = true;
      const envio = bus.publish(SUBJECT, { i: 2 }); // llega al broker; la contestación, no
      assert.ok(await esperarHasta(() => l.some((m) => /sin acuse/.test(m)), 10_000), l.join("\n"));
      paso.mudo = false;
      paso.corta();
      const evento = await envio;
      const guardados = await mensajesDe(jsm, "EVT_PEDIDOS");
      assert.deepEqual(guardados.map((m) => m.data.i), [1, 2]);
      assert.equal(guardados[1]?.id, evento.id);
    } finally {
      paso.cierra();
    }
  });

  test("`confidential` y `restricted` caducan solos, también en la DLQ; lo demás no lleva caducidad (A-260)", { timeout: 30_000 }, async () => {
    const bus = await abrir("pedidos-api");
    const muertos: string[] = [];
    const consumidor = await abrir("facturacion-api", { onDlq: (d) => void muertos.push(d.event.id) });
    await consumidor.subscribe(SUBJECT, async () => {
      throw new PermanentError("no", { code: "NO" });
    });
    const clases = ["public", "internal", "confidential", "restricted"] as const;
    for (const classification of clases) await bus.publish(SUBJECT, { a: 1 }, { classification });
    assert.ok(await esperarHasta(() => muertos.length === 4, 5_000));
    for (const stream of ["EVT_PEDIDOS", "DLQ_PEDIDOS"]) {
      const ttls: Record<string, string> = {};
      for (let seq = 1; seq <= 4; seq++) {
        const m = (await jsm.streams.getMessage(stream, { seq }))!;
        ttls[(JSON.parse(new TextDecoder().decode(m.data)) as { dataclassification: string }).dataclassification] = m.header?.get("Nats-TTL") ?? "";
      }
      assert.deepEqual(ttls, { public: "", internal: "", confidential: "604800", restricted: "86400" }, stream);
    }
  });

  test("un stream que no admite caducidad: el `confidential` NO se publica y el error dice qué hacer", { timeout: 30_000 }, async () => {
    await jsm.streams.add({ name: "EVT_PEDIDOS", subjects: ["pedidos.>"] });
    const bus = await abrir("pedidos-api");
    await assert.rejects(
      bus.publish(SUBJECT, { a: 1 }, { classification: "confidential" }),
      (e: unknown) => e instanceof NotProvisionedError && /flux provision/.test(e.message) && /allow_msg_ttl/.test(e.message),
    );
    await bus.publish(SUBJECT, { a: 1 }, { classification: "internal" });
    assert.equal((await jsm.streams.info("EVT_PEDIDOS")).state.messages, 1, "solo el que no necesita caducar");
  });

  // ─── contratos ─────────────────────────────────────────────────────────────

  test("un MINOR compatible que el consumidor no conoce se procesa; un payload roto sigue muriendo (A-271)", { timeout: 30_000 }, async () => {
    const viejo = bundleDelRepo();
    const uri = viejo.subjects[SUBJECT];
    const uriNueva = uri.replace(/\/1\.\d+\.\d+\.json$/, "/1.99.0.json");
    const esquema = structuredClone(viejo.schemas[uri]) as { $id: string; properties: Record<string, object> };
    esquema.$id = uriNueva;
    esquema.properties.notaNueva = { type: "string" };
    const nuevo: SchemaBundle = { ...viejo, subjects: { ...viejo.subjects, [SUBJECT]: uriNueva }, schemas: { ...viejo.schemas, [uriNueva]: esquema } };

    const productor = await abrir("pedidos-api", { validation: { mode: "strict", bundle: nuevo } });
    const muertos: string[] = [];
    const vistos: unknown[] = [];
    const consumidor = await abrir("facturacion-api", {
      validation: { mode: "strict", bundle: viejo, onConsume: true },
      onDlq: (d) => void muertos.push(d.classification.code),
    });
    await consumidor.subscribe<{ notaNueva: string }>(SUBJECT, async (e) => void vistos.push(e.data.notaNueva));
    await productor.publish(SUBJECT, { ...PEDIDO, notaNueva: "hola" });
    assert.ok(await esperarHasta(() => vistos.length + muertos.length === 1, 5_000));
    assert.deepEqual([vistos, muertos], [["hola"], []]);

    // Sin validación el productor puede publicar basura con ese mismo dataschema: el modo lector no la deja pasar.
    const roto = await abrir("pedidos-api", { schemas: { [SUBJECT]: uriNueva } });
    const { clienteId: _, ...sinCliente } = PEDIDO;
    await roto.publish(SUBJECT, { ...sinCliente, notaNueva: "x" });
    await roto.publish(SUBJECT, { ...PEDIDO, totalCents: "100" });
    assert.ok(await esperarHasta(() => muertos.length === 2, 5_000));
    assert.deepEqual([vistos.length, muertos], [1, ["INVALID_SCHEMA", "INVALID_SCHEMA"]]);
  });

  test("un evento que no dejaría sitio a `dlq*` se rechaza al publicar; uno ajeno se guarda sin su `data`", { timeout: 30_000 }, async () => {
    const bus = await abrir("pedidos-api");
    await assert.rejects(bus.publish(SUBJECT, { relleno: "x".repeat(MAX_EVENT_BYTES) }), /dlq\*/);
    const pequeno = await bus.publish(SUBJECT, { relleno: "x" });

    // Otro productor lo publica rozando 1 MiB: con las extensiones de la DLQ ya no entraría en el broker.
    const crudo = { ...pequeno, id: "019f0000-0000-7000-8000-000000000001", data: { relleno: "" } };
    crudo.data.relleno = "x".repeat(1_048_576 - Buffer.byteLength(JSON.stringify(crudo)));
    await jetstream(nc).publish(SUBJECT, JSON.stringify(crudo));
    const muertos: string[] = [];
    const consumidor = await abrir("facturacion-api", { onDlq: (d) => void muertos.push(d.event.id) });
    await consumidor.subscribe(SUBJECT, async (e) => {
      if (e.id !== pequeno.id) throw new PermanentError("no", { code: "NO" });
    });
    assert.ok(await esperarHasta(() => muertos.length === 1, 10_000));
    const [enDlq] = await mensajesDe(jsm, "DLQ_PEDIDOS");
    assert.equal(enDlq.id, crudo.id);
    assert.equal(enDlq.dlqreason, "permanent");
    assert.deepEqual([enDlq.data.omitido, enDlq.data.stream, enDlq.data.seq], ["data", "EVT_PEDIDOS", 2]);
    assert.equal(Object.keys(enDlq).at(-1), "data", "`data` sigue siendo el último atributo");

    // Y si la copia mide 1 MiB justo, tampoco cabe: el broker cuenta también las cabeceras.
    const mide = (e: object) => Buffer.byteLength(JSON.stringify(e));
    const dlq = mide({ ...enDlq, data: 0 }) - mide({ ...crudo, data: 0 });
    const justo = { ...crudo, id: "019f0000-0000-7000-8000-000000000002", data: { relleno: "" } };
    justo.data.relleno = "x".repeat(1_048_576 - dlq - mide(justo));
    await jetstream(nc).publish(SUBJECT, JSON.stringify(justo));
    assert.ok(await esperarHasta(() => muertos.length === 2, 10_000), "la copia que roza el límite no llega a la DLQ");
    assert.equal((await mensajesDe(jsm, "DLQ_PEDIDOS"))[1].data.omitido, "data");
  });

  test("un evento firmado por otro lenguaje se verifica y llega a la DLQ con los mismos bytes de `data` (A-296)", { timeout: 30_000 }, async () => {
    const { privateKeyPem, publicKeyPem } = generateKeyPair();
    const sobre = (id: string) =>
      `{"specversion":"1.0","id":"019f0000-0000-7000-8000-00000000000${id}","source":"/produccion/pedidos-api","type":"com.flux.pedidos.pedido.creado.v1",` +
      `"time":"2026-08-20T10:25:39.412Z","datacontenttype":"application/json","dataschema":"https://schemas.internal/pedidos/pedido/creado/1.0.0.json",` +
      `"correlationid":"c","tenantid":"system","producerversion":"1.0.0","dataclassification":"internal","signkeyid":"pedidos-api-1"`;
    const data = '{"pesoKg":2.0,"b":1,"10":1E5,"largo":12345678901234567890}';
    const firmado = (id: string, enviado = data) => {
      const firma = sign(null, Buffer.from(`${sobre(id)},"data":${data}}`), privateKeyPem).toString("base64url");
      return `${sobre(id)},"signature":"${firma}","data":${enviado}}`;
    };
    const muertos: string[] = [];
    const bus = await abrir("facturacion-api", {
      signing: { publicKeys: { "pedidos-api-1": publicKeyPem }, verify: "require" },
      onDlq: (d) => void muertos.push(d.classification.code),
    });
    await bus.subscribe<Record<string, unknown>>(SUBJECT, async (e) => {
      e.data.pesoKg = 99; // lo que el handler le haga a su copia no llega a la DLQ
      throw new PermanentError("no", { code: "DEL_HANDLER" });
    });
    await jetstream(nc).publish(SUBJECT, firmado("1"));
    await jetstream(nc).publish(SUBJECT, firmado("2", data.replace("2.0", "2")));
    assert.ok(await esperarHasta(() => muertos.length === 2, 10_000));
    assert.deepEqual(muertos, ["DEL_HANDLER", "INVALID_SIGNATURE"]);
    const m = await jsm.streams.getMessage("DLQ_PEDIDOS", { seq: 1 });
    const texto = new TextDecoder().decode(m!.data);
    assert.ok(texto.endsWith(`,"data":${data}}`), texto);
    assert.equal(texto.replace(/"dlqreason".*?"dlqtime":"[^"]*",/, ""), firmado("1"), "sin las dlq*, el original byte a byte");
  });

  test("un evento reproducido que vuelve a morir deja su segunda entrada en la DLQ", { timeout: 30_000 }, async () => {
    const bus = await abrir("facturacion-api");
    let veces = 0;
    await bus.subscribe(SUBJECT, async () => {
      veces++;
      throw new PermanentError("no", { code: "NO" });
    });
    const e = await bus.publish(SUBJECT, { a: 1 });
    assert.ok(await esperarHasta(() => veces === 1, 5_000));
    await jetstream(nc).publish(SUBJECT, JSON.stringify(e), { msgID: `replay-1-${e.id}` });
    assert.ok(await esperarHasta(() => veces === 2, 5_000));
    assert.ok(await esperarHasta(async () => (await jsm.streams.info("DLQ_PEDIDOS")).state.messages === 2, 3_000), "el segundo fallo se descartó por duplicado");
  });

  // ─── estado: réplicas y sincronización ─────────────────────────────────────

  const prepararEstado = async (n: number) => {
    await jsm.streams.add({ name: "STATE_CLIENTES", subjects: ["state.clientes.>"], max_msgs_per_subject: 1, allow_direct: true });
    const dueno = await abrir("crm-api", { tenantId: "acme" });
    for (let i = 0; i < n; i++) await dueno.state.put(CONTRATO, `cli-${i}`, { clienteId: `cli-${i}`, aggregateVersion: 1 });
  };

  test("una métrica que lanza no manda a la DLQ lo que el handler ya procesó (A-287)", { timeout: 30_000 }, async () => {
    await prepararEstado(1);
    const metrics: MetricsSink = {
      ...NO_METRICS,
      eventConsumed: (_s, _c, outcome) => {
        if (outcome === "ok") throw new PermanentError("el exportador se cayó");
      },
    };
    const muertos: string[] = [];
    const { l, logger } = logs();
    const bus = await abrir("facturacion-api", { metrics, logger, onDlq: ({ subject }) => void muertos.push(subject) });
    let eventos = 0;
    let entradas = 0;
    const sub = await bus.subscribe(SUBJECT, async () => void eventos++);
    const watch = await bus.state.watch(CONTRATO, async () => void entradas++);
    await bus.publish(SUBJECT, { i: 1 });
    const confirmado = async (stream: string, durable: string) => {
      const i = await jsm.consumers.info(stream, durable);
      return i.delivered.consumer_seq === 1 && i.num_ack_pending === 0;
    };
    assert.ok(await esperarHasta(() => eventos === 1 && entradas === 1, 10_000), l.join("\n"));
    await dormir(200);
    assert.deepEqual(muertos, []);
    assert.ok(await confirmado("EVT_PEDIDOS", sub.durable), "el evento queda confirmado");
    assert.ok(await confirmado("STATE_CLIENTES", watch.durable), "la entrada queda confirmada");
  });

  test("métricas y avisos que lanzan no cambian qué pasa con un evento (A-288)", { timeout: 60_000 }, async () => {
    await prepararEstado(1);
    const revienta = () => {
      throw new Error("el exportador se cayó");
    };
    const metrics = Object.fromEntries(
      [...Object.keys(NO_METRICS), "stateWrite", "rpcClientRequest", "rpcServerRequest", "rpcDuration"].map((k) => [k, revienta]),
    ) as unknown as MetricsSink;
    const { l, logger } = logs();
    const avisos: string[] = [];
    const bus = await abrir("facturacion-api", {
      metrics,
      logger,
      onPoison: () => (avisos.push("poison"), revienta()),
      // Una función `async` también es un aviso: su rechazo no puede tumbar el proceso.
      onDlq: async () => (avisos.push("dlq"), revienta()),
      // Una regla que lanza —lo típico: `e.code.startsWith` con un error sin `code`— cede, como si no conociera el error.
      classifier: { rules: [revienta], unknownErrorPolicy: "permanent" },
    });
    const veces = new Map<string, number>();
    const sub = await bus.subscribe<{ caso: string }>(SUBJECT, async ({ data }) => {
      veces.set(data.caso, (veces.get(data.caso) ?? 0) + 1);
      if (data.caso === "permanente") throw new PermanentError("no existe", { code: "NO_EXISTE" });
      if (data.caso === "desconocido") throw new TypeError("sin code");
      if (data.caso === "reintento" && veces.get(data.caso) === 1) throw new RetryableError("ocupado", { retryAfterMs: 500 });
    });
    const watch = await bus.state.watch(CONTRATO, async () => {
      throw new PermanentError("no aplicable", { code: "NO_APLICABLE" });
    });
    // `publish` dice la verdad: si el evento está en el stream, no falla.
    for (const caso of ["bien", "permanente", "desconocido", "reintento"]) await bus.publish(SUBJECT, { caso });
    await jetstream(nc).publish(SUBJECT, "esto no es un evento");

    const pendientes = async (stream: string, durable: string) => {
      const i = await jsm.consumers.info(stream, durable);
      return i.num_pending + i.num_ack_pending;
    };
    const resuelto = async () =>
      (await pendientes("EVT_PEDIDOS", sub.durable)) + (await pendientes("STATE_CLIENTES", watch.durable)) === 0;
    assert.ok(await esperarHasta(resuelto, 10_000), l.join("\n"));
    assert.deepEqual(Object.fromEntries(veces), { bien: 1, permanente: 1, desconocido: 1, reintento: 2 });
    assert.equal((await mensajesDe(jsm, "DLQ_PEDIDOS")).length, 3, "el PERMANENT, el desconocido y el ilegible");
    assert.equal((await mensajesDe(jsm, "DLQ_CLIENTES")).length, 1);
    assert.deepEqual(avisos.sort(), ["dlq", "dlq", "dlq", "poison"]);
    assert.ok(l.some((m) => /el exportador se cayó/.test(m)), "se dice en el log");
  });

  test("dos copias con `replica` tienen cada una la foto entera; sin él, se la reparten (A-263)", { timeout: 40_000 }, async () => {
    await prepararEstado(40);
    const copias = [new Set<string>(), new Set<string>()];
    const durables: string[] = [];
    for (const replica of [0, 1]) {
      const bus = await abrir("tienda-web", { tenantId: "acme" });
      durables.push((await bus.state.watch(CONTRATO, async (e) => void copias[replica].add(e.key), { replica })).durable);
    }
    await esperarHasta(() => copias[0].size >= 40 && copias[1].size >= 40, 6_000);
    assert.deepEqual(copias.map((c) => c.size), [40, 40]);
    assert.deepEqual(durables, ["tienda-web__state_clientes_cliente_v1__acme__R0", "tienda-web__state_clientes_cliente_v1__acme__R1"]);

    const bus = await abrir("tienda-web", { tenantId: "acme" });
    for (const replica of [-1, 1.5, 1000]) await assert.rejects(bus.state.watch(CONTRATO, async () => {}, { replica }), InvalidReplicaError);
  });

  test("`onSynced` llega aunque lo pendiente al abrir lo termine otra copia (A-272)", { timeout: 40_000 }, async () => {
    await prepararEstado(1);
    let soltar = () => {};
    const bloqueo = new Promise<void>((r) => (soltar = r));
    let empezo = false;
    const vieja = await abrir("tienda-web", { tenantId: "acme" });
    await vieja.state.watch(CONTRATO, async () => {
      empezo = true;
      await bloqueo;
    });
    assert.ok(await esperarHasta(() => empezo, 5_000));

    const nueva = await abrir("tienda-web", { tenantId: "acme" });
    let sincronizada = 0;
    await nueva.state.watch(CONTRATO, async () => {}, { onSynced: () => void sincronizada++ });
    await dormir(2_500);
    assert.equal(sincronizada, 0, "la entrada sigue sin procesar: todavía no");
    soltar();
    assert.ok(await esperarHasta(() => sincronizada === 1, 8_000), "la copia nueva esperaba para siempre");
  });
});

describe("un `traceparent` no cuesta un `import` por publicación (A-170)", () => {
  test("`@opentelemetry/api` se resuelve una sola vez", async (t) => {
    const { registerHooks } = (await import("node:module")) as unknown as {
      registerHooks?: (h: { resolve(s: string, c: unknown, n: (s: string, c: unknown) => unknown): unknown }) => { deregister(): void };
    };
    if (!registerHooks) return t.skip("esta versión de Node no tiene module.registerHooks");
    let resueltos = 0;
    const hooks = registerHooks({
      resolve(s, c, n) {
        if (s === "@opentelemetry/api") resueltos++;
        return n(s, c);
      },
    });
    try {
      const { activeTraceparent } = await import("../../src/context.js");
      for (let i = 0; i < 5; i++) await activeTraceparent();
      assert.ok(resueltos <= 1, `se resolvió ${resueltos} veces en 5 llamadas`);
    } finally {
      hooks.deregister();
    }
  });
});
