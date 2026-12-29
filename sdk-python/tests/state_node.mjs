// La contraparte del SDK de Node en tests/test_broker_state.py. Argumentos: un JSON.
import { connect } from "../../sdk-node/dist/index.js";

const C = "clientes.cliente.v1";
const a = JSON.parse(process.argv[2]);
const bus = await connect({
  servers: a.url,
  service: a.service,
  environment: "produccion",
  version: "1.0.0",
  schemaBaseUrl: "https://schemas.internal",
  credentials: { nkeySeed: a.seed },
  tls: { caFile: a.ca },
});
const data = (key, version) => ({ clienteId: key, nombre: "Peña 😀", aggregateVersion: version });
let out;
if (a.modo === "escribir") {
  const outcomes = {};
  for (const key of a.keys) {
    const r = await bus.state.put(C, key, data(key, 1), { tenantId: "acme" });
    outcomes[r.outcome] = (outcomes[r.outcome] ?? 0) + 1;
  }
  const d = await bus.state.delete(C, a.keys[0], { tenantId: "acme", aggregateVersion: 2 });
  out = { outcomes, delete: d.outcome };
} else {
  const entradas = {};
  let synced;
  const listo = new Promise((r) => (synced = r));
  const sub = await bus.state.watch(C, async (e) => void (entradas[e.key] = e), {
    tenantId: "acme",
    onSynced: synced,
  });
  await listo;
  const foto = Object.keys(entradas).length;
  process.stdout.write("LISTO\n");
  const limite = Date.now() + 20000;
  while (!entradas[a.borrada]?.deleted && Date.now() < limite) await new Promise((r) => setTimeout(r, 20));
  await sub.unsubscribe();
  out = { foto, entradas, borrada: await bus.state.get(C, a.borrada, { tenantId: "acme" }) ?? null };
}
await bus.close();
process.stdout.write(JSON.stringify(out) + "\n");
