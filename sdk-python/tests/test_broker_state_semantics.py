"""
Los escenarios de `conformance/cases/state-semantics.json` con la API de Python contra un broker
real.

Los casos son datos: aquí solo se traduce su vocabulario a llamadas del SDK y se compara con
`expect`, como hacen el runner de referencia y el SDK de Node. Los intentos, la propia escritura y
los «ganchos» (un rival que escribe entre la lectura y la publicación; un acuse perdido) se miden y
se inyectan desde fuera, envolviendo las conexiones que recibe el bus.
"""

from __future__ import annotations

import asyncio
import json
import random
import re
import shutil
import socket
import subprocess
import tempfile
import time
from pathlib import Path

import pytest

pytest.importorskip("nats", reason="necesita nats-py")

import nats  # noqa: E402
from nats.js.api import DiscardPolicy, StreamConfig  # noqa: E402
from nats.js.errors import APIError, BadRequestError  # noqa: E402

import broker as entorno  # noqa: E402
from broker import Broker  # noqa: E402
from flux.client import connect  # noqa: E402

REPO = Path(__file__).resolve().parents[2]
CASOS = json.loads((REPO / "conformance/cases/state-semantics.json").read_text("utf-8"))["cases"]
CONOCIDAS = {
    "stream_add", "stream_state", "state_put", "state_delete", "state_get", "state_watch",
    "state_race",
}  # fmt: skip


def test_el_runner_entiende_todos_los_casos():
    assert len(CASOS) >= 10
    for caso in CASOS:
        assert {paso["op"] for paso in caso["steps"]} <= CONOCIDAS, caso["id"]
        assert "acl" not in caso, "los permisos se prueban en test_broker_state.py"


# ─── El lenguaje de expectativas ─────────────────────────────────────────────


def _camino(valor, ruta: str):
    for k in ruta.split("."):
        if isinstance(valor, list):
            valor = valor[int(k)] if int(k) < len(valor) else None
        else:
            valor = valor.get(k) if isinstance(valor, dict) else None
    return valor


def _cumple(valor, esperado) -> bool:
    if isinstance(esperado, dict):
        if "match" in esperado:
            return isinstance(valor, str) and re.search(esperado["match"], valor) is not None
        if "includes" in esperado:
            return str(esperado["includes"]) in (valor if isinstance(valor, list) else str(valor))
        if "gte" in esperado:
            return valor >= esperado["gte"]
        if "lte" in esperado:
            return valor <= esperado["lte"]
        if "not" in esperado:
            return not _cumple(valor, esperado["not"])
        if "present" in esperado:
            return (valor is not None) == esperado["present"]
        if "oneOf" in esperado:
            return any(_cumple(valor, x) for x in esperado["oneOf"])
    return json.dumps(valor, sort_keys=True) == json.dumps(esperado, sort_keys=True)


def _resuelve(v):
    if isinstance(v, list):
        return [_resuelve(x) for x in v]
    if isinstance(v, dict):
        return {k: _resuelve(x) for k, x in v.items()}
    if isinstance(v, str):
        return re.sub(r"\{repeat:([^:}]+):(\d+)\}", lambda m: m[1] * int(m[2]), v)
    return v


# ─── Instancias que miden ────────────────────────────────────────────────────


class _Envuelto:
    def __init__(self, objeto, **sustituye) -> None:
        self._objeto = objeto
        self.__dict__.update(sustituye)

    def __getattr__(self, nombre):
        return getattr(self._objeto, nombre)


class _Instancia:
    @classmethod
    async def abrir(cls, servers, service: str, tenant_id: str | None = None) -> _Instancia:
        yo = cls()
        yo.bus = await connect(
            servers=servers, service=service, environment="test", version="1.0.0",
            tenant_id=tenant_id, schema_base_url="https://schemas.internal",
        )  # fmt: skip
        yo.publicaciones = yo.lecturas = 0
        yo.antes_de_publicar = yo.tras_crear = None
        yo.perder_acuse = False
        nc, js = yo.bus._nc, yo.bus._js

        async def request(subject, *a, **k):
            if subject.startswith("$JS.API.DIRECT.GET."):
                yo.lecturas += 1
            return await nc.request(subject, *a, **k)

        async def publish(subject, *a, **k):
            yo.publicaciones += 1
            n = yo.publicaciones
            if yo.antes_de_publicar:
                await yo.antes_de_publicar(n)
            ack = await js.publish(subject, *a, **k)
            if yo.perder_acuse and n == 1:
                # Se aplicó, pero quien lo hizo ve el error del reenvío con la secuencia ya vieja.
                raise BadRequestError(code=400, err_code=10071, description="wrong last sequence")
            return ack

        async def add_consumer(*a, **k):
            info = await js.add_consumer(*a, **k)  # con su `num_pending` ya leído
            if yo.tras_crear:
                await yo.tras_crear()
            return info

        yo.bus._nc = _Envuelto(nc, request=request)
        yo.bus._js = _Envuelto(js, publish=publish, add_consumer=add_consumer)
        return yo


def _dato(key: str, version) -> dict:
    return {"clienteId": key, "aggregateVersion": version}


def _stream(contract: str) -> str:
    return f"STATE_{contract.split('.')[0].upper().replace('-', '_')}"


class _Mundo:
    def __init__(self, servers) -> None:
        self.servers = servers
        self.abiertas: list[_Instancia] = []

    async def __aenter__(self) -> _Mundo:
        self.nc = await nats.connect(servers=self.servers)
        self.js = self.nc.jetstream()
        self.principal = await self.instancia("crm-api")
        self.rival = await self.instancia("crm-rival")
        return self

    async def __aexit__(self, *_) -> None:
        for i in self.abiertas:
            await i.bus.close()
        await self.nc.close()

    async def instancia(self, service: str, tenant: str | None = None) -> _Instancia:
        i = await _Instancia.abrir(self.servers, service, tenant)
        self.abiertas.append(i)
        return i

    async def paso(self, a: dict) -> dict:
        op = a["op"]
        if op == "stream_add":
            config = StreamConfig(
                name=a["name"], subjects=a["subjects"], max_msgs_per_subject=1, allow_direct=True,
                max_age=0, discard=DiscardPolicy.OLD, duplicate_window=120, num_replicas=1,
            )  # fmt: skip
            try:
                await self.js.add_stream(config=config.evolve(**a.get("config", {})))
            except APIError as e:
                return {"outcome": "error", "errCode": e.err_code, "text": str(e)}
            r = await self.nc.request(f"$JS.API.STREAM.INFO.{a['name']}", b"", 2)
            return {"outcome": "ok", "config": json.loads(r.data)["config"]}
        if op == "stream_state":
            # `num_subjects` no está en `StreamState` de nats-py: se lee la respuesta tal cual.
            r = await self.nc.request(f"$JS.API.STREAM.INFO.{a['name']}", b"", 2)
            s = json.loads(r.data)["state"]
            return {
                "messages": s["messages"], "numSubjects": s.get("num_subjects", 0),
                "firstSeq": s["first_seq"], "lastSeq": s["last_seq"],
            }  # fmt: skip
        if op in ("state_put", "state_delete"):
            return await self.escribe(a)
        if op == "state_get":
            return await self.lee(a)
        if op == "state_watch":
            return await self.vigila(a)
        return await self.carrera(a)

    async def escribe(self, a: dict) -> dict:
        i = self.principal
        i.publicaciones = i.lecturas = 0
        gancho = a.get("hook", {})
        i.perder_acuse = bool(gancho.get("lostAckOnce"))

        async def rival(n: int) -> None:
            for r in gancho.get("beforePublish", []):
                if r["attempt"] == n:
                    for v in range(r["fromVersion"], r["fromVersion"] + r.get("count", 1)):
                        await self.rival.bus.state.put(
                            a["contract"], a["key"], _dato(a["key"], v), tenant_id=a["tenant"]
                        )

        i.antes_de_publicar = rival
        try:
            if a["op"] == "state_put":
                r = await i.bus.state.put(
                    a.get("contract"), a.get("key"), _dato(a.get("key"), a.get("version")),
                    tenant_id=a.get("tenant"), classification=a.get("classification"),
                )  # fmt: skip
            else:
                r = await i.bus.state.delete(
                    a.get("contract"), a.get("key"), aggregate_version=a.get("version"),
                    tenant_id=a.get("tenant"),
                )  # fmt: skip
        except Exception as e:
            return {
                "outcome": "error", "errCode": getattr(e, "code", None), "text": str(e),
                "attempts": i.lecturas,
            }  # fmt: skip
        finally:
            i.antes_de_publicar = None
            i.perder_acuse = False
        return {
            "outcome": r.outcome, "applied": r.applied, "result": r.outcome, "revision": r.revision,
            "attempts": i.lecturas,
            # hubo más lecturas que publicaciones: el reintento reconoció su propio mensaje
            "ownWrite": r.outcome == "ok" and i.lecturas > i.publicaciones,
        }  # fmt: skip

    async def lee(self, a: dict) -> dict:
        e = await self.principal.bus.state.get(a["contract"], a["key"], tenant_id=a["tenant"])
        if e:
            return {
                "entry": _entrada(e), "isNull": False, "revision": e.revision,
                "aggregateVersion": e.aggregate_version, "deleted": False,
            }  # fmt: skip
        # `get` da `None` para lo inexistente y para una lápida: se distingue mirando sin el SDK.
        d, av, t = a["contract"].split("."), a["tenant"], a["key"]
        r = await self.nc.request(
            f"$JS.API.DIRECT.GET.{_stream(a['contract'])}.state.{'.'.join(d)}.{av}.{t}", b"", 2
        )
        if (r.headers or {}).get("Status") == "404":
            return {"entry": None, "isNull": True}
        evento = json.loads(r.data)
        return {
            "entry": None, "isNull": True, "revision": int(r.headers["Nats-Sequence"]),
            "aggregateVersion": evento["data"]["aggregateVersion"],
            "deleted": re.search(r"\.deleted\.v[1-9][0-9]*$", evento["type"]) is not None,
        }  # fmt: skip

    async def vigila(self, a: dict) -> dict:
        service = a.get("service") or a["durable"].split("__state_")[0]
        inst = await self.instancia(service, a.get("tenant"))

        async def escrituras() -> None:
            for x in a.get("afterCreate", []):
                await self.rival.bus.state.put(
                    a["contract"], x["key"], _dato(x["key"], x["version"]),
                    tenant_id=x.get("tenant") or a.get("tenant") or "acme",
                )  # fmt: skip

        inst.tras_crear = escrituras
        entradas: list = []
        synced: list[int] = []

        async def handler(entrada, ctx) -> None:
            entradas.append(entrada)

        sub = await inst.bus.state.watch(
            a["contract"], handler, tenant_id=a.get("tenant"),
            on_synced=lambda: synced.append(len(entradas)),
        )  # fmt: skip
        assert sub.durable == a["durable"]
        limite = time.monotonic() + 15
        while not synced and time.monotonic() < limite:
            await asyncio.sleep(0.025)
        # Que no llegue nada más: un caso que dice `count: 3` debe fallar si llegan 4.
        n, quieto = -1, 0.0
        while quieto < 0.6 and time.monotonic() < limite:
            await asyncio.sleep(0.05)
            quieto = quieto + 0.05 if len(entradas) == n else 0.0
            n = len(entradas)
        await sub.unsubscribe()
        assert len(synced) <= 1, "on_synced se llamó más de una vez"
        return {
            "count": len(entradas), "keys": [e.key for e in entradas],
            "entries": [_entrada(e) for e in entradas],
            "syncedImmediately": synced == [0],
            "syncedAtIndex": synced[0] - 1 if synced else None,
        }  # fmt: skip

    async def carrera(self, a: dict) -> dict:
        res = {"ok": 0, "stale": 0, "conflict": 0, "other": 0}
        instancias = [await self.instancia(f"crm-{i}") for i in range(a["instances"])]

        async def escribir(inst: _Instancia, v: int):
            return await inst.bus.state.put(
                a["contract"], a["key"], _dato(a["key"], v), tenant_id=a["tenant"]
            )

        async def una(n: int, inst: _Instancia) -> None:
            for v in range(a["from"], a["to"] + 1):
                if not (v % a["instances"] == n or random.random() < 0.3):
                    continue
                await asyncio.sleep(random.random() * 0.004)
                try:
                    r = await escribir(inst, v)
                    res[r.outcome] += 1
                except Exception as e:
                    conflicto = getattr(e, "code", None) == "STATE_CONFLICT"
                    res["conflict" if conflicto else "other"] += 1

        await asyncio.gather(*(una(n, i) for n, i in enumerate(instancias)))
        leer = instancias[0].bus.state.get
        fin = await leer(a["contract"], a["key"], tenant_id=a["tenant"])
        # Un conflicto es RETRYABLE: la aplicación reintenta hasta que no lo haya.
        for _ in range(10):
            if fin and fin.aggregate_version == a["to"]:
                break
            try:
                await escribir(instancias[0], a["to"])
            except Exception:
                pass
            fin = await leer(a["contract"], a["key"], tenant_id=a["tenant"])
        return {"finalVersion": fin and fin.aggregate_version, **res}


def _entrada(e) -> dict:
    return {
        "key": e.key, "tenantId": e.tenant_id, "deleted": e.deleted, "data": e.data,
        "aggregateVersion": e.aggregate_version, "revision": e.revision,
    }  # fmt: skip


async def _ejecuta(servers, caso: dict) -> None:
    fallos, comprobadas = [], 0
    async with _Mundo(servers) as mundo:
        for n, paso in enumerate(caso["steps"], 1):
            obs = await mundo.paso(_resuelve(paso))
            for ruta, esperado in paso.get("expect", {}).items():
                comprobadas += 1
                if not _cumple(_camino(obs, ruta), _resuelve(esperado)):
                    fallos.append(
                        f"paso {n} ({paso.get('title', paso['op'])}): {ruta} = "
                        f"{_camino(obs, ruta)!r}, se esperaba {esperado!r} [{str(obs)[:300]}]"
                    )
    assert not fallos, "\n".join(fallos)
    assert comprobadas > 0


@pytest.mark.parametrize(
    "caso", [c for c in CASOS if c.get("topology", "single") == "single"], ids=lambda c: c["id"]
)
def test_un_nodo(caso):
    servidor = Broker()
    servidor.start()
    try:
        asyncio.run(asyncio.wait_for(_ejecuta(servidor.url, caso), 60))
    finally:
        servidor.remove()


# ─── Cluster de tres nodos: bajo carrera el conflicto es 10164 ───────────────


def _puertos(n: int) -> list[int]:
    inicio, fin = (int(x) for x in entorno._RANGO.split("-"))
    abiertos: list[socket.socket] = []
    try:
        for p in range(fin, inicio - 1, -1):
            s = socket.socket()
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                s.bind(("127.0.0.1", p))
            except OSError:
                s.close()
                continue
            abiertos.append(s)
            if len(abiertos) == n:
                return [x.getsockname()[1] for x in abiertos]
        raise RuntimeError("no quedan puertos libres")
    finally:
        for s in abiertos:
            s.close()


@pytest.fixture(scope="module")
def cluster():
    binario = entorno.binario()
    carpeta = tempfile.mkdtemp(prefix="flux-cluster-")
    puertos = _puertos(6)
    clientes, rutas = puertos[:3], puertos[3:]
    urls_de_ruta = ", ".join(f'"nats://127.0.0.1:{p}"' for p in rutas)
    procesos = []
    try:
        for i, (puerto, ruta) in enumerate(zip(clientes, rutas)):
            conf = Path(carpeta) / f"n{i}.conf"
            conf.write_text(
                f'listen: "127.0.0.1:{puerto}"\nserver_name: n{i}\n'
                f'jetstream {{ store_dir: "{carpeta}/n{i}" }}\n'
                f'cluster {{ name: c, listen: "127.0.0.1:{ruta}", routes: [{urls_de_ruta}] }}\n'
            )
            procesos.append(
                subprocess.Popen(
                    [binario, "-c", str(conf)],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                )  # fmt: skip
            )
        servers = [f"nats://127.0.0.1:{p}" for p in clientes]
        asyncio.run(_lider(servers))
        yield servers
    finally:
        for p in procesos:
            p.kill()
            p.wait()
        shutil.rmtree(carpeta, ignore_errors=True)


async def _lider(servers) -> None:
    """Hasta que la capa de metadatos elige líder, un R3 no se acepta."""
    limite = time.monotonic() + 30
    while True:
        try:
            nc = await nats.connect(servers=servers)
            try:
                js = nc.jetstream(timeout=2)
                await js.add_stream(name="SONDA", subjects=["sonda.>"], num_replicas=3)
                await js.delete_stream("SONDA")
                return
            finally:
                await nc.close()
        except Exception:
            if time.monotonic() > limite:
                raise
            await asyncio.sleep(0.25)


@pytest.mark.parametrize(
    "caso", [c for c in CASOS if c.get("topology") == "cluster3"], ids=lambda c: c["id"]
)
def test_cluster(cluster, caso):
    asyncio.run(asyncio.wait_for(_ejecuta(cluster, caso), 90))


def test_control_el_broker_contesta_10164_bajo_carrera(cluster):
    """El caso de cluster pasaría también si nunca hubiera conflicto: aquí se miden los códigos."""

    async def caso() -> dict[int, int]:
        nc = await nats.connect(servers=cluster)
        js = nc.jetstream()
        await js.add_stream(
            name="STATE_CARRERA", subjects=["state.carrera.>"], max_msgs_per_subject=1,
            allow_direct=True, num_replicas=3,
        )  # fmt: skip
        subject = "state.carrera.cosa.v1.acme.k"
        codigos: dict[int, int] = {}
        secuencia = 0
        for ronda in range(15):
            r = await asyncio.gather(
                *(
                    js.publish(
                        subject, f"{ronda}-{i}".encode(),
                        headers={"Nats-Expected-Last-Subject-Sequence": str(secuencia)},
                    )
                    for i in range(8)
                ),
                return_exceptions=True,
            )  # fmt: skip
            for x in r:
                if isinstance(x, APIError):
                    codigos[x.err_code] = codigos.get(x.err_code, 0) + 1
                else:
                    secuencia = x.seq
        await js.delete_stream("STATE_CARRERA")
        await nc.close()
        return codigos

    codigos = asyncio.run(caso())
    print("conflictos por código:", codigos)
    assert codigos and set(codigos) <= {10071, 10164}
    assert 10164 in codigos, codigos
