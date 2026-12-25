"""
Estado replicado contra un broker real.

Arriba, con el entorno seguro (`secure.py`): TLS, los permisos EXACTOS que genera `gen-acl.mjs` para
`examples/services.json` y lo que crea `flux provision`; la contraparte es el SDK de Node.
Abajo, con un broker abierto, lo que no depende de los permisos.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from pathlib import Path

import pytest

pytest.importorskip("nats", reason="necesita nats-py")
pytest.importorskip("cryptography", reason="el entorno seguro genera una PKI")

import nats  # noqa: E402
from nats.js.api import (  # noqa: E402
    AckPolicy,
    ConsumerConfig,
    DeliverPolicy,
    StreamConfig,
)

import secure  # noqa: E402
from broker import Broker, until  # noqa: E402
from flux.client import ConsumerConfigMismatchError, connect  # noqa: E402
from flux.envelope import parse_event, serialize  # noqa: E402
from flux.errors import (  # noqa: E402
    NotProvisionedError,
    PermanentError,
    PermissionDeniedError,
    RetryableError,
)
from flux.metrics import InMemoryMetrics  # noqa: E402
from flux.signing import SigningOptions, generate_key_pair  # noqa: E402
from flux.state_errors import MissingAggregateVersionError  # noqa: E402
from flux.state_protocol import build_state_event, state_durable_name  # noqa: E402
from flux.tenant import TenantIsolationError  # noqa: E402
from flux.validation import ValidationOptions, load_bundle  # noqa: E402
from helpers import Registro  # noqa: E402

C = "clientes.cliente.v1"
STREAM = "STATE_CLIENTES"
AQUI = Path(__file__).resolve().parent
#: Si aparece en un log o en la DLQ, se ha filtrado `data` o el mensaje de una excepción.
PII = "maria.pena@example.com"


def dato(key: str, version: int = 1) -> dict:
    return {"clienteId": key, "nombre": "Peña 😀", "email": PII, "aggregateVersion": version}


def sin_email(key: str, version: int = 1) -> dict:
    return {k: v for k, v in dato(key, version).items() if k != "email"}


async def _nada(entrada, ctx) -> None:
    pass


def _prueba(caso):
    """Ejecuta una corrutina con límite: un `watch` mudo no puede colgar la suite."""
    asyncio.run(asyncio.wait_for(caso, 90))


class _Recoge:
    def __init__(self) -> None:
        self.entradas: list = []
        self.synced = asyncio.Event()
        self.foto = -1

    async def __call__(self, entrada, ctx) -> None:
        self.entradas.append(entrada)

    def al_dia(self) -> None:
        self.foto = len(self.entradas)
        self.synced.set()

    async def abrir(self, bus, **kw):
        sub = await bus.state.watch(C, self, on_synced=self.al_dia, **kw)
        await asyncio.wait_for(self.synced.wait(), 20)
        return sub


async def _node(env, modo: str, service: str, **extra):
    if not (AQUI.parents[1] / "sdk-node" / "dist" / "index.js").is_file():
        secure._falta("falta el SDK de Node compilado: `(cd sdk-node && npm ci && npm run build)`")
    argumentos = {
        "modo": modo, "service": service, "url": env.url, "seed": env.claves[service].seed,
        "ca": env.pki.ca, **extra,
    }  # fmt: skip
    return await asyncio.create_subprocess_exec(
        "node", str(AQUI / "state_node.mjs"), json.dumps(argumentos),
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )  # fmt: skip


async def _salida(proceso) -> dict:
    out, err = await asyncio.wait_for(proceso.communicate(), 60)
    assert proceso.returncode == 0, err.decode()
    return json.loads(out.decode().strip().splitlines()[-1])


CLAVES = [f"cli-{i}" for i in range(100)]


def test_ciclo_python_escribe_y_node_observa():
    async def caso():
        async with secure.entorno() as env:
            async with env.connect_as("crm-api") as dueno:
                for k in CLAVES:
                    r = await dueno.state.put(C, k, dato(k), tenant_id="acme")
                    assert r.outcome == "ok"
                node = await _node(env, "observar", "tienda-web", borrada=CLAVES[0])
                assert await asyncio.wait_for(node.stdout.readline(), 30) == b"LISTO\n"
                await dueno.state.delete(C, CLAVES[0], aggregate_version=2, tenant_id="acme")
                visto = await _salida(node)
            assert visto["foto"] == 100 and len(visto["entradas"]) == 100
            assert visto["entradas"][CLAVES[0]]["deleted"] is True
            assert visto["entradas"][CLAVES[7]]["data"] == dato(CLAVES[7])
            assert visto["borrada"] is None
            assert env.denegaciones() == []

    _prueba(caso())


def test_ciclo_node_escribe_y_python_observa():
    async def caso():
        async with secure.entorno() as env:
            node = await _node(env, "escribir", "crm-api", keys=CLAVES)
            assert await _salida(node) == {"outcomes": {"ok": 100}, "delete": "ok"}
            vistas, todas = _Recoge(), _Recoge()
            web, informes = env.connect_as("tienda-web"), env.connect_as("informes-api")
            async with web as tienda, informes as inf:
                await vistas.abrir(tienda, tenant_id="acme")
                await todas.abrir(inf)
                assert (vistas.foto, todas.foto) == (100, 100)
                por_clave = {e.key: e for e in vistas.entradas}
                assert por_clave[CLAVES[0]].deleted and por_clave[CLAVES[0]].data is None
                assert por_clave[CLAVES[7]].data == {
                    "clienteId": CLAVES[7], "nombre": "Peña 😀", "aggregateVersion": 1,
                }  # fmt: skip
                assert await tienda.state.get(C, CLAVES[0], tenant_id="acme") is None
                leida = await tienda.state.get(C, CLAVES[1], tenant_id="acme")
                assert (leida.aggregate_version, leida.tenant_id) == (1, "acme")
                async with env.connect_as("crm-api") as dueno:
                    await dueno.state.delete(C, CLAVES[1], aggregate_version=2, tenant_id="acme")
                await until(lambda: len(vistas.entradas) == 101, 10, "la lápida en vivo")
                assert vistas.entradas[-1].key == CLAVES[1] and vistas.entradas[-1].deleted
                assert await tienda.state.get(C, CLAVES[1], tenant_id="acme") is None
            assert env.denegaciones() == []

    _prueba(caso())


def test_dos_escritores_convergen_en_la_version_mayor():
    async def caso():
        async with secure.entorno() as env:
            async with env.connect_as("crm-api") as a, env.connect_as("crm-api") as b:
                resultados: list[str] = []

                async def escribir(bus, versiones):
                    for v in versiones:
                        try:
                            r = await bus.state.put(C, "cli-1", dato("cli-1", v), tenant_id="acme")
                            resultados.append(r.outcome)
                        except RetryableError as e:
                            resultados.append(e.code)

                await asyncio.gather(escribir(a, range(1, 40, 2)), escribir(b, range(2, 41, 2)))
                await a.state.put(C, "cli-1", dato("cli-1", 40), tenant_id="acme")
                final = await b.state.get(C, "cli-1", tenant_id="acme")
                assert final.aggregate_version == 40
                assert set(resultados) <= {"ok", "stale", "STATE_CONFLICT"} and "ok" in resultados
            assert env.denegaciones() == []

    _prueba(caso())


DUR = "tienda-web__state_clientes_cliente_v1__acme"
PERMISOS = {
    "sin-get": ("tienda-web", f"$JS.API.DIRECT.GET.{STREAM}.state.{C}.acme.*"),
    "sin-info": ("tienda-web", f"$JS.API.CONSUMER.INFO.{STREAM}.{DUR}"),
    "sin-pull": ("tienda-web", f"$JS.API.CONSUMER.MSG.NEXT.{STREAM}.{DUR}"),
    "sin-dlq-info": ("tienda-web", "$JS.API.STREAM.INFO.DLQ_CLIENTES"),
    "sin-escribir": ("crm-api", "state.clientes.>"),
    "sin-releer": ("crm-api", f"$JS.API.DIRECT.GET.{STREAM}.state.clientes.>"),
}


def test_cada_permiso_quitado_se_nota_y_el_tenant_lo_confina_el_broker():
    variantes = {n: secure.Variante(base, quitar=(p,)) for n, (base, p) in PERMISOS.items()}

    async def denegado(coro, sujeto: str) -> None:
        with pytest.raises(PermissionDeniedError) as e:
            await asyncio.wait_for(coro, 20)
        assert sujeto.lower() in str(e.value).lower(), e.value

    async def caso():
        async with secure.entorno(variantes=variantes) as env:
            async with env.connect_as("crm-api") as dueno:
                await dueno.state.put(C, "cli-1", dato("cli-1"), tenant_id="acme")
            async with env.connect_as("tienda-web") as bus:
                put = bus.state.put(C, "cli-1", dato("cli-1", 2), tenant_id="acme")
                await denegado(put, f"state.{C}.acme.cli-1")
                await denegado(bus.state.get(C, "cli-1", tenant_id="globex"), ".globex.cli-1")
                await denegado(bus.state.watch(C, _nada, tenant_id="globex"), "__globex")
                await denegado(bus.state.watch(C, _nada), "CONSUMER.INFO")
                assert await bus.state.get(C, "cli-1", tenant_id="acme") is not None
            for nombre in ("sin-get", "sin-info", "sin-pull", "sin-dlq-info"):
                async with env.connect_as(nombre) as bus:
                    if nombre == "sin-get":
                        llamada = bus.state.get(C, "cli-1", tenant_id="acme")
                    else:
                        llamada = bus.state.watch(C, _nada, tenant_id="acme")
                    await denegado(llamada, PERMISOS[nombre][1].rstrip("*>"))
                    assert not bus._loops, f"{nombre}: quedó un consumo mudo en marcha"
            for nombre in ("sin-escribir", "sin-releer"):
                async with env.connect_as(nombre) as bus:
                    put = bus.state.put(C, "cli-1", dato("cli-1", 2), tenant_id="acme")
                    await denegado(put, "state.clientes.cliente.v1.acme.cli-1")

    _prueba(caso())


def test_aislamiento_estricto_exige_tenant():
    async def caso():
        async with secure.entorno() as env:
            async with env.connect_as("informes-api", tenant_isolation="strict") as bus:
                with pytest.raises(TenantIsolationError):
                    await bus.state.watch(C, _nada)
            async with env.connect_as(
                "tienda-web", tenant_isolation="strict", tenant_id="acme"
            ) as bus:
                sub = await bus.state.watch(C, _nada)
                assert sub.durable == DUR
            assert env.denegaciones() == []

    _prueba(caso())


def test_sin_aprovisionar():
    async def caso():
        async with secure.entorno(provisionar=False) as env:
            async with env.connect_as("crm-api") as dueno:
                with pytest.raises(NotProvisionedError, match="flux provision"):
                    await dueno.state.put(C, "cli-1", dato("cli-1"), tenant_id="acme")
                with pytest.raises(NotProvisionedError, match="allow_direct"):
                    await dueno.state.get(C, "cli-1", tenant_id="acme")
            async with env.connect_as("tienda-web") as tienda:
                with pytest.raises(NotProvisionedError, match="flux provision"):
                    await tienda.state.watch(C, _nada, tenant_id="acme")
                assert not tienda._loops

    _prueba(caso())


async def _dlq(env) -> list[tuple[str, dict, bytes, dict]]:
    async with env.ops() as nc:
        js = nc.jetstream()
        estado = (await js.stream_info("DLQ_CLIENTES")).state
        out = []
        for seq in range(estado.first_seq, estado.last_seq + 1):
            m = await js.get_msg("DLQ_CLIENTES", seq)
            out.append((m.subject, json.loads(m.data), m.data, m.headers or {}))
        return out


def test_dlq_y_poison_sin_copiar_ni_un_dato():
    async def caso():
        registro = Registro()
        poison: list = []
        muertos: list = []
        metricas = InMemoryMetrics()
        async with secure.entorno() as env:
            async with env.connect_as("crm-api") as dueno:
                for k in ("permanente", "ajeno", "reintento", "bien"):
                    await dueno.state.put(C, k, dato(k), tenant_id="acme")
            intentos: dict[str, int] = {}

            async def handler(e, ctx):
                intentos[e.key] = ctx.attempt
                if e.key == "permanente":
                    raise PermanentError("cliente vetado", code="CLIENTE_VETADO")
                if e.key == "ajeno":
                    error = ValueError(f"duplicate key ({PII})")
                    error.status = 422  # ajeno a flux, pero PERMANENT por su estado HTTP
                    raise error
                if e.key == "reintento" and ctx.attempt == 1:
                    raise RetryableError(f"503 de {PII}", retry_after_ms=100)

            async with env.ops() as nc:
                js = nc.jetstream()
                await js.publish(f"state.{C}.acme.roto", f'{{"email":"{PII}"'.encode())
                ajeno = build_state_event(
                    contract=C, tenant_id="globex", key="cruzado", data=dato("cruzado"), id="x-1",
                    source="/t/x", time="2026-08-20T10:25:39.412Z", correlationid="x-1",
                    producerversion="1.0.0",
                )  # fmt: skip
                await js.publish(f"state.{C}.acme.cruzado", serialize(ajeno))
                propio = serialize(ajeno).replace(b"globex", b"acme")
                propio = propio.replace(b"cruzado", b"secreto")
                await js.publish(
                    f"state.{C}.acme.secreto", propio.replace(b"confidential", b"restricted")
                )
            async with env.connect_as(
                "tienda-web", logger=registro.logger, metrics=metricas,
                on_poison=poison.append, on_dlq=muertos.append,
            ) as bus:  # fmt: skip
                await bus.state.watch(C, handler, tenant_id="acme")
                await until(lambda: len(muertos) == 5 and intentos.get("reintento") == 2, 20, "dlq")
            guardados = await _dlq(env)
            assert env.denegaciones() == []

        errores = {cuerpo["subject"]: cuerpo for _, cuerpo, _, _ in guardados}
        assert {s for s, *_ in guardados} == {f"dlq.state.{C}"}
        codigos = {k: v["dlqerror"].split(":")[0] for k, v in errores.items()}
        assert codigos == {
            "permanente": "CLIENTE_VETADO", "ajeno": "HTTP_422",
            "cruzado": "STATE_SUBJECT_MISMATCH", "secreto": "INVALID_DATACLASSIFICATION",
            "roto": "MALFORMED_JSON",
        }, codigos  # fmt: skip
        assert errores["permanente"]["dlqerror"] == "CLIENTE_VETADO: cliente vetado"
        for subject, cuerpo, crudo, cabeceras in guardados:
            assert PII.encode() not in crudo, cuerpo["subject"]
            assert set(cuerpo["data"]) == {"key", "revision"} and list(cuerpo)[-1] == "data"
            assert cabeceras["Nats-Msg-Id"].startswith("dlq-") and "Nats-TTL" not in cabeceras
            assert cuerpo["dlqconsumer"] == DUR
        assert sorted(p.error.code for p in poison) == [
            "INVALID_DATACLASSIFICATION", "MALFORMED_JSON", "STATE_SUBJECT_MISMATCH",
        ]  # fmt: skip
        assert all(p.raw == b"" and p.error.__cause__ is None for p in poison)
        assert PII not in "\n".join(registro.lineas)
        contadores = metricas.snapshot()["counters"]
        serie = f'consumer="tienda-web__state_clientes_cliente_v1",outcome="ok",subject="state.{C}"'
        assert contadores[f"flux_events_consumed_total{{{serie}}}"] == 2, contadores

    _prueba(caso())


def test_sin_permiso_de_dlq_la_entrada_no_se_pierde():
    async def caso():
        registro = Registro()
        variantes = {"sin-dlq": secure.Variante("tienda-web", quitar=(f"dlq.state.{C}",))}
        async with secure.entorno(variantes=variantes) as env:
            async with env.connect_as("crm-api") as dueno:
                await dueno.state.put(C, "cli-1", dato("cli-1"), tenant_id="acme")

            async def mata(e, ctx):
                raise PermanentError("no")

            async with env.connect_as("sin-dlq", logger=registro.logger) as bus:
                sub = await bus.state.watch(C, mata, tenant_id="acme")
                await until(lambda: any("DLQ" in x for x in registro.lineas), 30, "el aviso")
                await sub.unsubscribe()
            async with env.ops() as nc:
                info = await nc.jetstream().consumer_info(STREAM, DUR)
                assert info.num_ack_pending == 1, "se dio por tratada sin estar en la DLQ"
                assert (await nc.jetstream().stream_info("DLQ_CLIENTES")).state.messages == 0

    _prueba(caso())


# ─── Broker abierto ──────────────────────────────────────────────────────────


@contextlib.asynccontextmanager
async def abierto(**opciones):
    servidor = Broker()
    servidor.start()
    nc = await nats.connect(servidor.url)
    js = nc.jetstream()
    await js.add_stream(
        config=StreamConfig(
            name=STREAM, subjects=["state.clientes.>"], max_msgs_per_subject=1, allow_direct=True
        )
    )
    buses = []

    async def bus(**kw):
        base = dict(
            servers=servidor.url, service="crm-api", environment="test", version="1.0.0",
            schema_base_url="https://schemas.internal", tenant_id="acme",
        )  # fmt: skip
        buses.append(await connect(**{**base, **opciones, **kw}))
        return buses[-1]

    try:
        yield bus, js, servidor
    finally:
        for b in buses:
            await asyncio.wait_for(b.close(), 30)
        await nc.close()
        servidor.remove()


@pytest.mark.parametrize(
    "cambio",
    [
        {"filter_subject": f"state.{C}.globex.*"},
        {"deliver_policy": DeliverPolicy.ALL},
        {"max_ack_pending": 1000},
    ],
    ids=["otro-tenant", "toda-la-historia", "ventana"],
)
def test_un_durable_mal_aprovisionado_no_se_usa(cambio):
    async def caso():
        async with abierto() as (bus, js, _):
            durable = state_durable_name("crm-api", C, "acme")
            base = dict(
                name=durable, durable_name=durable, filter_subject=f"state.{C}.acme.*",
                ack_policy=AckPolicy.EXPLICIT, ack_wait=30, max_deliver=6,
                backoff=[30, 60, 300, 900, 1800], max_ack_pending=256,
                deliver_policy=DeliverPolicy.LAST_PER_SUBJECT,
            )  # fmt: skip
            await js.add_consumer(STREAM, config=ConsumerConfig(**{**base, **cambio}))
            b = await bus()
            if "max_ack_pending" in cambio:
                # Lo que se puede corregir se corrige, como en `subscribe`.
                await b.state.watch(C, _nada)
                assert (await js.consumer_info(STREAM, durable)).config.max_ack_pending == 256
            else:
                with pytest.raises(ConsumerConfigMismatchError):
                    await b.state.watch(C, _nada)
                assert not b._loops

    _prueba(caso())


def test_sin_allow_direct_es_not_provisioned():
    async def caso():
        async with abierto() as (bus, js, _):
            await js.add_stream(config=StreamConfig(name="STATE_PAGOS", subjects=["state.pagos.>"]))
            b = await bus()
            with pytest.raises(NotProvisionedError, match="allow_direct"):
                await b.state.put("pagos.pago.v1", "p", {"aggregateVersion": 1})

    _prueba(caso())


def test_sin_broker_no_se_queda_colgado_ni_deja_duda():
    async def caso():
        async with abierto() as (bus, _, servidor):
            b = await bus()
            servidor.stop()
            await until(lambda: not b.connected, 10, "desconexión")
            for llamada in (b.state.put(C, "a", dato("a")), b.state.get(C, "a")):
                with pytest.raises(RetryableError) as e:
                    await llamada
                assert e.value.code == "NOT_CONNECTED"
            servidor.start()

    _prueba(caso())


def test_parar_espera_al_handler_y_devuelve_el_resto():
    async def caso():
        async with abierto() as (bus, js, _):
            b = await bus()
            for i in range(20):
                await b.state.put(C, f"k{i}", dato(f"k{i}"))
            dentro, seguir = asyncio.Event(), asyncio.Event()
            vistas: list[str] = []
            al_dia: list[int] = []

            async def lento(e, ctx):
                dentro.set()
                await seguir.wait()
                vistas.append(e.key)

            sub = await b.state.watch(C, lento, on_synced=lambda: al_dia.append(1))
            await asyncio.wait_for(dentro.wait(), 10)
            parada = asyncio.create_task(sub.unsubscribe())
            await asyncio.sleep(0.3)
            assert not parada.done(), "no esperó al handler en curso"
            seguir.set()
            await asyncio.wait_for(parada, 10)
            info = await js.consumer_info(STREAM, sub.durable)
            assert vistas == ["k0"] and al_dia == [] and not b._loops
            assert info.num_ack_pending + info.num_pending == 19
            otra = _Recoge()
            await otra.abrir(b)
            assert sorted(e.key for e in otra.entradas) == sorted(f"k{i}" for i in range(1, 20))

    _prueba(caso())


def test_dos_copias_se_reparten_las_claves_y_las_dos_quedan_al_dia():
    async def caso():
        async with abierto() as (bus, _, _s):
            a, b = await bus(), await bus()
            for i in range(30):
                await a.state.put(C, f"k{i}", dato(f"k{i}"))
            vistas: list[str] = []
            listas = [asyncio.Event(), asyncio.Event()]

            async def handler(e, ctx):
                await asyncio.sleep(0.01)
                vistas.append(e.key)

            for copia, lista in zip((a, b), listas):
                await copia.state.watch(C, handler, on_synced=lista.set)
            await asyncio.wait_for(asyncio.gather(*(x.wait() for x in listas)), 20)
            assert sorted(vistas) == sorted(f"k{i}" for i in range(30))
            replica = _Recoge()
            sub = await replica.abrir(b, replica=0)
            assert sub.durable.endswith("__acme__R0") and replica.foto == 30

    _prueba(caso())


def test_un_durable_borrado_se_reabre_sin_repetir_on_synced():
    async def caso():
        async with abierto() as (bus, js, _):
            b = await bus()
            await b.state.put(C, "a", dato("a"))
            recoge = _Recoge()
            al_dia: list[int] = []
            sub = await b.state.watch(C, recoge, on_synced=lambda: al_dia.append(1))
            await until(lambda: al_dia == [1], 10, "synced")
            config = (await js.consumer_info(STREAM, sub.durable)).config
            await js.delete_consumer(STREAM, sub.durable)
            await asyncio.sleep(0.3)
            await js.add_consumer(STREAM, config=config)
            await until(lambda: len(recoge.entradas) == 2, 40, "la foto otra vez")
            assert al_dia == [1]

    _prueba(caso())


def test_firma_y_contexto_heredado():
    async def caso():
        clave = generate_key_pair()
        publicas = {"crm-api-1": clave.public_key_pem}
        async with abierto() as (bus, js, _):
            firma = SigningOptions(private_key_pem=clave.private_key_pem, key_id="crm-api-1")
            dueno = await bus(signing=firma)
            sin_firma = await bus()
            await dueno.state.put(C, "firmada", dato("firmada"))
            await sin_firma.state.put(C, "cruda", dato("cruda"))
            muertos: list = []
            vistas: list[str] = []
            observador = await bus(
                service="tienda", on_dlq=muertos.append,
                signing=SigningOptions(public_keys=publicas, verify="require"),
            )  # fmt: skip

            async def deriva(e, ctx):
                vistas.append(e.key)
                await observador.state.put("clientes.copia.v1", e.key, {"aggregateVersion": 1})

            await observador.state.watch(C, deriva)
            await until(lambda: vistas == ["firmada"] and len(muertos) == 1, 20, "firma")
            assert muertos[0].classification.code == "MISSING_SIGNATURE"
            assert "signature" not in muertos[0].event.to_dict()

            async def del_stream(subject):
                return parse_event((await js.get_last_msg(STREAM, subject)).data)

            origen = await del_stream(f"state.{C}.acme.firmada")
            await asyncio.sleep(0.3)
            derivado = await del_stream("state.clientes.copia.v1.acme.firmada")
            assert derivado.correlationid == origen.correlationid
            assert derivado.causationid == origen.id

    _prueba(caso())


def test_al_leer_se_exigen_la_version_y_el_esquema():
    pytest.importorskip("jsonschema")

    async def caso():
        bundle = load_bundle(AQUI.parents[1] / "schemas" / "bundle.json")
        base = dict(
            contract=C, tenant_id="acme", source="/t/x", time="2026-08-20T10:25:39.412Z",
            correlationid="x", producerversion="1.0.0", dataschema=bundle.state[C],
        )  # fmt: skip
        bueno = {"clienteId": "a", "nombre": "Ana", "email": PII, "aggregateVersion": 1}
        async with abierto() as (bus, js, _):
            malo = {**bueno, "nombre": "", "email": "secreto-sin-arroba"}
            for key, data in (("bien", bueno), ("esquema", malo)):
                evento = build_state_event(key=key, data=data, id=key, **base)
                await js.publish(f"state.{C}.acme.{key}", serialize(evento))
            sin = serialize(build_state_event(key="version", data=bueno, id="v", **base))
            await js.publish(
                f"state.{C}.acme.version", sin.replace(b',"aggregateVersion":1', b"")
            )
            muertos: list = []
            vistas: list[str] = []

            async def handler(e, ctx):
                vistas.append(e.key)

            b = await bus(
                validation=ValidationOptions(mode="strict", bundle=bundle, on_consume=True),
                on_dlq=muertos.append
            )
            await b.state.watch(C, handler)
            await until(lambda: len(muertos) == 2 and vistas, 20, "dlq")
            assert vistas == ["bien"]
            codigos = {m.event.subject: m.classification.code for m in muertos}
            assert codigos == {"esquema": "INVALID_SCHEMA", "version": "MISSING_AGGREGATE_VERSION"}
            assert all("secreto" not in m.event.dlqerror for m in muertos)
            with pytest.raises(MissingAggregateVersionError):
                await b.state.get(C, "version")

    _prueba(caso())
