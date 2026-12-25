"""Estado replicado sin broker: lo puro (protocol.json, los vectores) y la escritura."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("nats", reason="necesita nats-py")

import nats.errors  # noqa: E402
from nats.js.errors import APIError, BadRequestError  # noqa: E402

import conformance_harness  # noqa: E402
import flux.publish  # noqa: E402
from flux.client import ConnectOptions, FluxBus  # noqa: E402
from flux.context import EventContext, use_context  # noqa: E402
from flux.envelope import parse_event, serialize  # noqa: E402
from flux.errors import (  # noqa: E402
    ErrorClass,
    InvalidDataClassificationError,
    PoisonError,
    ReservedDomainError,
    RetryableError,
)
from flux.metrics import InMemoryMetrics  # noqa: E402
from flux.state_errors import (  # noqa: E402
    InvalidStateContractError,
    InvalidStateKeyError,
    InvalidTenantForStateError,
    MissingAggregateVersionError,
    RestrictedStateEntryError,
    StateConflictError,
    StateSubjectMismatchError,
)
from flux.state_protocol import (  # noqa: E402
    aggregate_version_of,
    assert_identity,
    assert_state_key,
    assert_state_tenant,
    build_state_event,
    build_state_tombstone,
    parse_state_contract,
    state_dlq_subject,
    state_durable_name,
    state_filter_subject,
    state_subject,
)
from flux.validation import SchemaValidationError, ValidationOptions, load_bundle  # noqa: E402

REPO = Path(__file__).resolve().parents[2]
ESTADO = json.loads((REPO / "protocol.json").read_text(encoding="utf-8"))["state"]
VECTORES = json.loads((REPO / "conformance/harness/vectors.json").read_text(encoding="utf-8"))
BUNDLE = load_bundle(REPO / "schemas/bundle.json")
C = "clientes.cliente.v1"
DATOS = {"clienteId": "cli-1", "nombre": "Ana", "email": "ana@example.com", "aggregateVersion": 3}


# ─── protocol.json ───────────────────────────────────────────────────────────


@pytest.mark.parametrize("contrato", ESTADO["contract"]["valid"])
def test_contratos_validos(contrato):
    assert parse_state_contract(contrato).contract == contrato


@pytest.mark.parametrize(
    "contrato", [*ESTADO["contract"]["invalid"], "clientes.cliente.v1\n", None]
)
def test_contratos_invalidos(contrato):
    # `state.…` es un dominio reservado, que se evalúa antes.
    reservado = isinstance(contrato, str) and contrato.startswith("state.")
    esperado = ReservedDomainError if reservado else InvalidStateContractError
    with pytest.raises(esperado) as e:
        parse_state_contract(contrato)
    assert e.value.code == ("RESERVED_DOMAIN" if reservado else "INVALID_STATE_CONTRACT")
    assert e.value.flux_class is ErrorClass.PERMANENT


@pytest.mark.parametrize("dominio", ["dlq", "state", "rpc", "system"])
def test_dominios_reservados(dominio):
    with pytest.raises(ReservedDomainError):
        parse_state_contract(f"{dominio}.cosa.v1")
    assert parse_state_contract(f"{dominio}s.cosa.v1").domain == f"{dominio}s"


@pytest.mark.parametrize("clave", [*ESTADO["key"]["valid"], "a" * 128])
def test_claves_validas(clave):
    assert_state_key(clave)


@pytest.mark.parametrize("clave", [*ESTADO["key"]["invalid"], "cli-1\n", "a" * 129, 7, None])
def test_claves_invalidas(clave):
    with pytest.raises(InvalidStateKeyError) as e:
        assert_state_key(clave)
    assert (e.value.code, e.value.flux_class) == ("INVALID_STATE_KEY", ErrorClass.PERMANENT)


@pytest.mark.parametrize("tenant", [*ESTADO["tenant"]["valid"], "a" * 64])
def test_tenants_validos(tenant):
    assert_state_tenant(tenant)


@pytest.mark.parametrize("tenant", [*ESTADO["tenant"]["invalid"], "a" * 65, "acme\n", None, 42])
def test_tenants_invalidos(tenant):
    with pytest.raises(InvalidTenantForStateError) as e:
        assert_state_tenant(tenant)
    assert (e.value.code, e.value.flux_class) == ("INVALID_TENANT_FOR_STATE", ErrorClass.PERMANENT)


@pytest.mark.parametrize("subject", ESTADO["subject"]["valid"])
def test_subjects(subject):
    partes = subject.split(".")
    assert state_subject(".".join(partes[1:4]), partes[4], partes[5]) == subject


def test_nombres():
    assert state_durable_name("tienda-web", C) == "tienda-web__state_clientes_cliente_v1"
    assert (
        state_durable_name("tienda-web", "logistica.linea-envio.v2", "acme-corp", 0)
        == "tienda-web__state_logistica_linea_envio_v2__acme_corp__R0"
    )
    for mala in (-1, 1000, 1.5, True):
        with pytest.raises(ValueError):
            state_durable_name("tienda-web", C, None, mala)
    assert state_filter_subject(C) == f"state.{C}.*.*"
    assert state_filter_subject(C, "acme") == f"state.{C}.acme.*"
    assert state_dlq_subject(C) == ESTADO["dlq"]["subject"]["example"]


@pytest.mark.parametrize("version", [1, 9007199254740991])
def test_versiones_validas(version):
    assert aggregate_version_of({"aggregateVersion": version}) == version


@pytest.mark.parametrize("version", [0, -1, 7.5, 7.0, "7", None, True, 9007199254740992])
def test_versiones_invalidas(version):
    with pytest.raises(MissingAggregateVersionError) as e:
        aggregate_version_of({"aggregateVersion": version})
    assert (e.value.code, e.value.flux_class) == ("MISSING_AGGREGATE_VERSION", ErrorClass.PERMANENT)


@pytest.mark.parametrize("data", [{}, None, [], "x"])
def test_sin_version(data):
    with pytest.raises(MissingAggregateVersionError):
        aggregate_version_of(data)


# ─── Los vectores, por el arnés ──────────────────────────────────────────────


def _vectores():
    todos = [*VECTORES["stateVectors"], *VECTORES["ajustesVectors"]]
    return [pytest.param(v, id=v["id"]) for v in todos if v["op"].startswith("state-")]


@pytest.mark.parametrize("vector", _vectores())
def test_vector(vector):
    entrada = {"op": vector["op"], **vector["input"]}
    if "dataTexto" in vector:
        entrada["data"] = json.loads(vector["dataTexto"])
    try:
        salida = conformance_harness._ejecutar(entrada)
    except Exception as e:
        salida = {"ok": False, "code": getattr(e, "code", None) or type(e).__name__}
    if "expect" in vector:
        assert salida.get("code") == vector["expect"], salida
    elif "expectSubject" in vector:
        assert salida.get("subject") == vector["expectSubject"], salida
    else:
        assert salida["ok"], salida
        if "sha256" in vector:
            assert hashlib.sha256(base64.b64decode(salida["bytes"])).hexdigest() == vector["sha256"]


# ─── Al consumir: identidad y clasificación ──────────────────────────────────


def _entrada(**cambios):
    base = dict(
        contract=C, tenant_id="acme", key="cli-1", data=DATOS, id="i", source="/t/s",
        time="2026-08-20T10:25:39.412Z", correlationid="i", producerversion="1.0.0",
    )  # fmt: skip
    return build_state_event(**{**base, **cambios})


def test_identidad():
    assert assert_identity(_entrada(), C, "acme", "cli-1") is False
    lapida = build_state_tombstone(
        contract=C, tenant_id="acme", key="cli-1", aggregate_version=4, id="i", source="/t/s",
        time="2026-08-20T10:25:39.412Z", correlationid="i", producerversion="1.0.0",
    )  # fmt: skip
    assert assert_identity(lapida, C, "acme", "cli-1") is True
    for argumentos, atributo in (
        ((C, "globex", "cli-1"), "tenantid"),
        ((C, "acme", "cli-2"), "subject"),
        (("clientes.cliente.v2", "acme", "cli-1"), "type"),
    ):
        with pytest.raises(StateSubjectMismatchError) as e:
            assert_identity(_entrada(), *argumentos)
        assert (e.value.code, e.value.flux_class) == ("STATE_SUBJECT_MISMATCH", ErrorClass.POISON)
        assert e.value.attribute == atributo


def test_restricted_es_permanent_al_escribir_y_poison_al_leer():
    with pytest.raises(InvalidDataClassificationError) as e:
        _entrada(classification="restricted")
    assert e.value.code == "INVALID_DATACLASSIFICATION"
    assert e.value.flux_class is ErrorClass.PERMANENT
    assert _entrada().dataclassification == "confidential"
    assert _entrada(classification="public").dataclassification == "public"
    llegado = parse_event(
        serialize(_entrada()).replace(b'"confidential"', b'"restricted"')
    )
    with pytest.raises(RestrictedStateEntryError) as p:
        assert_identity(llegado, C, "acme", "cli-1")
    assert (p.value.code, p.value.flux_class) == ("INVALID_DATACLASSIFICATION", ErrorClass.POISON)


# ─── El cliente, con un broker falso ─────────────────────────────────────────


def _conflicto(err_code: int) -> APIError:
    return BadRequestError(code=400, err_code=err_code, description="wrong last sequence")


class _Broker:
    """La clave en memoria; `publish` sigue un guion y por defecto comprueba la secuencia."""

    def __init__(self, guion=()) -> None:
        self.guion = list(guion)
        self.mensajes: dict[str, tuple[int, bytes, dict]] = {}
        self.seq = 0
        self.lecturas = 0
        self.publicados: list[tuple[str, bytes, dict]] = []

    async def request(self, api, payload, timeout=None):
        self.lecturas += 1
        subject = api.split(".", 5)[5]
        if subject not in self.mensajes:
            return SimpleNamespace(headers={"Status": "404"}, data=b"")
        seq, data, headers = self.mensajes[subject]
        return SimpleNamespace(headers={**headers, "Nats-Sequence": str(seq)}, data=data)

    def guardar(self, subject, data, headers=None) -> int:
        self.seq += 1
        self.mensajes[subject] = (self.seq, data, dict(headers or {}))
        return self.seq

    async def publish(self, subject, payload, timeout=None, headers=None):
        self.publicados.append((subject, payload, headers))
        paso = self.guion.pop(0) if self.guion else "ok"
        if isinstance(paso, BaseException):
            raise paso
        if paso == "aplicado-sin-acuse":
            self.guardar(subject, payload, headers)
            raise nats.errors.TimeoutError
        esperado = int(headers["Nats-Expected-Last-Subject-Sequence"])
        if esperado != self.mensajes.get(subject, (0,))[0]:
            raise _conflicto(10071)
        return SimpleNamespace(seq=self.guardar(subject, payload, headers))


def _bus(broker: _Broker | None = None, **opciones) -> FluxBus:
    base = dict(
        servers="nats://localhost:4222", service="crm-api", environment="test", version="1.0.0",
        schema_base_url="https://schemas.internal", metrics=InMemoryMetrics(),
    )  # fmt: skip
    broker = broker or _Broker()
    nc = SimpleNamespace(is_closed=False, is_connected=True, request=broker.request)
    return FluxBus(nc, broker, ConnectOptions(**{**base, **opciones}))  # type: ignore[arg-type]


def _escrituras(bus: FluxBus, outcome: str) -> float:
    clave = f'flux_state_writes_total{{contract="{C}",outcome="{outcome}"}}'
    return bus._metrics._sink.snapshot()["counters"].get(clave, 0)


class TestAntesDeLaRed:
    """Cada comprobación, en el orden de §3.6, sin tocar el broker."""

    @pytest.mark.parametrize(
        ("args", "kwargs", "error"),
        [
            (("state.x.v1", "a.b", {}), {}, ReservedDomainError),
            (("clientes.cliente", "a.b", {}), {}, InvalidStateContractError),
            ((C, "a.b", {}), {}, InvalidStateKeyError),
            ((C, "a", {}), {}, InvalidTenantForStateError),
            ((C, "a", {}), {"tenant_id": "Acme"}, InvalidTenantForStateError),
            ((C, "a", {}), {"tenant_id": ""}, InvalidTenantForStateError),
            ((C, "a", {}), {"tenant_id": "acme"}, MissingAggregateVersionError),
            (
                (C, "a", DATOS),
                {"tenant_id": "acme", "classification": "restricted"},
                InvalidDataClassificationError,
            ),
        ],
    )
    def test_put(self, args, kwargs, error):
        broker = _Broker()
        with pytest.raises(error):
            asyncio.run(_bus(broker).state.put(*args, **kwargs))
        assert broker.lecturas == 0 and not broker.publicados

    def test_delete_y_get(self):
        broker = _Broker()
        estado = _bus(broker).state
        with pytest.raises(MissingAggregateVersionError):
            asyncio.run(estado.delete(C, "a", aggregate_version=0, tenant_id="acme"))
        with pytest.raises(InvalidStateKeyError):
            asyncio.run(estado.get(C, "_a", tenant_id="acme"))
        with pytest.raises(InvalidTenantForStateError):
            asyncio.run(estado.get(C, "a"))
        assert broker.lecturas == 0

    def test_watch_exige_una_funcion(self):
        with pytest.raises(TypeError):
            asyncio.run(_bus().state.watch(C, "no soy una función"))  # type: ignore[arg-type]

    def test_publish_no_escribe_en_los_espacios_del_protocolo(self):
        with pytest.raises(ReservedDomainError):
            asyncio.run(_bus().publish(f"state.{C}.creado", {}))


class TestTenant:
    def test_opcion_evento_en_curso_y_conexion(self):
        broker = _Broker()

        async def caso():
            bus = _bus(broker, tenant_id="conexion")
            await bus.state.put(C, "a", DATOS)
            with use_context(EventContext("corr", "causa", "evento")):
                await bus.state.put(C, "a", DATOS)
                await bus.state.put(C, "a", DATOS, tenant_id="opcion")

        asyncio.run(caso())
        tenants = [s.split(".")[4] for s, _, _ in broker.publicados]
        assert tenants == ["conexion", "evento", "opcion"]
        derivado = parse_event(broker.publicados[1][1])
        assert (derivado.correlationid, derivado.causationid) == ("corr", "causa")
        raiz = parse_event(broker.publicados[0][1])
        assert (raiz.correlationid, raiz.causationid) == (raiz.id, None)


class TestEscritura:
    def put(self, broker: _Broker, version: int = 3, bus: FluxBus | None = None):
        bus = bus or _bus(broker)
        datos = {**DATOS, "aggregateVersion": version}
        return asyncio.run(bus.state.put(C, "cli-1", datos, tenant_id="acme")), bus

    def test_ok_y_stale(self):
        broker = _Broker()
        r, bus = self.put(broker)
        assert (r.applied, r.outcome, r.revision) == (True, "ok", 1)
        for version in (3, 2):
            r, _ = self.put(broker, version, bus)
            assert (r.applied, r.outcome, r.revision) == (False, "stale", 1)
        assert (_escrituras(bus, "ok"), _escrituras(bus, "stale")) == (1, 2)
        assert broker.publicados[0][2]["Nats-Msg-Id"] == parse_event(broker.publicados[0][1]).id

    @pytest.mark.parametrize("codigo", [10071, 10164])
    def test_dos_conflictos_se_reintentan_con_los_mismos_bytes(self, codigo):
        broker = _Broker([_conflicto(codigo), _conflicto(codigo)])
        r, bus = self.put(broker)
        assert r.outcome == "ok" and broker.lecturas == 3
        assert len({p for _, p, _ in broker.publicados}) == 1
        assert _escrituras(bus, "conflict") == 0

    @pytest.mark.parametrize("codigo", [10071, 10164])
    def test_tres_conflictos_son_state_conflict(self, codigo):
        broker = _Broker([_conflicto(codigo)] * 3)
        bus = _bus(broker)
        with pytest.raises(StateConflictError) as e:
            self.put(broker, bus=bus)
        assert (e.value.code, e.value.flux_class) == ("STATE_CONFLICT", ErrorClass.RETRYABLE)
        assert (broker.lecturas, len(broker.publicados)) == (3, 3)
        assert _escrituras(bus, "conflict") == 1

    def test_otro_error_del_broker_no_es_un_conflicto(self):
        broker = _Broker([BadRequestError(code=400, err_code=10054, description="too big")])
        with pytest.raises(APIError):
            self.put(broker)
        assert len(broker.publicados) == 1

    def test_acuse_perdido_de_lo_aplicado(self):
        broker = _Broker(["aplicado-sin-acuse"])
        r, _ = self.put(broker)
        assert (r.outcome, r.revision, len(broker.publicados)) == ("ok", 1, 1)

    def test_acuse_perdido_de_lo_no_aplicado_se_repite_con_el_mismo_id(self):
        broker = _Broker([nats.errors.TimeoutError()])
        r, _ = self.put(broker)
        assert r.outcome == "ok" and len(broker.publicados) == 2
        assert broker.publicados[0][1:] == broker.publicados[1][1:]

    def test_sin_acuse_hasta_el_limite(self, monkeypatch):
        monkeypatch.setattr(flux.publish, "REPEAT_MAX_S", 0.2)
        broker = _Broker([nats.errors.TimeoutError()] * 50)
        with pytest.raises(RetryableError) as e:
            self.put(broker)
        assert e.value.code == "PUBLISH_UNKNOWN"

    def test_un_valor_ilegible_no_bloquea_la_clave(self):
        for basura in (b"no es json", b"[1]", b'{"data":{"aggregateVersion":"9"}}', b"\xff"):
            broker = _Broker()
            broker.guardar(f"state.{C}.acme.cli-1", basura)
            r, _ = self.put(broker)
            assert (r.outcome, r.revision) == ("ok", 2), basura

    def test_get_comprueba_la_identidad(self):
        broker = _Broker()
        self.put(broker)
        estado = _bus(broker).state
        entrada = asyncio.run(estado.get(C, "cli-1", tenant_id="acme"))
        assert (entrada.key, entrada.tenant_id, entrada.aggregate_version) == ("cli-1", "acme", 3)
        assert asyncio.run(estado.get(C, "otra", tenant_id="acme")) is None
        _, datos, _ = broker.mensajes[f"state.{C}.acme.cli-1"]
        broker.guardar(f"state.{C}.globex.cli-1", datos)
        with pytest.raises(StateSubjectMismatchError):
            asyncio.run(estado.get(C, "cli-1", tenant_id="globex"))
        broker.guardar(f"state.{C}.acme.rota", b"{")
        with pytest.raises(PoisonError):
            asyncio.run(estado.get(C, "rota", tenant_id="acme"))


class TestL3:
    def _bus(self, broker: _Broker) -> FluxBus:
        return _bus(broker, validation=ValidationOptions(mode="strict", bundle=BUNDLE))

    def test_un_data_invalido_no_llega_al_broker_ni_copia_valores(self):
        pytest.importorskip("jsonschema")
        broker = _Broker()
        bus = self._bus(broker)
        malo = {
            "clienteId": "cli-1", "nombre": "", "email": "secreto-sin-arroba",
            "aggregateVersion": 1, "dni-12345678Z": "x",
        }  # fmt: skip
        with pytest.raises(SchemaValidationError) as e:
            asyncio.run(bus.state.put(C, "cli-1", malo, tenant_id="acme"))
        assert e.value.code == "INVALID_SCHEMA" and not broker.publicados and not broker.lecturas
        for valor in ("secreto", "12345678Z"):
            assert valor not in str(e.value)
        assert "/email" in str(e.value) and "/nombre" in str(e.value)
        assert _escrituras(bus, "invalid_schema") == 1

    def test_lo_que_cumple_usa_el_dataschema_del_bundle(self):
        pytest.importorskip("jsonschema")
        broker = _Broker()
        bus = self._bus(broker)
        asyncio.run(bus.state.put(C, "cli-1", DATOS, tenant_id="acme"))
        asyncio.run(bus.state.delete(C, "cli-1", aggregate_version=4, tenant_id="acme"))
        valor, lapida = (parse_event(p) for _, p, _ in broker.publicados)
        assert valor.dataschema == BUNDLE.state[C]
        assert lapida.dataschema == ESTADO["tombstone"]["dataschema"]
