"""
Aislamiento entre tenants — specification/09-multitenancy.md §3.

La regla que se prueba aquí es la única que, al fallar, no produce ningún error: un
consumidor sin filtro ve los eventos de todos los tenants y todo parece funcionar. Por
eso `resolve_tenant_filter` vive en un módulo sin dependencias y se prueba sin broker.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from flux import (
    TenantIsolationError,
    build_event,
    resolve_tenant_filter,
)
from flux.protocol import durable_name

REPO_ROOT = Path(__file__).resolve().parents[2]
PROTOCOL = json.loads((REPO_ROOT / "protocol.json").read_text(encoding="utf-8"))

SUBJECT = "pedidos.pedido.v1.creado"

BASE = dict(
    subject=SUBJECT,
    id="01924f8e-7c3a-7b2d-9e14-3f8a1c9d0e55",
    source="/produccion/pedidos-api",
    producerversion="3.4.1",
    dataclassification="internal",
    dataschema="https://schemas.internal/pedidos/pedido/creado/1.0.0.json",
    correlationid="01924f8e-7c3a-7b2d-9e14-3f8a1c9d0e55",
)


class TestPropagacionDeTenant:
    def test_un_evento_lleva_el_tenant_que_se_le_da(self):
        assert build_event(**BASE, tenantid="acme", data={}).tenantid == "acme"

    def test_system_es_legitimo_para_eventos_de_plataforma(self):
        # Pero NO es un comodín ni un default cuando el tenant real se desconoce: si no
        # se sabe de quién es un evento, el bug está aguas arriba — §5.
        assert build_event(**BASE, tenantid="system", data={}).tenantid == "system"

    def test_el_tenant_es_obligatorio_en_la_construccion(self):
        # Sin default silencioso: `build_event` lo exige como keyword.
        with pytest.raises(TypeError):
            build_event(**BASE, data={})  # type: ignore[call-arg]


class TestFiltroDeTenant:
    def test_el_de_la_suscripcion_gana_sobre_el_de_la_conexion(self):
        # Un servicio multi-tenant abre una conexión y una suscripción por tenant.
        assert resolve_tenant_filter(SUBJECT, "acme", "globex", "off") == "globex"

    def test_sin_filtro_en_la_suscripcion_manda_el_de_la_conexion(self):
        assert resolve_tenant_filter(SUBJECT, "acme", None, "off") == "acme"

    def test_sin_tenant_en_ningun_sitio_no_hay_filtro_en_modo_off(self):
        assert resolve_tenant_filter(SUBJECT, None, None, "off") is None

    @pytest.mark.parametrize("conexion", ["system", None, ""])
    def test_system_no_cuenta_como_filtro(self, conexion):
        # "system" es la AUSENCIA de tenant, no un tenant. Aceptarlo como filtro dejaría
        # fuera todos los eventos de negocio y —peor— daría por satisfecho el modo
        # estricto sin filtrar nada — §5.
        assert resolve_tenant_filter(SUBJECT, conexion, None, "off") is None

    def test_system_en_la_suscripcion_cae_al_de_la_conexion(self):
        assert resolve_tenant_filter(SUBJECT, "acme", "system", "off") == "acme"


class TestModoEstricto:
    def test_suscribirse_sin_tenant_es_un_error(self):
        # Un filtro que hay que acordarse de poner es un filtro que alguien olvidará, y
        # el fallo no produce ningún error: produce un incidente de privacidad que se
        # descubre semanas después — §3.
        with pytest.raises(TenantIsolationError) as exc:
            resolve_tenant_filter(SUBJECT, None, None, "strict")
        assert SUBJECT in str(exc.value)
        assert "TODOS los tenants" in str(exc.value)

    def test_el_tenant_system_no_satisface_el_modo_estricto(self):
        with pytest.raises(TenantIsolationError):
            resolve_tenant_filter(SUBJECT, "system", None, "strict")

    def test_con_tenant_configurado_el_modo_estricto_no_estorba(self):
        assert resolve_tenant_filter(SUBJECT, "acme", None, "strict") == "acme"
        assert resolve_tenant_filter(SUBJECT, None, "globex", "strict") == "globex"

    def test_el_error_es_de_configuracion_no_de_evento(self):
        # No es POISON ni PERMANENT: no hay ningún evento involucrado todavía. Rompe el
        # arranque, que es donde debe romper.
        with pytest.raises(RuntimeError):
            resolve_tenant_filter(SUBJECT, None, None, "strict")


class TestContrato:
    def test_el_sdk_cumple_los_cuatro_requisitos_de_protocol_json(self):
        # 1. tenantId a nivel de conexión → ConnectOptions.tenant_id.
        # 2. filtrar ANTES del handler → FluxBus._dispatch ackea y descarta antes de
        #    invocarlo; el evento de otro tenant no es un fallo, no es para nosotros.
        # 3. modo strict → el resto de esta clase.
        # 4. con filtro, el durable lleva el tenant → TestDurablePorTenant.
        assert len(PROTOCOL["multitenancy"]["sdkRequirements"]) == 4

        # `client` es el único módulo que necesita `nats-py`. Sin él, el resto del
        # aislamiento sigue probándose: por eso la regla vive en `flux.tenant`.
        pytest.importorskip("nats", reason="ConnectOptions vive en client.py")
        from flux.client import ConnectOptions

        campos = ConnectOptions.__dataclass_fields__
        assert "tenant_id" in campos
        assert campos["tenant_isolation"].default == "off"

    def test_el_default_es_el_modelo_a(self):
        # Filtrado en consumidor: sin cambios de topología, y los eventos de plataforma
        # fluyen sin fontanería extra. El aislamiento duro es el Modelo B — §2.
        assert PROTOCOL["multitenancy"]["defaultModel"] == "A"


class TestDurablePorTenant:
    """Un durable compartido reparte: cada copia perdía los eventos de la otra (A-261)."""

    def test_el_nombre_es_el_que_dice_protocol_json(self):
        sufijo = PROTOCOL["naming"]["durableConsumer"]["tenantSuffix"]
        assert durable_name("facturacion-api", SUBJECT, "acme") == sufijo["example"]
        assert durable_name("facturacion-api", SUBJECT) + "__acme" == sufijo["example"]
        assert durable_name("a", SUBJECT, "acme-norte").endswith("__acme_norte")

    @pytest.mark.parametrize("malo", ["Acme", "a.b", "*", ">", "", "a b", "acme\n", "x" * 65])
    def test_un_tenant_que_no_puede_ir_en_un_nombre_se_rechaza(self, malo):
        with pytest.raises(ValueError, match="durable"):
            durable_name("facturacion-api", SUBJECT, malo)

    def test_subscribe_usa_un_durable_por_tenant_y_la_metrica_no_lo_lleva(self):
        bus, js, metricas = _bus_falso()

        async def prueba():
            subs = [await bus.subscribe(SUBJECT, print, tenant_id=t) for t in ("acme", "globex")]
            base = "facturacion-api__pedidos_pedido_v1_creado"
            assert [s.durable for s in subs] == [f"{base}__acme", f"{base}__globex"]
            assert sorted(js.durables) == [f"{base}__acme", f"{base}__globex"]
            # El `pending` de los dos se suma en una sola serie.
            bus._report_pending(SUBJECT, f"{base}__acme", 3)
            bus._report_pending(SUBJECT, f"{base}__globex", 4)
            assert metricas == [(SUBJECT, base, 3), (SUBJECT, base, 7)]
            for s in subs:
                await s.unsubscribe()

        asyncio.run(prueba())

    def test_un_durable_de_otro_subject_se_rechaza_sin_tocarlo(self):
        client = pytest.importorskip("flux.client")
        bus, js, _ = _bus_falso()
        js.filtro = "pedidos.pedido.v1.cancelado"

        async def prueba():
            with pytest.raises(client.ConsumerConfigMismatchError, match="filter_subject"):
                await bus.subscribe(SUBJECT, print, durable="mio")
            # `add_consumer` le cambiaría el filtro al que ya existe, y su dueño dejaría de recibir.
            assert js.durables == []

        asyncio.run(prueba())


def _bus_falso():
    pytest.importorskip("nats", reason="FluxBus vive en client.py")
    from nats.js.errors import NotFoundError

    from flux.client import ConnectOptions, FluxBus
    from flux.metrics import InMemoryMetrics

    class _Pull:
        async def fetch(self, *_, **__):
            await asyncio.sleep(3600)

        async def unsubscribe(self):
            pass

    class _Js:
        def __init__(self):
            self.durables = []
            self.filtro = None

        async def stream_info(self, name):
            return SimpleNamespace(config=SimpleNamespace(name=name))

        async def add_consumer(self, _stream, config):
            self.durables.append(config.durable_name)
            return SimpleNamespace(config=config)

        async def consumer_info(self, _stream, _durable):
            if self.filtro is None:
                raise NotFoundError
            return SimpleNamespace(config=SimpleNamespace(filter_subject=self.filtro))

        async def pull_subscribe_bind(self, **_):
            return _Pull()

    metricas = []
    sumidero = InMemoryMetrics()
    sumidero.consumer_pending = lambda *a: metricas.append(a)  # type: ignore[method-assign]
    js = _Js()
    opciones = ConnectOptions(
        servers="nats://localhost:4222",
        service="facturacion-api",
        environment="test",
        version="1.0.0",
        metrics=sumidero,
    )
    return FluxBus(SimpleNamespace(is_closed=False), js, opciones), js, metricas
