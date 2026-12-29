"""Petición/respuesta contra un broker real (11-request-reply.md)."""

from __future__ import annotations

import asyncio
import errno
import json
import time
from dataclasses import replace

import pytest

pytest.importorskip("nats", reason="necesita nats-py")

from nats.js.api import StreamConfig  # noqa: E402

from broker import until  # noqa: E402
from flux.context import context_from_event, current_context, use_context  # noqa: E402
from flux.envelope import parse_event  # noqa: E402
from flux.errors import (  # noqa: E402
    PermanentError,
    PermissionDeniedError,
    ReservedDomainError,
    RetryableError,
)
from flux.metrics import InMemoryMetrics  # noqa: E402
from flux.rpc import RpcSchemaError  # noqa: E402
from flux.rpc_errors import (  # noqa: E402
    InvalidRpcCallError,
    RpcInvalidReplyError,
    RpcMessageTooLargeError,
    RpcPermanentError,
    RpcRetryableError,
    RpcTimeoutError,
    RpcUnavailableError,
)
from flux.rpc_protocol import build_rpc_request, encode_rpc_message  # noqa: E402
from flux.signing import SigningOptions, generate_key_pair  # noqa: E402
from flux.validation import SchemaBundle, SchemaNotFoundError, ValidationOptions  # noqa: E402
from helpers import Registro, bus, crudo, servidor  # noqa: E402

OP = "clientes.cliente.v1.calcular-descuento"
SUBJECT = f"rpc.{OP}"
DATOS = {"clienteId": "cli-1"}


async def _eco(data, ctx):
    return {"eco": data}


async def _falla(coro, clase, codigo: str):
    with pytest.raises(clase) as e:
        await coro
    assert e.value.code == codigo, e.value
    return e.value


def correr(caso):
    asyncio.run(asyncio.wait_for(caso(), 60))


# ─── ida y vuelta y contexto ─────────────────────────────────────────────────


def test_ida_y_vuelta_con_el_contexto_heredado_en_los_dos_lados():
    async def caso():
        visto = {}

        def handler(data, ctx):  # síncrono
            visto.update(ctx=ctx, data=data)
            return {"eco": data, "moneda": "€ café"}

        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv) as a:
            await b.respond(OP, handler)
            r = await a.request(OP, DATOS, tenant_id="globex", aggregate_id="cli-1")
            assert r == {"eco": DATOS, "moneda": "€ café"}
            ctx = visto["ctx"]
            assert ctx.tenant_id == "globex" and ctx.aggregate_id == "cli-1"
            assert ctx.correlation_id == ctx.id and ctx.operation == OP
            assert ctx.event.source == "/test/facturacion-api"

    correr(caso)


def test_una_llamada_desde_un_handler_continua_la_cadena():
    async def caso():
        vistos = []

        async def interior(data, ctx):
            vistos.append(ctx.event)
            return {}

        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv) as a:

            async def exterior(data, ctx):
                vistos.append(ctx.event)
                return await b.request("clientes.cliente.v1.interior", {})

            await b.respond(OP, exterior)
            await b.respond("clientes.cliente.v1.interior", interior)
            await a.request(OP, {}, tenant_id="acme")
            fuera, dentro = vistos
            assert dentro.correlationid == fuera.correlationid
            assert dentro.tenantid == "acme"
            assert dentro.causationid == fuera.id

    correr(caso)


def test_un_handler_que_no_es_una_funcion_se_rechaza_al_registrar():
    async def caso():
        async with servidor() as srv, bus(srv) as a:
            for malo in (None, {"eco": 1}, "handler"):
                with pytest.raises(TypeError):
                    await a.respond(OP, malo)
            await a.respond(OP, _eco)  # el rechazo no dejó la operación reservada

    correr(caso)


def test_llamadas_mal_formadas_en_los_dos_lados():
    async def caso():
        async with servidor() as srv, bus(srv) as a:
            for op in ("clientes.cliente.v1.Mal", "Clientes.cliente.v1.x", "clientes.cliente.v1"):
                await _falla(a.request(op, {}), InvalidRpcCallError, "INVALID_RPC_CALL")
                await _falla(a.respond(op, _eco), InvalidRpcCallError, "INVALID_RPC_CALL")
            await _falla(a.request("rpc." + OP, {}), ReservedDomainError, "RESERVED_DOMAIN")
            await _falla(a.request("state.a.v1.b", {}), ReservedDomainError, "RESERVED_DOMAIN")
            await _falla(a.respond("dlq.a.v1.b", _eco), ReservedDomainError, "RESERVED_DOMAIN")
            for kwargs in (
                {"timeout_ms": 0},
                {"timeout_ms": 25001},
                {"retries": -1},
                {"tenant_id": ""},
                {"aggregate_id": 7},
            ):
                await _falla(a.request(OP, {}, **kwargs), InvalidRpcCallError, "INVALID_RPC_CALL")
            for data in ([], 3, None, {"x": object()}, {"x": float("nan")}):
                await _falla(a.request(OP, data), InvalidRpcCallError, "INVALID_RPC_CALL")
            await a.respond(OP, _eco)
            await _falla(a.respond(OP, _eco), InvalidRpcCallError, "INVALID_RPC_CALL")

    correr(caso)


# ─── sin nadie, plazo, reparto, reintentos ───────────────────────────────────


def test_sin_nadie_es_inmediato_y_con_alguien_no():
    async def caso():
        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv) as a:
            inicio = time.monotonic()
            e = await _falla(a.request(OP, DATOS), RpcUnavailableError, "RPC_UNAVAILABLE")
            assert time.monotonic() - inicio < 1 and isinstance(e, RetryableError)
            r = await b.respond(OP, _eco)
            assert await a.request(OP, DATOS) == {"eco": DATOS}
            # La suscripción es exacta: otra operación del mismo agregado no tiene a nadie (A-64).
            await _falla(
                a.request("clientes.cliente.v1.otra", {}), RpcUnavailableError, "RPC_UNAVAILABLE"
            )
            await r.stop()
            await _falla(a.request(OP, DATOS), RpcUnavailableError, "RPC_UNAVAILABLE")

    correr(caso)


def test_sin_conexion_falla_al_momento():
    async def caso():
        async with servidor() as srv, bus(srv) as a:
            srv.stop()
            await until(lambda: not a.connected)
            inicio = time.monotonic()
            await _falla(a.request(OP, DATOS), RpcUnavailableError, "RPC_UNAVAILABLE")
            assert time.monotonic() - inicio < 1

    correr(caso)


def test_el_plazo_vence_pero_la_operacion_se_ejecuta_y_la_respuesta_tardia_no_estorba():
    async def caso():
        hechas = []

        async def lento(data, ctx):
            await asyncio.sleep(0.3)
            hechas.append(data["n"])
            return {"n": data["n"]}

        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv) as a:
            await b.respond(OP, lento)
            e = await _falla(
                a.request(OP, {"n": 1}, timeout_ms=100), RpcTimeoutError, "RPC_TIMEOUT"
            )
            assert isinstance(e, RetryableError)
            assert await a.request(OP, {"n": 2}, timeout_ms=2000) == {"n": 2}
            assert hechas == [1, 2]

    correr(caso)


def test_las_instancias_se_reparten_y_dos_servicios_ejecutan_los_dos():
    async def caso():
        cuenta: dict[str, int] = {}

        def quien(nombre):
            def handler(data, ctx):
                cuenta[nombre] = cuenta.get(nombre, 0) + 1
                return {"yo": nombre}

            return handler

        async with (
            servidor() as srv,
            bus(srv, "crm-api") as b1,
            bus(srv, "crm-api") as b2,
            bus(srv) as a,
        ):
            r1 = await b1.respond(OP, quien("uno"))
            await b2.respond(OP, quien("dos"))
            for _ in range(40):
                await a.request(OP, {})
            assert sum(cuenta.values()) == 40 and min(cuenta.values()) > 0
            await r1.stop()
            antes = cuenta["uno"]
            for _ in range(10):
                await a.request(OP, {})
            assert cuenta["uno"] == antes
            async with bus(srv, "otro-api") as c:
                await c.respond(OP, quien("tres"))
                await a.request(OP, {})
                await until(lambda: cuenta.get("tres") == 1)
                assert sum(cuenta.values()) == 52

    correr(caso)


def test_retries_repite_con_el_mismo_id_solo_ante_timeout_y_sin_nadie():
    async def caso():
        ids = []

        async def una_de_dos(data, ctx):
            ids.append(ctx.id)
            if len(ids) == 1:
                await asyncio.sleep(0.4)
            elif data.get("falla"):
                raise RetryableError("no", code="X_Y")
            return {}

        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv) as a:
            inicio = time.monotonic()
            await _falla(a.request(OP, {}, retries=2), RpcUnavailableError, "RPC_UNAVAILABLE")
            assert time.monotonic() - inicio >= 0.14  # 50 ms + 100 ms entre intentos
            await b.respond(OP, una_de_dos)
            assert await a.request(OP, {}, timeout_ms=150, retries=2) == {}
            assert len(ids) == 2 and ids[0] == ids[1]
            # Un error que contesta el que responde no se repite.
            await _falla(a.request(OP, {"falla": 1}, retries=3), RpcRetryableError, "X_Y")
            assert len(ids) == 3

    correr(caso)


# ─── los errores de quien responde ───────────────────────────────────────────


class Dependencia(Exception):
    status = 503


def test_los_errores_viajan_sin_filtrar_detalles_internos():
    async def caso():
        registro = Registro()
        errores = {
            "retry": RetryableError("vuelve luego", code="CRM_OCUPADO", retry_after_ms=1500),
            "permanente": PermanentError("no existe", code="CLIENTE_NO_EXISTE"),
            "codigo-malo": PermanentError("m", code="minusculas"),
            "largo": PermanentError("x" * 1500, code="LARGO"),
            "vacio": PermanentError("  \u00a0 ", code="VACIO"),
            "desconocido": KeyError("/srv/secreto.pem iban ES12"),
            "conexion": ConnectionRefusedError(errno.ECONNREFUSED, "10.0.0.3:5432 usuario=admin"),
            "http": Dependencia("token abc"),
        }

        def handler(data, ctx):
            raise errores[data["caso"]]

        async with (
            servidor() as srv,
            bus(srv, "crm-api", logger=registro.logger) as b,
            bus(srv) as a,
        ):
            await b.respond(OP, handler)

            async def pedir(cual, clase):
                with pytest.raises(clase) as e:
                    await a.request(OP, {"caso": cual})
                return e.value

            e = await pedir("retry", RpcRetryableError)
            assert (e.code, str(e), e.retry_after_ms) == ("CRM_OCUPADO", "vuelve luego", 1500)
            e = await pedir("permanente", RpcPermanentError)
            assert (e.code, str(e)) == ("CLIENTE_NO_EXISTE", "no existe")
            assert (await pedir("codigo-malo", RpcPermanentError)).code == "PERMANENT"
            assert str(await pedir("largo", RpcPermanentError)) == "x" * 999 + "…"
            assert str(await pedir("vacio", RpcPermanentError)) == "el servicio rechazó la petición"
            e = await pedir("desconocido", RpcPermanentError)
            assert (e.code, str(e)) == ("UNKNOWN", "error interno del servicio")
            e = await pedir("conexion", RpcRetryableError)
            assert str(e) == "dependencia no disponible"
            e = await pedir("http", RpcRetryableError)
            assert str(e) == "dependencia no disponible" and "abc" not in str(e)
            assert registro.dice("secreto.pem")  # el detalle queda en los logs de quien responde

    correr(caso)


def test_con_datos_confidenciales_el_log_no_lleva_el_texto_del_error():
    async def caso():
        registro = Registro()

        def handler(data, ctx):
            raise KeyError("ES12-IBAN")

        async with (
            servidor() as srv,
            bus(srv, "crm-api", logger=registro.logger) as b,
            bus(srv) as a,
        ):
            await b.respond(OP, handler)
            await _falla(
                a.request(OP, {}, classification="confidential"), RpcPermanentError, "UNKNOWN"
            )
            assert registro.dice("KeyError") and not registro.dice("ES12-IBAN")

    correr(caso)


def test_una_subtarea_cancelada_del_handler_se_contesta():
    async def caso():
        async def handler(data, ctx):
            tarea = asyncio.create_task(asyncio.sleep(5))
            tarea.cancel()
            await tarea
            return {}

        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv) as a:
            await b.respond(OP, handler)
            await _falla(a.request(OP, {}), RpcPermanentError, "UNKNOWN")

    correr(caso)


def test_cancelar_a_quien_llama_es_una_cancelacion():
    async def caso():
        async def lento(data, ctx):
            await asyncio.sleep(1)
            return {}

        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv) as a:
            await b.respond(OP, lento)
            tarea = asyncio.create_task(a.request(OP, {}))
            await asyncio.sleep(0.1)
            tarea.cancel()
            with pytest.raises(asyncio.CancelledError):
                await tarea

    correr(caso)


def test_lo_que_el_handler_devuelve_mal_es_invalid_schema():
    async def caso():
        async def handler(data, ctx):
            return {
                "lista": [1],
                "nada": None,
                "raro": {"x": object()},
                "nan": {"x": float("nan")},
            }[data["caso"]]

        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv) as a:
            await b.respond(OP, handler)
            for cual in ("lista", "nada", "raro", "nan"):
                await _falla(a.request(OP, {"caso": cual}), RpcPermanentError, "INVALID_SCHEMA")

    correr(caso)


def test_el_tamano_en_la_peticion_y_en_la_respuesta():
    async def caso():
        ejecutadas = []

        async def handler(data, ctx):
            ejecutadas.append(1)
            return {"x": "a" * data.get("pide", 0)}

        async with servidor(max_payload=4096) as srv, bus(srv, "crm-api") as b, bus(srv) as a:
            await b.respond(OP, handler)
            inicio = time.monotonic()
            e = await _falla(
                a.request(OP, {"x": "a" * 5000}),
                RpcMessageTooLargeError,
                "RPC_MESSAGE_TOO_LARGE",
            )
            assert "4096" in str(e) and not ejecutadas
            await _falla(a.request(OP, {"pide": 5000}), RpcPermanentError, "RPC_MESSAGE_TOO_LARGE")
            assert ejecutadas and time.monotonic() - inicio < 2
            assert len((await a.request(OP, {"pide": 3000}))["x"]) == 3000

    correr(caso)


# ─── respuestas y peticiones que no son de flux ──────────────────────────────


def test_una_respuesta_que_no_es_de_esta_peticion():
    async def caso():
        async with servidor() as srv, bus(srv) as a, crudo(srv) as nc:

            async def cualquiera(msg):
                await msg.respond(b'{"ok":true}')

            await nc.subscribe(SUBJECT, cb=cualquiera)
            await nc.flush()
            await _falla(a.request(OP, {}), RpcInvalidReplyError, "RPC_INVALID_REPLY")

    correr(caso)


def test_un_stream_sobre_rpc_contesta_con_su_acuse_y_se_nombra():
    async def caso():
        async with servidor() as srv, bus(srv) as a, crudo(srv) as nc:
            await nc.jetstream().add_stream(StreamConfig(name="TODO", subjects=["rpc.>"]))
            e = await _falla(a.request(OP, {}), RpcInvalidReplyError, "RPC_INVALID_REPLY")
            assert "flux doctor" in str(e)

    correr(caso)


def _peticion_cruda(**otros) -> bytes:
    campos = dict(
        operation=OP,
        data={},
        tenantid="acme",
        id="id-crudo",
        source="/t/x",
        time="2026-08-20T10:41:07.318Z",
        correlationid="id-crudo",
        producerversion="1.0.0",
        classification="internal",
        dataschema="https://schemas.internal/clientes/calcular-descuento-request/1.0.0.json",
    )
    return encode_rpc_message(build_rpc_request(**{**campos, **otros}))


def test_lo_ilegible_se_contesta_con_su_codigo_y_sin_reply_no_se_ejecuta():
    async def caso():
        venenos, ejecutadas = [], []

        def handler(data, ctx):
            ejecutadas.append(1)
            return {}

        async with (
            servidor() as srv,
            bus(srv, "crm-api", on_poison=venenos.append) as b,
            crudo(srv) as nc,
        ):
            await b.respond(OP, handler)

            async def pedir(raw):
                return parse_event((await nc.request(SUBJECT, raw, timeout=2)).data)

            r = await pedir(b'{"id":"abc","password":"x"}')
            assert r.type == "com.flux.rpc.error.v1" and r.data["code"] != "UNKNOWN"
            assert (r.causationid, r.tenantid) == ("abc", "system")
            r = await pedir(b"no es json")
            assert r.data["code"] == "MALFORMED_JSON" and r.causationid is None
            r = await pedir(json.dumps({"id": "a\nb"}).encode())
            assert r.causationid is None
            otra = _peticion_cruda(operation="clientes.cliente.v1.otra")
            r = await pedir(otra)
            assert r.data["code"] == "INVALID_RPC_CALL" and r.causationid == "id-crudo"
            await nc.publish(SUBJECT, _peticion_cruda())  # sin `reply`
            await until(lambda: len(venenos) == 5)
            assert not ejecutadas and all(v.raw == b"" for v in venenos)

    correr(caso)


# ─── L3 ──────────────────────────────────────────────────────────────────────

_URI = "https://schemas.internal/clientes/calcular-descuento-{}/1.0.0.json"


def _bundle(con_respuesta=True) -> SchemaBundle:
    esquemas = {
        _URI.format("request"): {
            "type": "object",
            "required": ["clienteId"],
            "properties": {"clienteId": {"type": "string"}},
            "additionalProperties": False,
        },
        _URI.format("reply"): {
            "type": "object",
            "required": ["total"],
            "properties": {"total": {"type": "integer"}},
        },
    }
    if not con_respuesta:
        del esquemas[_URI.format("reply")]
    return SchemaBundle(
        schemas=esquemas,
        rpc={OP: {"request": _URI.format("request"), "reply": _URI.format("reply")}},
    )


def _l3(mode="strict", **kwargs):
    return ValidationOptions(mode=mode, bundle=_bundle(**kwargs))


def test_l3_en_quien_llama_en_quien_responde_y_en_la_respuesta():
    pytest.importorskip("jsonschema")

    async def caso():
        ejecutadas = []

        def handler(data, ctx):
            ejecutadas.append(1)
            return {"total": "secreto-ES12" if data["clienteId"] == "mala" else 3}

        async with (
            servidor() as srv,
            bus(srv, "crm-api", validation=_l3()) as b,
            bus(srv, validation=_l3()) as a,
            bus(srv, "sin-l3") as c,
        ):
            await b.respond(OP, handler)
            assert await a.request(OP, {"clienteId": "cli-1"}) == {"total": 3}
            e = await _falla(a.request(OP, {"clienteId": 999777}), RpcSchemaError, "INVALID_SCHEMA")
            assert "quien llama" in str(e) and "999777" not in str(e)
            e = await _falla(
                c.request(OP, {"clienteId": 999777}), RpcPermanentError, "INVALID_SCHEMA"
            )
            assert "999777" not in str(e) and len(ejecutadas) == 1
            e = await _falla(
                a.request(OP, {"clienteId": "mala"}), RpcPermanentError, "INVALID_SCHEMA"
            )
            assert "secreto" not in str(e)

    correr(caso)


def test_l3_la_respuesta_la_valida_quien_llama():
    pytest.importorskip("jsonschema")

    async def caso():
        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv, validation=_l3()) as a:
            await b.respond(OP, lambda d, c: {"total": "secreto-ES12"})
            # Sin bundle, quien responde declara la URI derivada, de la misma familia.
            e = await _falla(
                a.request(OP, {"clienteId": "cli-1"}), RpcSchemaError, "INVALID_SCHEMA"
            )
            assert "quien responde" in str(e) and "secreto" not in str(e)

    correr(caso)


def test_l3_sin_esquema():
    pytest.importorskip("jsonschema")

    async def caso():
        async with (
            servidor() as srv,
            bus(srv, "crm-api", validation=_l3(con_respuesta=False)) as b,
            bus(srv, validation=_l3()) as a,
        ):
            await _falla(b.respond(OP, _eco), SchemaNotFoundError, "SCHEMA_NOT_FOUND")
            await _falla(
                a.request("clientes.cliente.v1.otra", {}), SchemaNotFoundError, "SCHEMA_NOT_FOUND"
            )

    correr(caso)


def test_l3_en_warn_sigue_y_lo_cuenta():
    pytest.importorskip("jsonschema")

    async def caso():
        ma, mb, registro = InMemoryMetrics(), InMemoryMetrics(), Registro()
        async with (
            servidor() as srv,
            bus(srv, "crm-api", validation=_l3("warn"), metrics=mb, logger=registro.logger) as b,
            bus(srv, validation=_l3("warn"), metrics=ma, logger=registro.logger) as a,
        ):
            await b.respond(OP, lambda d, c: {"total": 1})
            assert await a.request(OP, {"clienteId": 999777}) == {"total": 1}
            assert not registro.dice("999777")
            await a.close()
            await b.close()
        texto = ma.render() + mb.render()
        assert texto.count('outcome="invalid_schema"} 1') == 2

    correr(caso)


# ─── firma ───────────────────────────────────────────────────────────────────


_SERVICIOS = ("facturacion-api", "crm-api", "sin-firma", "exigente", "llano")


def _firmas(mode="require") -> dict[str, SigningOptions]:
    """Cada servicio con su clave, y todos conocen las públicas de todos."""
    pares = {s: generate_key_pair() for s in _SERVICIOS}
    publicas = {f"{s}-1": p.public_key_pem for s, p in pares.items()}
    return {
        s: SigningOptions(
            private_key_pem=p.private_key_pem, key_id=f"{s}-1", public_keys=publicas, verify=mode
        )
        for s, p in pares.items()
    }


def test_firma_en_los_dos_sentidos_y_peticion_caducada():
    pytest.importorskip("cryptography")

    async def caso():
        firmas = _firmas()
        metricas = InMemoryMetrics()
        async with (
            servidor() as srv,
            bus(srv, "crm-api", signing=firmas["crm-api"], metrics=metricas) as b,
            bus(srv, signing=firmas["facturacion-api"]) as a,
            bus(srv, "sin-firma") as c,
        ):
            await b.respond(OP, _eco)
            assert await a.request(OP, DATOS) == {"eco": DATOS}
            e = await _falla(c.request(OP, DATOS), RpcPermanentError, "MISSING_SIGNATURE")
            assert isinstance(e, PermanentError)
            ahora = time.time
            for desfase in (301, -301):
                b._rpc._now = lambda: ahora() + desfase
                e = await _falla(a.request(OP, DATOS), RpcPermanentError, "STALE_REQUEST")
                assert "300" in str(e)
            b._rpc._now = lambda: ahora() + 290
            assert await a.request(OP, DATOS) == {"eco": DATOS}
        assert 'outcome="stale_request"} 2' in metricas.render()
        assert 'outcome="invalid_signature"} 1' in metricas.render()

    correr(caso)


def test_sin_require_no_hay_caducidad_y_una_respuesta_sin_firmar_no_pasa():
    pytest.importorskip("cryptography")

    async def caso():
        firmas = _firmas()
        async with (
            servidor() as srv,
            bus(srv, "crm-api", signing=replace(firmas["crm-api"], verify="warn")) as b,
            bus(srv, signing=replace(firmas["facturacion-api"], verify="off")) as a,
            bus(srv, "exigente", signing=firmas["exigente"]) as c,
            bus(srv, "llano") as d,
        ):
            b._rpc._now = lambda: 0.0
            r = await b.respond(OP, _eco)
            assert await a.request(OP, DATOS) == {"eco": DATOS}
            await r.stop()
            await d.respond(OP, _eco)
            await _falla(c.request(OP, DATOS), RpcPermanentError, "MISSING_SIGNATURE")

    correr(caso)


# ─── concurrencia y parada ───────────────────────────────────────────────────


def test_el_tope_de_concurrencia_se_respeta():
    async def caso():
        en_vuelo, pico = [0], [0]

        async def handler(data, ctx):
            en_vuelo[0] += 1
            pico[0] = max(pico[0], en_vuelo[0])
            await asyncio.sleep(0.05)
            en_vuelo[0] -= 1
            return {}

        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv) as a:
            await b.respond(OP, handler, max_concurrent=3)
            await asyncio.gather(*(a.request(OP, {}) for _ in range(12)))
            assert pico[0] == 3

    correr(caso)


def test_cerrar_deja_terminar_lo_aceptado_y_contesta():
    async def caso():
        empezadas = []

        async def handler(data, ctx):
            empezadas.append(1)
            await asyncio.sleep(0.3)
            return {"ok": True}

        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv) as a:
            await b.respond(OP, handler, max_concurrent=2)
            vuelos = [asyncio.create_task(a.request(OP, {})) for _ in range(5)]
            await until(lambda: len(empezadas) == 2)
            cierre = asyncio.create_task(b.close())
            assert await asyncio.gather(*vuelos) == [{"ok": True}] * 5
            await cierre
            await _falla(a.request(OP, {}), RpcUnavailableError, "RPC_UNAVAILABLE")

    correr(caso)


def test_parar_desde_el_propio_handler_no_se_espera_a_si_mismo():
    async def caso():
        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv) as a:
            caja = []

            async def handler(data, ctx):
                await caja[0].stop()
                return {"parado": True}

            caja.append(await b.respond(OP, handler))
            inicio = time.monotonic()
            assert await a.request(OP, {}) == {"parado": True}
            assert time.monotonic() - inicio < 3

    correr(caso)


def test_la_parada_con_plazo_no_se_queda_colgada():
    async def caso():
        registro = Registro()
        soltar = asyncio.Event()

        async def handler(data, ctx):
            await soltar.wait()
            return {}

        async with (
            servidor() as srv,
            bus(srv, "crm-api", logger=registro.logger) as b,
            bus(srv) as a,
        ):
            r = await b.respond(OP, handler)
            vuelo = asyncio.create_task(a.request(OP, {}, timeout_ms=5000))
            await asyncio.sleep(0.1)
            inicio = time.monotonic()
            await r.stop(timeout_ms=200)
            assert time.monotonic() - inicio < 1 and registro.dice("siguen en vuelo")
            soltar.set()
            assert await vuelo == {}

    correr(caso)


# ─── métricas ────────────────────────────────────────────────────────────────


def test_metricas_de_los_dos_lados():
    async def caso():
        ma, mb = InMemoryMetrics(), InMemoryMetrics()
        async with (
            servidor() as srv,
            bus(srv, "crm-api", metrics=mb) as b,
            bus(srv, metrics=ma) as a,
        ):
            await _falla(a.request(OP, {}), RpcUnavailableError, "RPC_UNAVAILABLE")
            await b.respond(OP, _eco)
            await a.request(OP, {})
            await _falla(a.request("x", {}), InvalidRpcCallError, "INVALID_RPC_CALL")
        quien, atiende = ma.render(), mb.render()
        for outcome in ("ok", "unavailable"):
            assert (
                f'flux_rpc_client_requests_total{{operation="{OP}",outcome="{outcome}"}} 1' in quien
            )
        assert f'flux_rpc_server_requests_total{{operation="{OP}",outcome="ok"}} 1' in atiende
        assert 'role="client"' in quien and 'role="server"' in atiende
        assert 'operation="x"' not in quien

    correr(caso)


def test_un_sumidero_sin_las_metricas_de_rpc_sigue_valiendo():
    class Viejo:
        def event_published(self, *a): ...
        def publish_duplicate(self, *a): ...
        def event_consumed(self, *a): ...
        def event_retried(self, *a): ...
        def handler_duration(self, *a): ...
        def consumer_pending(self, *a): ...
        def connection_state(self, *a): ...

    async def caso():
        registro = Registro()
        async with (
            servidor() as srv,
            bus(srv, "crm-api", metrics=Viejo(), logger=registro.logger) as b,
            bus(srv) as a,
        ):
            await b.respond(OP, _eco)
            assert await a.request(OP, {}) == {"eco": {}}
            assert not registro.dice("rpc_server_request")

    correr(caso)


def test_el_contexto_del_handler_es_el_de_la_peticion():
    async def caso():
        visto = []

        async def handler(data, ctx):
            visto.append((current_context(), ctx.event))
            return {}

        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv) as a:
            await b.respond(OP, handler)
            padre = parse_event(_peticion_cruda(correlationid="corr-9", tenantid="acme"))
            with use_context(context_from_event(padre)):
                await a.request(OP, {})
        contexto, evento = visto[0]
        assert contexto.correlationid == "corr-9" == evento.correlationid
        assert evento.causationid == padre.id and evento.tenantid == "acme"

    correr(caso)


# ─── con los permisos que genera gen-acl.mjs ─────────────────────────────────

CALC = "clientes.cliente.v1.calcular-descuento"
OBTENER = "clientes.cliente.v1.obtener"
PEDIDO = {"clienteId": "cli-1", "totalCents": 9990, "moneda": "EUR"}
DESCUENTO = {"descuentoCents": 500, "moneda": "EUR"}


def _entorno(**opciones):
    pytest.importorskip("cryptography")
    from secure import entorno

    return entorno(provisionar=False, **opciones)


def _validacion():
    pytest.importorskip("jsonschema")
    from pathlib import Path

    from flux.validation import load_bundle

    ruta = Path(__file__).resolve().parents[2] / "schemas" / "bundle.json"
    return ValidationOptions(mode="strict", bundle=load_bundle(str(ruta)))


def test_permisos_el_camino_bueno_sin_una_sola_denegacion():
    async def caso():
        l3 = _validacion()
        atendidas = {"uno": 0, "dos": 0}

        def quien(nombre):
            async def handler(data, ctx):
                atendidas[nombre] += 1
                return DESCUENTO

            return handler

        async with _entorno() as env:
            async with (
                env.connect_as("crm-api", validation=l3) as b1,
                env.connect_as("crm-api", validation=l3) as b2,
                env.connect_as("pedidos-api", validation=l3) as pedidos,
                env.connect_as("facturacion-api") as facturacion,
            ):
                await b1.respond(CALC, quien("uno"))
                r2 = await b2.respond(CALC, quien("dos"))
                for _ in range(20):
                    assert await pedidos.request(CALC, PEDIDO) == DESCUENTO
                assert min(atendidas.values()) > 0 and sum(atendidas.values()) == 20
                # Concedida y sin nadie que la atienda: `no responders`, no un permiso.
                await _falla(
                    facturacion.request(OBTENER, {"clienteId": "c"}),
                    RpcUnavailableError,
                    "RPC_UNAVAILABLE",
                )
                await r2.stop()
                antes = atendidas["dos"]
                for _ in range(5):
                    await pedidos.request(CALC, PEDIDO)
                assert atendidas["dos"] == antes
            assert env.denegaciones() == []

    correr(caso)


def test_permisos_una_operacion_no_concedida_falla_sin_esperar_al_plazo():
    async def caso():
        async with _entorno() as env:
            async with env.connect_as("pedidos-api") as pedidos:
                for _ in range(2):
                    inicio = time.monotonic()
                    e = await _falla(
                        pedidos.request(OBTENER, {"clienteId": "c"}),
                        PermissionDeniedError,
                        "PERMISSION_DENIED",
                    )
                    assert time.monotonic() - inicio < 2 and f"rpc.{OBTENER}" in str(e)
                    assert e.operation == "publish" and "calls" in str(e)
                # La conexión sigue sirviendo para lo concedido.
                await _falla(pedidos.request(CALC, PEDIDO), RpcUnavailableError, "RPC_UNAVAILABLE")

    correr(caso)


def test_permisos_una_denegada_no_tumba_a_las_que_van_a_la_vez():
    async def caso():
        async def lento(data, ctx):
            await asyncio.sleep(0.3)
            return DESCUENTO

        async with _entorno() as env:
            async with env.connect_as("crm-api") as b, env.connect_as("pedidos-api") as pedidos:
                await b.respond(CALC, lento)
                buena = asyncio.create_task(pedidos.request(CALC, PEDIDO))
                await asyncio.sleep(0.05)
                await _falla(
                    pedidos.request(OBTENER, {"clienteId": "c"}),
                    PermissionDeniedError,
                    "PERMISSION_DENIED",
                )
                assert await buena == DESCUENTO

    correr(caso)


def test_permisos_sin_inbox_privado_no_se_publica_a_ciegas():
    pytest.importorskip("cryptography")
    from secure import Variante

    async def caso():
        ejecutadas = []

        def handler(data, ctx):
            ejecutadas.append(1)
            return DESCUENTO

        sin_inbox = Variante("pedidos-api", suscribe=["_INBOX.otro.>"])
        async with _entorno(variantes={"sin-inbox": sin_inbox}) as env:
            async with env.connect_as("crm-api") as b, env.connect_as("sin-inbox") as a:
                await b.respond(CALC, handler)
                e = await _falla(
                    a.request(CALC, PEDIDO), PermissionDeniedError, "PERMISSION_DENIED"
                )
                assert e.operation == "subscribe" and "_inbox.pedidos-api." in e.subject.lower()
                await asyncio.sleep(0.2)
                antes = len(ejecutadas)
                await _falla(a.request(CALC, PEDIDO), PermissionDeniedError, "PERMISSION_DENIED")
                await asyncio.sleep(0.2)
                assert len(ejecutadas) == antes  # la segunda ni se publica

    correr(caso)


def test_permisos_un_dueno_sin_suscripcion_se_entera_al_registrar():
    pytest.importorskip("cryptography")
    from secure import Variante

    async def caso():
        sin_sub = Variante("crm-api", quitar=("rpc.clientes.>",))
        async with _entorno(variantes={"sin-sub": sin_sub}) as env:
            async with env.connect_as("sin-sub") as b, env.connect_as("pedidos-api") as a:
                e = await _falla(b.respond(CALC, _eco), PermissionDeniedError, "PERMISSION_DENIED")
                assert e.operation == "subscribe" and "owns" in str(e)
                await _falla(a.request(CALC, PEDIDO), RpcUnavailableError, "RPC_UNAVAILABLE")

    correr(caso)


def test_permisos_sin_allow_responses_quien_llama_agota_el_plazo():
    pytest.importorskip("cryptography")
    from secure import Variante

    async def caso():
        registro = Registro()
        ejecutadas = []

        def handler(data, ctx):
            ejecutadas.append(1)
            return DESCUENTO

        mudo = Variante("crm-api", sin_allow_responses=True)
        async with _entorno(variantes={"mudo": mudo}) as env:
            async with (
                env.connect_as("mudo", logger=registro.logger) as b,
                env.connect_as("pedidos-api") as a,
            ):
                await b.respond(CALC, handler)
                await _falla(
                    a.request(CALC, PEDIDO, timeout_ms=500), RpcTimeoutError, "RPC_TIMEOUT"
                )
                assert ejecutadas and env.denegaciones()
                # Quien responde se entera por el log, con la causa.
                await until(lambda: registro.dice("sin `allow_responses`"))

    correr(caso)


def test_permisos_parada_con_peticiones_en_marcha():
    async def caso():
        empezadas = []

        async def lento(data, ctx):
            empezadas.append(1)
            await asyncio.sleep(0.3)
            return DESCUENTO

        async with _entorno() as env:
            async with env.connect_as("crm-api") as b, env.connect_as("pedidos-api") as a:
                await b.respond(CALC, lento)
                vuelos = [asyncio.create_task(a.request(CALC, PEDIDO)) for _ in range(5)]
                await until(lambda: len(empezadas) == 5)
                await b.close()
                assert await asyncio.gather(*vuelos) == [DESCUENTO] * 5
                await _falla(a.request(CALC, PEDIDO), RpcUnavailableError, "RPC_UNAVAILABLE")
            assert env.denegaciones() == []

    correr(caso)


def test_si_quien_responde_muere_con_la_peticion_es_un_timeout_y_luego_no_hay_nadie():
    async def caso():
        empezada = asyncio.Event()

        async def handler(data, ctx):
            empezada.set()
            await asyncio.sleep(1)
            return {}

        async with servidor() as srv, bus(srv, "crm-api") as b, bus(srv) as a:
            await b.respond(OP, handler)
            vuelo = asyncio.create_task(a.request(OP, {}, timeout_ms=800))
            await empezada.wait()
            await b._nc.close()  # sin drenar: como un proceso que muere
            await _falla(vuelo, RpcTimeoutError, "RPC_TIMEOUT")
            await _falla(a.request(OP, {}), RpcUnavailableError, "RPC_UNAVAILABLE")

    correr(caso)


def test_un_stream_sin_acuse_sobre_rpc_esconde_que_no_hay_nadie():
    async def caso():
        async with servidor() as srv, bus(srv) as a, crudo(srv) as nc:
            await nc.jetstream().add_stream(
                StreamConfig(name="MUDO", subjects=["rpc.>"], no_ack=True)
            )
            await _falla(a.request(OP, {}, timeout_ms=200), RpcTimeoutError, "RPC_TIMEOUT")

    correr(caso)


def test_un_on_poison_o_un_logger_que_lanzan_no_dejan_sin_contestar():
    async def caso():
        def on_poison(info):
            raise RuntimeError("callback roto")

        async with (
            servidor() as srv,
            bus(srv, "crm-api", on_poison=on_poison) as b,
            crudo(srv) as nc,
        ):
            await b.respond(OP, _eco)
            r = await nc.request(SUBJECT, b"no es json", timeout=2)
            assert parse_event(r.data).data["code"] == "MALFORMED_JSON"

    correr(caso)
