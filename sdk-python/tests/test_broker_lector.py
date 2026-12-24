"""Modo lector (05-compatibility.md §2): un MINOR posterior se lee; al escribir no cambia nada."""

from __future__ import annotations

import asyncio

import pytest

pytest.importorskip("nats", reason="necesita nats-py")
pytest.importorskip("jsonschema", reason="necesita el extra validation")

from broker import until  # noqa: E402
from flux.envelope import build_event, serialize  # noqa: E402
from flux.validation import (  # noqa: E402
    SchemaBundle,
    SchemaNotFoundError,
    SchemaValidationError,
    ValidationOptions,
    create_validator,
)
from helpers import DLQ_STREAM, SUBJECT, bus, crudo, cuerpo, mensajes, servidor  # noqa: E402

BASE = "https://schemas.internal/pedidos/pedido/creado"


def _esquema(*extra: str) -> dict:
    propiedades = {
        "pedidoId": {"type": "string"},
        "canal": {"type": "string", "enum": ["web"], "x-extensible-enum": True},
        "estado": {"type": "string", "enum": ["nuevo"]},
        "enum": {"type": "string"},
        "lineas": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "properties": {"sku": {"type": "string"}},
            },
        },
    }
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "additionalProperties": False,
        "required": ["pedidoId", *extra],
        "properties": propiedades,
    }


BUNDLE = SchemaBundle(
    subjects={SUBJECT: f"{BASE}/1.2.0.json"},
    # El 1.10.0 exige `canal`: si se eligiera el 1.2.0 (orden de texto), no se notaría.
    schemas={f"{BASE}/1.2.0.json": _esquema(), f"{BASE}/1.10.0.json": _esquema("canal")},
)
NUEVO = {"pedidoId": "p", "canal": "movil", "otro": 1, "lineas": [{"sku": "a", "x": 1}]}


def _evento(data: dict, version: str = "1.11.0", ident: str = "e1"):
    return build_event(
        subject=SUBJECT,
        data=data,
        id=ident,
        source="/test/otro",
        producerversion="1.0.0",
        tenantid="system",
        dataclassification="internal",
        dataschema=f"{BASE}/{version}.json",
        correlationid=ident,
    )


def _validador():
    return create_validator(ValidationOptions(mode="strict", bundle=BUNDLE))


def test_un_minor_posterior_se_lee_con_campos_y_valores_extensibles_nuevos():
    _validador()(_evento(NUEVO), SUBJECT, "read")


@pytest.mark.parametrize(
    "data",
    [
        {"pedidoId": "p"},  # falta lo obligatorio del MINOR más alto (1.10.0)
        {"canal": "web"},
        {"pedidoId": 1, "canal": "web"},
        {"pedidoId": "p", "canal": 7},  # extensible: cualquier valor, pero de su tipo
        {"pedidoId": "p", "canal": "web", "estado": "otro"},  # enum cerrado
        {"pedidoId": "p", "canal": "web", "enum": 3},  # un campo llamado `enum` se sigue exigiendo
    ],
)
def test_lo_demas_se_exige_igual(data):
    with pytest.raises(SchemaValidationError):
        _validador()(_evento(data), SUBJECT, "read")


def test_al_escribir_y_con_otro_mayor_no_hay_modo_lector():
    with pytest.raises(SchemaNotFoundError):
        _validador()(_evento(NUEVO), SUBJECT)
    with pytest.raises(SchemaNotFoundError):
        _validador()(_evento(NUEVO, "2.0.0"), SUBJECT, "read")
    with pytest.raises(SchemaValidationError):  # versión que sí está: a la letra
        _validador()(_evento(NUEVO, "1.10.0"), SUBJECT, "read")


def test_consumiendo_el_minor_posterior_llega_al_handler():
    async def caso():
        opciones = ValidationOptions(mode="strict", bundle=BUNDLE, on_consume=True)
        async with servidor() as srv, bus(srv, validation=opciones) as b, crudo(srv) as nc:
            vistos = []
            await b.subscribe(SUBJECT, lambda e, c: vistos.append(e.id))
            await b.publish(SUBJECT, {"pedidoId": "p", "canal": "web"})
            await nc.jetstream().publish(SUBJECT, serialize(_evento(NUEVO, ident="bueno")))
            await nc.jetstream().publish(SUBJECT, serialize(_evento({"canal": "web"}, ident="malo")))
            await until(lambda: len(vistos) == 2)
            for _ in range(100):
                if (await nc.jetstream().stream_info(DLQ_STREAM)).state.messages:
                    break
                await asyncio.sleep(0.05)
            (copia,) = await mensajes(nc, DLQ_STREAM)
            assert vistos[1] == "bueno" and cuerpo(copia)["id"] == "malo"
            assert cuerpo(copia)["dlqerror"].startswith("INVALID_SCHEMA: ")

    asyncio.run(caso())
