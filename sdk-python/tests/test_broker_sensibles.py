"""Datos sensibles (06-security.md §5) contra un broker real."""

from __future__ import annotations

import asyncio

import pytest

pytest.importorskip("nats", reason="necesita nats-py")

from nats.js.api import StreamConfig  # noqa: E402

from broker import until  # noqa: E402
from flux.errors import NotProvisionedError, PermanentError  # noqa: E402
from helpers import (  # noqa: E402
    DLQ_STREAM,
    STREAM,
    SUBJECT,
    bus,
    crudo,
    cuantos,
    espera_mensajes,
    mensajes,
    servidor,
)

TTL = {"public": None, "internal": None, "confidential": "604800", "restricted": "86400"}


def _ttl(m) -> str | None:
    return (m.headers or {}).get("Nats-TTL")


@pytest.mark.parametrize("clasificacion", list(TTL))
def test_el_evento_y_su_copia_en_la_dlq_llevan_la_caducidad(clasificacion):
    async def caso():
        async with servidor() as srv, bus(srv) as flux, crudo(srv) as nc:
            muertos = []

            async def handler(event, ctx):
                muertos.append(event.id)
                raise PermanentError("no", code="NO")

            await flux.subscribe(SUBJECT, handler)
            await flux.publish(SUBJECT, {"pedidoId": "p1"}, classification=clasificacion)
            await until(lambda: muertos, que="el handler")
            await espera_mensajes(nc, DLQ_STREAM)
            (original,) = await mensajes(nc, STREAM)
            (copia,) = await mensajes(nc, DLQ_STREAM)
            assert (_ttl(original), _ttl(copia)) == (TTL[clasificacion], TTL[clasificacion])

    asyncio.run(caso())


@pytest.mark.parametrize(
    "cuerpo_crudo, esperado",
    [
        (b'{"dataclassification":"restricted"}', "86400"),
        (b'{"dataclassification":"internal"}', None),
        (b"esto no es json", "604800"),
        (b'{"dataclassification":{"a":1}}', "604800"),
    ],
)
def test_un_poison_caduca_segun_lo_que_declare_su_cuerpo(cuerpo_crudo, esperado):
    async def caso():
        async with servidor() as srv, bus(srv) as flux, crudo(srv) as nc:
            await flux.subscribe(SUBJECT, lambda e, c: None)
            await nc.jetstream().publish(SUBJECT, cuerpo_crudo)
            await espera_mensajes(nc, DLQ_STREAM)
            (copia,) = await mensajes(nc, DLQ_STREAM)
            assert _ttl(copia) == esperado

    asyncio.run(caso())


def test_un_stream_sin_allow_msg_ttl_es_not_provisioned_y_no_se_publica():
    async def caso():
        async with servidor() as srv, crudo(srv) as nc:
            await nc.jetstream().add_stream(StreamConfig(name=STREAM, subjects=["pedidos.>"]))
            async with bus(srv) as flux:
                with pytest.raises(NotProvisionedError, match="flux provision") as e:
                    await flux.publish(SUBJECT, {"pedidoId": "p1"}, classification="confidential")
                assert e.value.code == "NOT_PROVISIONED"
                assert await cuantos(nc, STREAM) == 0
                # Lo que no caduca sigue entrando: el fallo es de la cabecera, no del stream.
                await flux.publish(SUBJECT, {"pedidoId": "p2"})

    asyncio.run(caso())
