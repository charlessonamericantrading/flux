"""Ayudas de las pruebas contra el broker."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging

import nats

from flux.client import connect

from broker import Broker

SUBJECT = "pedidos.pedido.v1.creado"
STREAM = "EVT_PEDIDOS"
DLQ_STREAM = "DLQ_PEDIDOS"
DLQ_SUBJECT = f"dlq.{SUBJECT}"


class Registro(logging.Handler):
    """El logger que se le pasa al SDK, para comprobar lo que dice."""

    def __init__(self) -> None:
        super().__init__()
        self.lineas: list[str] = []
        self.logger = logging.getLogger(f"prueba-{id(self)}")
        self.logger.addHandler(self)
        self.logger.setLevel(logging.DEBUG)
        self.logger.propagate = False

    def emit(self, record: logging.LogRecord) -> None:
        self.lineas.append(record.getMessage())

    def dice(self, texto: str) -> bool:
        return any(texto in linea for linea in self.lineas)


@contextlib.asynccontextmanager
async def servidor(**opciones):
    b = Broker(**opciones)
    try:
        b.start()
        yield b
    finally:
        b.remove()


@contextlib.asynccontextmanager
async def bus(broker: Broker, service: str = "facturacion-api", **kwargs):
    b = await connect(
        servers=broker.url,
        service=service,
        environment="test",
        version="1.0.0",
        schema_base_url="https://schemas.internal",
        **kwargs,
    )
    try:
        yield b
    finally:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(b.close(), 40)


@contextlib.asynccontextmanager
async def crudo(broker: Broker):
    """Una conexión NATS a secas, para mirar y para publicar lo que el SDK no publicaría."""
    nc = await nats.connect(broker.url)
    try:
        yield nc
    finally:
        await nc.close()


async def cuantos(nc, stream: str) -> int:
    return (await nc.jetstream().stream_info(stream)).state.messages


async def espera_mensajes(nc, stream: str, n: int = 1, timeout: float = 10.0) -> None:
    limite = asyncio.get_running_loop().time() + timeout
    while True:
        with contextlib.suppress(Exception):
            if await cuantos(nc, stream) >= n:
                return
        if asyncio.get_running_loop().time() > limite:
            raise AssertionError(f"{stream} no llegó a tener {n} mensajes en {timeout} s")
        await asyncio.sleep(0.03)


async def mensajes(nc, stream: str) -> list:
    """Lo que hay en un stream, en orden."""
    js = nc.jetstream()
    estado = (await js.stream_info(stream)).state
    out = []
    for seq in range(estado.first_seq, estado.last_seq + 1):
        with contextlib.suppress(Exception):
            out.append(await js.get_msg(stream, seq=seq))
    return out


def cuerpo(m) -> dict:
    return json.loads(m.data)
