"""Parar y estado de la conexión (03-delivery.md §2.5 y §6) contra un broker real."""

from __future__ import annotations

import asyncio
import time
from itertools import groupby

import pytest

pytest.importorskip("nats", reason="necesita nats-py")

from broker import until  # noqa: E402
from flux.metrics import ConnectionState, InMemoryMetrics  # noqa: E402
from helpers import SUBJECT, Registro, bus, servidor  # noqa: E402


class _Estados(InMemoryMetrics):
    def __init__(self) -> None:
        super().__init__()
        self.estados: list[int] = []

    def connection_state(self, state: ConnectionState) -> None:
        self.estados.append(int(state))


def test_el_estado_cambia_con_cada_caida_y_vuelta():
    async def caso():
        registro, metricas = Registro(), _Estados()
        async with servidor() as srv:
            async with bus(srv, metrics=metricas, logger=registro.logger) as b:
                assert b.connected and metricas.estados == [1]
                for vuelta in (1, 2):
                    srv.stop()
                    await until(lambda: metricas.estados[-1] == 2)
                    assert not b.connected
                    srv.start()
                    await until(lambda: metricas.estados[-1] == 1, 15)
                    assert b.connected
            assert not b.connected
            assert [k for k, _ in groupby(metricas.estados)] == [1, 2, 1, 2, 1, 0]
            assert registro.dice("perdida") and registro.dice("recuperada")

    asyncio.run(caso())


@pytest.mark.parametrize("como", ["stop", "freeze"])
def test_close_termina_con_el_broker_caido(como):
    async def caso():
        metricas = _Estados()
        async with servidor() as srv:
            async with bus(srv, metrics=metricas) as b:
                await b.subscribe(SUBJECT, print)
                await b.publish(SUBJECT, {"n": 1})
                await asyncio.sleep(0.2)
                getattr(srv, como)()
                await asyncio.sleep(0.5)
                inicio = time.monotonic()
                await asyncio.wait_for(b.close(), 20)
                assert time.monotonic() - inicio < 12
                assert metricas.estados[-1] == 0 and not b.connected
                # Y deja de reconectar.
                if como == "freeze":
                    srv.thaw()
                else:
                    srv.start()
                await asyncio.sleep(2)
                assert metricas.estados[-1] == 0 and not b.connected

    asyncio.run(caso())


def test_close_espera_al_handler_y_a_su_ack():
    async def caso():
        async with servidor() as srv:
            vistos = []

            async def handler(event, ctx):
                vistos.append("empieza")
                await asyncio.sleep(1.5)
                vistos.append("termina")

            async with bus(srv) as b:
                await b.subscribe(SUBJECT, handler)
                await b.publish(SUBJECT, {"n": 1})
                await until(lambda: vistos)
                await b.close()
                assert vistos == ["empieza", "termina"]
            async with bus(srv) as otro:
                await otro.subscribe(SUBJECT, handler)
                await asyncio.sleep(0.5)
                info = await otro._js.consumer_info(
                    "EVT_PEDIDOS", "facturacion-api__pedidos_pedido_v1_creado"
                )
                assert (info.num_pending, info.num_ack_pending, len(vistos)) == (0, 0, 2)

    asyncio.run(caso())
