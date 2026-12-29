"""Publicar dice la verdad (03-delivery.md §6) contra un broker real."""

from __future__ import annotations

import asyncio
import time

import pytest

pytest.importorskip("nats", reason="necesita nats-py")

from nats.js.api import DiscardPolicy, StreamConfig  # noqa: E402
from nats.js.errors import APIError, NoStreamResponseError  # noqa: E402

import flux.publish  # noqa: E402
from broker import until  # noqa: E402
from flux.client import Credentials  # noqa: E402
from flux.denials import DenialHub  # noqa: E402
from flux.errors import PermissionDeniedError, RetryableError  # noqa: E402
from helpers import STREAM, SUBJECT, Registro, bus, crudo, cuantos, servidor  # noqa: E402

DATOS = {"pedidoId": "p1"}


async def _falla_con(coro, codigo: str) -> float:
    inicio = time.monotonic()
    with pytest.raises(RetryableError) as e:
        await coro
    assert e.value.code == codigo, e.value
    return time.monotonic() - inicio


def test_sin_conexion_falla_a_los_5_s_y_no_se_publica_al_volver():
    async def caso():
        async with servidor() as srv, bus(srv) as b:
            await b.publish(SUBJECT, DATOS)
            srv.stop()
            await until(lambda: not b.connected)
            tardo = await _falla_con(b.publish(SUBJECT, DATOS), "NOT_CONNECTED")
            assert 4.9 < tardo < 6.5
            srv.start()
            await until(lambda: b.connected, 10)
            await asyncio.sleep(0.5)
            async with crudo(srv) as nc:
                assert await cuantos(nc, STREAM) == 1

    asyncio.run(caso())


def test_si_se_cae_entre_mirar_la_conexion_y_enviar_tampoco_se_guarda(monkeypatch):
    async def caso():
        async with servidor() as srv, bus(srv) as b:
            await b.publish(SUBJECT, DATOS)

            async def cree_que_hay_conexion(*_):
                return True

            monkeypatch.setattr(flux.publish, "wait_connected", cree_que_hay_conexion)
            srv.stop()
            await until(lambda: not b.connected)
            await _falla_con(b.publish(SUBJECT, DATOS), "NOT_CONNECTED")
            srv.start()
            await until(lambda: b.connected, 10)
            await asyncio.sleep(0.5)
            async with crudo(srv) as nc:
                assert await cuantos(nc, STREAM) == 1

    asyncio.run(caso())


def test_si_la_conexion_vuelve_antes_de_5_s_se_publica():
    async def caso():
        async with servidor() as srv, bus(srv) as b:
            await b.publish(SUBJECT, DATOS)
            srv.stop()
            await until(lambda: not b.connected)
            tarea = asyncio.create_task(b.publish(SUBJECT, DATOS))
            await asyncio.sleep(1)
            srv.start()
            await tarea
            async with crudo(srv) as nc:
                assert await cuantos(nc, STREAM) == 2

    asyncio.run(caso())


def test_un_acuse_perdido_se_repite_con_el_mismo_id_y_queda_una_sola_copia():
    async def caso():
        registro = Registro()
        async with servidor() as srv, bus(srv, logger=registro.logger) as b:
            await b.publish(SUBJECT, DATOS)
            real, enviados = b._js.publish, []

            async def pierde_el_acuse(subject, payload, timeout=None, headers=None):
                enviados.append((payload, headers["Nats-Msg-Id"]))
                ack = await real(subject, payload, timeout=timeout, headers=headers)
                if len(enviados) == 1:
                    raise asyncio.TimeoutError
                return ack

            b._js.publish = pierde_el_acuse
            await b.publish(SUBJECT, DATOS)
            assert len(enviados) == 2 and enviados[0] == enviados[1]
            assert registro.dice("sin acuse")
            async with crudo(srv) as nc:
                assert await cuantos(nc, STREAM) == 2

    asyncio.run(caso())


def test_un_broker_parado_que_vuelve_no_hace_fallar_publish():
    async def caso():
        async with servidor() as srv, bus(srv) as b:
            await b.publish(SUBJECT, DATOS)
            srv.freeze()
            tarea = asyncio.create_task(b.publish(SUBJECT, DATOS))
            await asyncio.sleep(7)
            srv.thaw()
            await tarea
            async with crudo(srv) as nc:
                assert await cuantos(nc, STREAM) == 2

    asyncio.run(caso())


def test_sin_acuse_al_cabo_del_tope_es_publish_unknown(monkeypatch):
    monkeypatch.setattr(flux.publish, "REPEAT_MAX_S", 2.0)

    async def caso():
        async with servidor() as srv, bus(srv) as b:
            await b.publish(SUBJECT, DATOS)
            srv.freeze()
            tardo = await _falla_con(b.publish(SUBJECT, DATOS), "PUBLISH_UNKNOWN")
            assert 1.9 < tardo < 4
            srv.thaw()

    asyncio.run(caso())


def test_cerrar_corta_la_insistencia():
    async def caso():
        async with servidor() as srv, bus(srv) as b:
            await b.publish(SUBJECT, DATOS)
            srv.freeze()
            tarea = asyncio.create_task(_falla_con(b.publish(SUBJECT, DATOS), "PUBLISH_UNKNOWN"))
            await asyncio.sleep(1)
            inicio = time.monotonic()
            await asyncio.wait_for(b.close(), 15)
            await asyncio.wait_for(tarea, 10)
            assert time.monotonic() - inicio < 10
            srv.thaw()

    asyncio.run(caso())


def test_un_no_del_broker_es_un_fallo_normal_y_se_dice_en_el_acto():
    async def caso():
        async with servidor() as srv, crudo(srv) as nc:
            await nc.jetstream().add_stream(
                StreamConfig(
                    name=STREAM, subjects=["pedidos.>"], max_msgs=1, discard=DiscardPolicy.NEW
                )
            )
            async with bus(srv) as b:
                await b.publish(SUBJECT, DATOS)
                inicio = time.monotonic()
                with pytest.raises(APIError):
                    await b.publish(SUBJECT, DATOS)
                assert time.monotonic() - inicio < 2

    asyncio.run(caso())


def test_un_subject_que_ningun_stream_captura_falla():
    async def caso():
        async with servidor() as srv, crudo(srv) as nc:
            await nc.jetstream().add_stream(StreamConfig(name=STREAM, subjects=["otra.cosa"]))
            async with bus(srv) as b:
                with pytest.raises(NoStreamResponseError):
                    await b.publish(SUBJECT, DATOS)

    asyncio.run(caso())


def test_una_publicacion_denegada_es_permission_denied():
    acl = (
        'authorization { users = [ {user: "a", password: "a", '
        f'permissions: {{ publish: {{ deny: "{SUBJECT}" }} }} }} ] }}\n'
    )

    async def caso():
        async with servidor(extra=acl) as srv:
            async with bus(srv, credentials=Credentials(user="a", password="a")) as b:
                with pytest.raises(PermissionDeniedError) as e:
                    await b.publish(SUBJECT, DATOS)
                assert e.value.code == "PERMISSION_DENIED"

    asyncio.run(caso())


def test_nadie_contesta_solo_se_repite_tras_un_acuse_perdido():
    """A la primera es que ningún stream captura el subject; después, que el broker aún arranca."""

    async def caso(respuestas):
        intentos = 0

        async def send(_timeout):
            nonlocal intentos
            intentos += 1
            if respuestas:
                raise respuestas.pop(0)

        await flux.publish.publish_until_known(
            send,
            subject=SUBJECT,
            connected=lambda: True,
            closing=asyncio.Event(),
            denials=DenialHub("pedidos-api", lambda *_: None),
            log=lambda *_: None,
        )
        return intentos

    assert asyncio.run(caso([TimeoutError(), NoStreamResponseError()])) == 3
    with pytest.raises(NoStreamResponseError):
        asyncio.run(caso([NoStreamResponseError()]))
