"""La entrega (03-delivery.md §2.3 y §2.5; 04-errors.md §3.2) contra un broker real."""

from __future__ import annotations

import asyncio
import time
from dataclasses import replace
from types import SimpleNamespace

import pytest

pytest.importorskip("nats", reason="necesita nats-py")

from nats.js.api import ConsumerConfig  # noqa: E402

import flux.client  # noqa: E402
import flux.protocol  # noqa: E402
import flux.pull  # noqa: E402
from broker import until  # noqa: E402
from flux.client import ConsumerConfigMismatchError  # noqa: E402
from flux.metrics import InMemoryMetrics  # noqa: E402
from helpers import (  # noqa: E402
    DLQ_STREAM,
    STREAM,
    SUBJECT,
    Registro,
    bus,
    crudo,
    cuantos,
    servidor,
)

DURABLE = "facturacion-api__pedidos_pedido_v1_creado"
OTRO = "pedidos.pedido.v1.cancelado"


@pytest.fixture
def plazo_corto(monkeypatch):
    """`ack_wait` de 2 s en vez de 30: lo que caduque, caduca dentro de la prueba."""
    nuevo = replace(
        flux.protocol.CONSUMER_DEFAULTS,
        ack_wait_ms=2_000,
        backoff_ms=(2_000, 2_000, 2_000, 2_000, 2_000),
    )
    monkeypatch.setattr(flux.protocol, "CONSUMER_DEFAULTS", nuevo)
    monkeypatch.setattr(flux.client, "CONSUMER_DEFAULTS", nuevo)


def _apunta(vistos: list, espera: float = 0.0):
    async def handler(event, ctx):
        vistos.append((event.data["n"], ctx.attempt))
        if espera:
            await asyncio.sleep(espera)

    return handler


async def _publica(b, desde: int, hasta: int, subject: str = SUBJECT) -> None:
    for n in range(desde, hasta):
        await b.publish(subject, {"n": n})


async def _sin_pendientes(nc, durable: str = DURABLE) -> None:
    for _ in range(300):
        info = await nc.jetstream().consumer_info(STREAM, durable)
        if info.num_pending == 0 and info.num_ack_pending == 0:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"quedan {info.num_pending} sin entregar y {info.num_ack_pending} sin ack")


def test_un_handler_lento_no_provoca_reentregas(plazo_corto):
    async def caso():
        async with servidor() as srv, bus(srv) as b, crudo(srv) as nc:
            vistos = []
            await _publica(b, 0, 15)
            await b.subscribe(SUBJECT, _apunta(vistos, 0.3))
            await until(lambda: len(vistos) >= 15, 20)
            await _sin_pendientes(nc)
            assert vistos == [(n, 1) for n in range(15)]

    asyncio.run(caso())


def test_el_wip_cubre_lo_que_espera_detras_de_un_handler_que_se_vuelve_lento(plazo_corto):
    async def caso():
        async with servidor() as srv, bus(srv) as b, crudo(srv) as nc:
            vistos = []

            async def handler(event, ctx):
                vistos.append((event.data["n"], ctx.attempt))
                if event.data["n"] == 20:
                    await asyncio.sleep(5)

            await _publica(b, 0, 60)
            await b.subscribe(SUBJECT, handler)
            await until(lambda: len(vistos) >= 60, 20)
            await _sin_pendientes(nc)
            assert vistos == [(n, 1) for n in range(60)]

    asyncio.run(caso())


def test_el_lote_empieza_en_uno_crece_y_no_pasa_de_cien():
    assert flux.pull.next_batch(None) == 1
    assert flux.pull.next_batch(0.0001) == 100
    assert flux.pull.next_batch(0.1) == 10
    assert flux.pull.next_batch(20) == 1


async def _borra(nc) -> None:
    await nc.jetstream().delete_consumer(STREAM, DURABLE)


async def _recrea(nc, **filtro) -> None:
    await nc.jetstream().add_consumer(
        STREAM,
        ConsumerConfig(
            durable_name=DURABLE,
            ack_policy="explicit",
            ack_wait=30,
            max_deliver=6,
            backoff=[30, 60, 300, 900, 1800],
            max_ack_pending=256,
            **filtro,
        ),
    )


def test_un_durable_borrado_se_reabre_y_avisa():
    async def caso():
        registro = Registro()
        async with servidor() as srv, crudo(srv) as nc:
            async with bus(srv, logger=registro.logger) as b:
                vistos = []
                await b.subscribe(SUBJECT, _apunta(vistos))
                await _publica(b, 0, 1)
                await until(lambda: len(vistos) == 1)
                await _borra(nc)
                await until(lambda: registro.dice("no se pudo reabrir"), 20, "el aviso")  # o el latido (A-285)
                await _recrea(nc, filter_subject=SUBJECT)
                await _publica(b, 1, 2)
                await until(lambda: any(n == 1 for n, _ in vistos), 15, "la reapertura")
                assert registro.dice("reabierto")

    asyncio.run(caso())


@pytest.mark.parametrize("durante_el_handler", [False, True])
def test_un_durable_recreado_con_otro_filtro_no_entrega_nada(durante_el_handler):
    async def caso():
        registro = Registro()
        async with servidor() as srv, crudo(srv) as nc:
            async with bus(srv, logger=registro.logger) as b:
                vistos, seguir = [], asyncio.Event()

                async def handler(event, ctx):
                    vistos.append(event.data["n"])
                    if durante_el_handler:
                        await seguir.wait()

                await b.subscribe(SUBJECT, handler)
                await _publica(b, 0, 1)
                await until(lambda: vistos == [0])
                # Con el handler parado no hay ninguna petición a la que el broker pueda avisar.
                await asyncio.sleep(0.3)
                await _borra(nc)
                await _recrea(nc, filter_subject=OTRO)
                await _publica(b, 1, 6, OTRO)
                seguir.set()
                await until(lambda: registro.dice("filter_subject"), 20, "la causa en el log")
                await asyncio.sleep(0.5)
                assert vistos == [0]

    asyncio.run(caso())


@pytest.mark.parametrize("filtro", [{}, {"filter_subjects": [SUBJECT, OTRO]}])
def test_subscribe_rechaza_un_durable_sin_filtro_o_con_varios(filtro):
    async def caso():
        async with servidor() as srv, crudo(srv) as nc, bus(srv) as b:
            await _publica(b, 0, 1)
            await _recrea(nc, **filtro)
            with pytest.raises(ConsumerConfigMismatchError, match="filter_subject"):
                await b.subscribe(SUBJECT, print)
            info = await nc.jetstream().consumer_info(STREAM, DURABLE)
            assert info.config.filter_subjects == filtro.get("filter_subjects")

    asyncio.run(caso())


def test_una_peticion_perdida_se_nota_en_menos_de_15_segundos():
    async def caso():
        registro = Registro()
        async with servidor() as srv, bus(srv, logger=registro.logger) as b:
            publicar, perdidas = b._nc.publish, []

            async def pierde_la_primera(subject, payload=b"", reply="", headers=None):
                if ".CONSUMER.MSG.NEXT." in subject and not perdidas:
                    perdidas.append(subject)
                    return
                await publicar(subject, payload, reply, headers)

            b._nc.publish = pierde_la_primera
            vistos = []
            inicio = time.monotonic()
            await b.subscribe(SUBJECT, _apunta(vistos))
            await _publica(b, 0, 1)
            await until(lambda: vistos, 20, "el reintento")
            assert perdidas and 5 < time.monotonic() - inicio < 15
            assert registro.dice("sin ninguna respuesta")

    asyncio.run(caso())


def test_sobrevive_a_un_reinicio_del_broker():
    async def caso():
        async with servidor() as srv, bus(srv) as b:
            vistos = []
            await b.subscribe(SUBJECT, _apunta(vistos))
            await _publica(b, 0, 1)
            await until(lambda: len(vistos) == 1)
            srv.stop()
            await asyncio.sleep(1)
            srv.start()
            await until(lambda: b.connected, 15)
            await _publica(b, 1, 2)
            await until(lambda: any(n == 1 for n, _ in vistos), 15)

    asyncio.run(caso())


def test_al_parar_se_devuelve_lo_pedido_sin_empezar():
    async def caso():
        async with servidor() as srv, bus(srv) as b, crudo(srv) as nc:
            vistos = []

            async def handler(event, ctx):
                vistos.append(event.data["n"])
                if event.data["n"] >= 20:
                    await asyncio.sleep(1)

            await _publica(b, 0, 60)
            sub = await b.subscribe(SUBJECT, handler)
            await until(lambda: 20 in vistos)
            await sub.unsubscribe()
            assert vistos == list(range(21))  # esperó al que estaba en marcha y no empezó otro
            info = await nc.jetstream().consumer_info(STREAM, DURABLE)
            assert info.num_ack_pending == 39  # devueltos: esperan a otra copia, no al ack_wait
            async with bus(srv) as otro:
                resto = []
                await otro.subscribe(SUBJECT, _apunta(resto))
                await until(lambda: len(resto) == 39, 5, "que otra copia los tome ya")

    asyncio.run(caso())


def test_al_parar_se_devuelve_tambien_lo_que_aun_viaja():
    async def caso():
        async with servidor() as srv, bus(srv) as b, crudo(srv) as nc:
            # La carrera no sale siempre: con la baja de `drain()` sola, más vueltas la enseñan antes.
            for vuelta in range(40):
                entregado = []
                sub = await b.subscribe(SUBJECT, _apunta(entregado, 0.001))
                await _publica(b, vuelta * 30, vuelta * 30 + 5)
                await until(lambda: entregado)
                publicando = asyncio.create_task(_publica(b, vuelta * 30 + 5, vuelta * 30 + 30))
                await asyncio.sleep(0.002 * (vuelta % 10))
                await sub.unsubscribe()
                await publicando
                resto = []
                otra = await b.subscribe(SUBJECT, _apunta(resto))
                # Lo que se perdiera en el aire no volvería hasta los 30 s de `ack_wait`.
                await _sin_pendientes(nc)
                await otra.unsubscribe()

    asyncio.run(caso())


def test_lo_que_llega_a_una_peticion_abandonada_se_devuelve():
    async def caso():
        devueltos = []

        async def nak(delay=None):
            devueltos.append(delay)

        bucle = flux.pull.PullLoop(
            nc=None, js=None, stream="S", durable="d", subject=SUBJECT,
            dispatch=None, verify=None, log=lambda *a: None,
        )
        peticion = flux.pull._Request(left=1, reconnects=0, last_seen=0.0, closed=True)
        await bucle._on_msg(peticion, SimpleNamespace(reply="$JS.ACK.x", subject=SUBJECT, nak=nak))
        assert devueltos == [None] and not bucle._held

    asyncio.run(caso())


def test_un_cancelled_error_del_handler_no_mata_el_consumo(plazo_corto):
    async def caso():
        async with servidor() as srv, bus(srv) as b:
            vistos = []

            async def handler(event, ctx):
                vistos.append((event.data["n"], ctx.attempt))
                if event.data["n"] == 0 and ctx.attempt == 1:
                    subtarea = asyncio.create_task(asyncio.sleep(10))
                    subtarea.cancel()
                    await subtarea

            def sincrono(event, ctx):
                if ctx.attempt == 1:
                    raise asyncio.CancelledError

            await b.subscribe(SUBJECT, handler)
            await b.subscribe(SUBJECT, sincrono, durable="sincrono")
            await _publica(b, 0, 2)
            await until(lambda: (0, 2) in vistos and (1, 1) in vistos, 10)
            assert not any(loop._task.done() for loop in b._loops)

    asyncio.run(caso())


class _Lanza(InMemoryMetrics):
    def event_consumed(self, *a):
        raise RuntimeError("métrica rota")

    event_published = handler_duration = consumer_pending = event_dlq = event_consumed


def test_una_metrica_que_lanza_no_manda_nada_a_la_dlq_ni_hace_fallar_publish(plazo_corto):
    async def caso():
        async with servidor() as srv, crudo(srv) as nc:
            async with bus(srv, metrics=_Lanza(), on_dlq=lambda i: 1 / 0) as b:
                vistos = []
                await b.subscribe(SUBJECT, _apunta(vistos))
                await _publica(b, 0, 3)
                await until(lambda: len(vistos) == 3)
                await asyncio.sleep(2.5)
                await _sin_pendientes(nc)
                assert len(vistos) == 3 and await cuantos(nc, DLQ_STREAM) == 0

    asyncio.run(caso())


@pytest.mark.parametrize("sumidero", [None, _Lanza()])
def test_un_ack_que_no_sale_no_es_un_fallo_del_handler(monkeypatch, plazo_corto, sumidero):
    from nats.aio.msg import Msg

    real, fallos = Msg.ack, []

    async def ack(self):
        if not fallos:
            fallos.append(1)
            raise ConnectionResetError("se cortó al confirmar")
        await real(self)

    monkeypatch.setattr(Msg, "ack", ack)

    async def caso():
        async with servidor() as srv, crudo(srv) as nc:
            async with bus(srv, metrics=sumidero) as b:
                vistos = []
                await b.subscribe(SUBJECT, _apunta(vistos))
                await _publica(b, 0, 1)
                await until(lambda: len(vistos) == 2, 10, "la reentrega")
                await _sin_pendientes(nc)
                assert await cuantos(nc, DLQ_STREAM) == 0

    asyncio.run(caso())


def test_desuscribirse_desde_el_handler_no_se_bloquea():
    async def caso():
        async with servidor() as srv, bus(srv) as b, crudo(srv) as nc:
            vistos, subs = [], []

            async def handler(event, ctx):
                await subs[0].unsubscribe()
                vistos.append(event.data["n"])

            subs.append(await b.subscribe(SUBJECT, handler))
            await _publica(b, 0, 2)
            await until(lambda: vistos, 5)
            await asyncio.sleep(0.3)
            assert vistos == [0]
            info = await nc.jetstream().consumer_info(STREAM, DURABLE)
            assert info.ack_floor.consumer_seq >= 1  # el que se procesó quedó confirmado

    asyncio.run(caso())


def test_un_handler_colgado_no_impide_parar(monkeypatch):
    monkeypatch.setattr(flux.pull, "SHUTDOWN_WAIT_S", 0.5)

    async def caso():
        registro = Registro()
        async with servidor() as srv, bus(srv, logger=registro.logger) as b:
            vistos = []
            await b.subscribe(SUBJECT, _apunta(vistos, 60))
            await _publica(b, 0, 1)
            await until(lambda: vistos)
            await asyncio.wait_for(b.close(), 5)
            assert registro.dice("sigue en marcha")

    asyncio.run(caso())


def test_un_handler_que_no_es_una_funcion_se_rechaza_al_suscribirse():
    async def caso():
        async with servidor() as srv, crudo(srv) as nc, bus(srv) as b:
            with pytest.raises(TypeError, match="debe ser una función, y llegó dict"):
                await b.subscribe(SUBJECT, {"durable": "x"})
            assert await nc.jetstream().streams_info() == []

    asyncio.run(caso())


@pytest.mark.parametrize(
    ("clase", "motivo"),
    [
        ("internal", "ms: la tarjeta 4111 no vale"),
        ("confidential", "ms: KeyErrorPropio (el mensaje se omite: el evento es confidential)"),
    ],
)
def test_el_aviso_de_un_reintento_dice_el_motivo_sin_copiar_lo_confidencial(clase, motivo):
    class KeyErrorPropio(Exception):
        pass

    async def falla(_evento, _ctx):
        raise KeyErrorPropio("la tarjeta 4111 no vale")

    async def caso():
        registro = Registro()
        async with servidor() as srv, bus(srv, logger=registro.logger, classification=clase) as b:
            await b.subscribe(SUBJECT, falla)
            await _publica(b, 0, 1)
            await until(lambda: registro.dice(motivo), 10, "el motivo")
            assert clase == "internal" or not registro.dice("4111")

    asyncio.run(caso())
