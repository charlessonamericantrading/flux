"""El código del usuario que lanza no decide qué pasa con un evento (04-errors.md §3.2, A-288)."""

from __future__ import annotations

import asyncio
import gc
import warnings

import pytest

pytest.importorskip("nats", reason="necesita nats-py")

from flux.classify import ClassifierOptions  # noqa: E402
from flux.errors import PermanentError, RetryableError  # noqa: E402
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
ROTO = "el exportador se cayó"


def revienta(*_args):
    raise RuntimeError(ROTO)


async def revienta_despues(*_args):
    await asyncio.sleep(0)
    raise RuntimeError(ROTO)


class _Rotas(InMemoryMetrics):
    pass


for _nombre in [n for n in vars(InMemoryMetrics) if not n.startswith("_") and n != "render"]:
    setattr(_Rotas, _nombre, revienta)


@pytest.mark.parametrize("asincronos", [False, True], ids=["síncronos", "async"])
def test_metricas_avisos_y_reglas_que_lanzan_no_cambian_que_pasa_con_un_evento(asincronos):
    async def caso():
        registro, avisos = Registro(), []
        falla = revienta_despues if asincronos else revienta

        def aviso(nombre):
            def llamar(info):
                avisos.append(nombre)
                return falla()

            return llamar

        metricas = _Rotas()
        if asincronos:
            metricas.event_published = revienta_despues
        async with servidor() as srv:
            async with bus(
                srv,
                metrics=metricas,
                logger=registro.logger,
                on_poison=aviso("poison"),
                on_dlq=aviso("dlq"),
                classifier=ClassifierOptions(rules=(revienta,), unknown_error_policy="permanent"),
            ) as b:
                veces: dict[str, int] = {}

                async def handler(event, ctx):
                    caso_ = event.data["caso"]
                    veces[caso_] = veces.get(caso_, 0) + 1
                    if caso_ == "permanente":
                        raise PermanentError("no existe", code="NO_EXISTE")
                    if caso_ == "desconocido":
                        raise TypeError("sin code")
                    if caso_ == "reintento" and veces[caso_] == 1:
                        raise RetryableError("ocupado", retry_after_ms=500)

                await b.subscribe(SUBJECT, handler)
                for c in ("bien", "permanente", "desconocido", "reintento"):
                    await b.publish(SUBJECT, {"caso": c})
                async with crudo(srv) as nc:
                    js = nc.jetstream()
                    await js.publish(SUBJECT, b"esto no es un evento")

                    esperado = {"bien": 1, "permanente": 1, "desconocido": 1, "reintento": 2}

                    # No basta con «nada pendiente»: el broker cuenta lo recién publicado con retraso.
                    async def resuelto():
                        i = await js.consumer_info(STREAM, DURABLE)
                        return (
                            veces == esperado
                            and len(avisos) == 3
                            and i.num_pending + i.num_ack_pending == 0
                        )

                    for _ in range(200):
                        if await resuelto():
                            break
                        await asyncio.sleep(0.05)
                    assert veces == esperado, registro.lineas
                    assert await cuantos(nc, DLQ_STREAM) == 3, registro.lineas
                    assert await resuelto(), registro.lineas
        assert sorted(avisos) == ["dlq", "dlq", "poison"]
        assert registro.dice(ROTO)
        # Una línea la primera vez y luego una de cada mil, no una por evento.
        for nombre in ("metrics.event_consumed ", "on_dlq ", "la regla 0 "):
            assert sum(nombre in linea for linea in registro.lineas) == 1, (nombre, registro.lineas)

    with warnings.catch_warnings(record=True) as vistos:
        warnings.simplefilter("always")
        asyncio.run(caso())
        gc.collect()
    assert not [w for w in vistos if "never awaited" in str(w.message)]


def test_una_regla_que_lanza_cede_a_la_siguiente_y_una_async_se_rechaza_al_conectar():
    from flux.classify import Classification, ErrorClass

    def segunda(e):
        return Classification(error_class=ErrorClass.PERMANENT, code="LA_SEGUNDA")

    async def regla_async(e):
        return None

    async def caso():
        registro = Registro()
        async with servidor() as srv:
            opciones = ClassifierOptions(rules=(revienta, segunda))
            async with bus(srv, classifier=opciones, logger=registro.logger) as b:
                assert b._classify(TypeError("x")).code == "LA_SEGUNDA"
            with pytest.raises(TypeError, match="regla"):
                async with bus(srv, classifier=ClassifierOptions(rules=(regla_async,))):
                    pass

    asyncio.run(caso())
