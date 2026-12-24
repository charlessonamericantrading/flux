"""La DLQ no pierde nada (04-errors.md §3.1) contra un broker real."""

from __future__ import annotations

import asyncio
import re
from dataclasses import replace

import pytest

pytest.importorskip("nats", reason="necesita nats-py")

from nats.js.api import StreamConfig  # noqa: E402

import flux.dlq  # noqa: E402
import flux.protocol  # noqa: E402
from broker import until  # noqa: E402
from flux.envelope import EnvelopeError, _truncate_utf8, build_event, serialize  # noqa: E402
from flux.errors import PermanentError  # noqa: E402
from helpers import (  # noqa: E402
    DLQ_STREAM,
    DLQ_SUBJECT,
    STREAM,
    SUBJECT,
    Registro,
    bus,
    crudo,
    cuantos,
    cuerpo,
    espera_mensajes,
    mensajes,
    servidor,
)


def _falla(event, ctx):
    raise PermanentError("no", code="NO")


def _ajeno(data: str, ident: str = "e-1") -> bytes:
    """Un evento de otro productor, que no respeta el límite de `publish()`."""
    return serialize(
        build_event(
            subject=SUBJECT,
            data={"x": data},
            id=ident,
            source="/test/otro",
            producerversion="1.0.0",
            tenantid="system",
            dataclassification="internal",
            dataschema="https://schemas.internal/x/1.0.0.json",
            correlationid=ident,
        )
    )


async def _dlq_rota(nc) -> None:
    """Un stream de DLQ que no captura el subject: cada publicación falla con «nadie contesta»."""
    await nc.jetstream().add_stream(StreamConfig(name=DLQ_STREAM, subjects=["dlq.otra.cosa"]))


async def _dlq_arreglada(nc) -> None:
    await nc.jetstream().update_stream(
        StreamConfig(name=DLQ_STREAM, subjects=["dlq.pedidos.>"], allow_msg_ttl=True)
    )


def _ultima_entrega(monkeypatch) -> None:
    """Para la DLQ, la primera entrega ya es la última. El durable sigue siendo el de siempre."""
    nuevo = replace(flux.protocol.CONSUMER_DEFAULTS, max_deliver=1)
    monkeypatch.setattr(flux.dlq, "CONSUMER_DEFAULTS", nuevo)


def test_en_la_ultima_entrega_se_insiste_mas_alla_del_plazo_y_no_se_pierde(monkeypatch):
    _ultima_entrega(monkeypatch)
    monkeypatch.setattr(flux.dlq, "NOT_LAST_BUDGET_S", 0.6)
    registro = Registro()

    async def caso():
        async with servidor() as srv, crudo(srv) as nc:
            await _dlq_rota(nc)
            async with bus(srv, logger=registro.logger) as b:
                await b.subscribe(SUBJECT, _falla)
                await b.publish(SUBJECT, {"pedidoId": "p1"})
                await asyncio.sleep(2.5)
                assert registro.dice("ÚLTIMA entrega y JetStream no lo repetirá")
                assert not registro.dice("se reentregará")
                await _dlq_arreglada(nc)
                await espera_mensajes(nc, DLQ_STREAM, timeout=8)
                (copia,) = await mensajes(nc, DLQ_STREAM)
                assert copia.headers["Nats-Msg-Id"].endswith("__pedidos_pedido_v1_creado-1")
                assert registro.dice("guardado en la DLQ al intento")

    asyncio.run(caso())


def test_si_quedan_entregas_se_rinde_al_plazo_y_el_broker_lo_repite(monkeypatch):
    monkeypatch.setattr(flux.dlq, "NOT_LAST_BUDGET_S", 0.6)
    registro = Registro()

    async def caso():
        async with servidor() as srv, crudo(srv) as nc:
            await _dlq_rota(nc)
            async with bus(srv, logger=registro.logger) as b:
                await b.subscribe(SUBJECT, _falla)
                await b.publish(SUBJECT, {"pedidoId": "p1"})
                await until(lambda: registro.dice("se reentregará"), que="el aviso")
                await asyncio.sleep(1.5)
                intentos = [x for x in registro.lineas if "no se pudo publicar en la DLQ" in x]
                assert len(intentos) == 2, intentos  # el primero y el de rendirse
                info = await nc.jetstream().consumer_info(
                    STREAM, "facturacion-api__pedidos_pedido_v1_creado"
                )
                assert info.num_ack_pending == 1  # sin ack ni term

    asyncio.run(caso())


def test_parar_con_la_dlq_caida_en_la_ultima_entrega_termina_y_lo_dice(monkeypatch):
    _ultima_entrega(monkeypatch)
    registro = Registro()

    async def caso():
        async with servidor() as srv, crudo(srv) as nc:
            await _dlq_rota(nc)
            async with bus(srv, logger=registro.logger) as b:
                sub = await b.subscribe(SUBJECT, _falla)
                await b.publish(SUBJECT, {"pedidoId": "p1"})
                await until(lambda: registro.dice("ÚLTIMA"), que="el aviso")
                await asyncio.wait_for(sub.unsubscribe(), 8)
                assert registro.dice("flux dlq rescue")

    asyncio.run(caso())


def test_un_evento_reproducido_que_vuelve_a_fallar_deja_su_segunda_copia():
    async def caso():
        async with servidor() as srv, bus(srv) as b, crudo(srv) as nc:
            await b.subscribe(SUBJECT, _falla)
            evento = await b.publish(SUBJECT, {"pedidoId": "p1"})
            await espera_mensajes(nc, DLQ_STREAM)
            await nc.jetstream().publish(
                SUBJECT, serialize(evento), headers={"Nats-Msg-Id": f"replay-1-{evento.id}"}
            )
            await espera_mensajes(nc, DLQ_STREAM, 2)

    asyncio.run(caso())


def test_publish_rechaza_un_evento_que_no_cabria_en_la_dlq():
    async def caso():
        async with servidor() as srv, bus(srv) as b, crudo(srv) as nc:
            vacio = await b.publish(SUBJECT, {"x": ""})
            hueco = 1_040_384 - len(serialize(vacio))
            await b.publish(SUBJECT, {"x": "a" * hueco})
            with pytest.raises(EnvelopeError, match="1040384"):
                await b.publish(SUBJECT, {"x": "a" * (hueco + 1)})
            assert await cuantos(nc, STREAM) == 2

    asyncio.run(caso())


@pytest.mark.parametrize("max_payload, data", [(None, 1_048_000), (65_536, 64_900)])
def test_un_evento_ajeno_que_no_cabe_se_guarda_sin_data(max_payload, data):
    async def caso():
        async with servidor(max_payload=max_payload) as srv, bus(srv) as b, crudo(srv) as nc:
            await b.subscribe(SUBJECT, _falla)
            original = _ajeno("a" * data)
            await nc.jetstream().publish(SUBJECT, original)
            await espera_mensajes(nc, DLQ_STREAM)
            (copia,) = await mensajes(nc, DLQ_STREAM)
            guardado = cuerpo(copia)
            assert guardado["id"] == "e-1" and guardado["dlqreason"] == "permanent"
            assert guardado["data"] == {
                "omitido": "data",
                "stream": STREAM,
                "seq": 1,
                "bytes": data + len('{"x":""}'),
            }

    asyncio.run(caso())


def test_un_data_que_no_se_puede_volver_a_escribir_se_guarda_como_llego():
    async def caso():
        async with servidor() as srv, bus(srv) as b, crudo(srv) as nc:
            await b.subscribe(SUBJECT, _falla)
            enviado = _ajeno("MARCA").replace(b"MARCA", b"\\ud800")
            await nc.jetstream().publish(SUBJECT, enviado)
            await espera_mensajes(nc, DLQ_STREAM)
            (copia,) = await mensajes(nc, DLQ_STREAM)
            assert copia.data.endswith(b',"data":{"x":"\\ud800"}}') and enviado.endswith(b'{"x":"\\ud800"}}')

    asyncio.run(caso())


@pytest.mark.parametrize("max_payload", [None, 4096])
def test_un_poison_enorme_tambien_cabe(max_payload):
    async def caso():
        async with servidor(max_payload=max_payload) as srv, bus(srv) as b, crudo(srv) as nc:
            await b.subscribe(SUBJECT, _falla)
            basura = b"\x00" * (max_payload or 900_000)
            await nc.jetstream().publish(SUBJECT, basura)
            await espera_mensajes(nc, DLQ_STREAM)
            (copia,) = await mensajes(nc, DLQ_STREAM)
            assert copia.subject == DLQ_SUBJECT
            assert cuerpo(copia)["data"]["rawBytes"] == len(basura)

    asyncio.run(caso())


def test_nan_es_poison():
    async def caso():
        async with servidor() as srv, bus(srv) as b, crudo(srv) as nc:
            await b.subscribe(SUBJECT, _falla)
            await nc.jetstream().publish(SUBJECT, _ajeno("MARCA").replace(b'"MARCA"', b"NaN"))
            await espera_mensajes(nc, DLQ_STREAM)
            (copia,) = await mensajes(nc, DLQ_STREAM)
            assert cuerpo(copia)["dlqreason"] == "poison"

    asyncio.run(caso())


@pytest.mark.parametrize(
    "texto, queda",
    [
        ("a" * 1023 + "é", "a" * 1023),
        ("a" * 1021 + "😀b", "a" * 1021),
        ("a" * 1022 + "é", "a" * 1022 + "é"),
    ],
)
def test_dlqerror_se_corta_en_bytes_sin_partir_caracteres(texto, queda):
    assert _truncate_utf8(texto, 1024) == queda


def test_un_evento_firmado_por_otro_lenguaje_llega_a_la_dlq_con_los_mismos_bytes():
    """A-296: otro SDK escribe `4995.00`. Python lo reescribía: firma inválida y otros bytes en la DLQ."""
    pytest.importorskip("cryptography", reason="necesita flux-sdk[signing]")
    from cryptography.hazmat.primitives.serialization import load_pem_private_key

    from flux.signing import SigningOptions, _b64url, generate_key_pair

    par = generate_key_pair()
    clave = load_pem_private_key(par.private_key_pem.encode(), password=None)
    data = '{"precio":4995.00,"b":1,"10":1E5,"cero":-0.0,"barra":"\\/"}'

    def firmado(ident: str, enviado: str) -> bytes:
        sobre = serialize(
            replace(
                build_event(
                    subject=SUBJECT, data={}, id=ident, source="/test/pedidos-api",
                    producerversion="1.0.0", tenantid="system", dataclassification="internal",
                    dataschema="https://schemas.internal/x/1.0.0.json", correlationid=ident,
                ),
                signkeyid="pedidos-api-1",
            )
        ).decode()[: -len(',"data":{}}')]
        firma = _b64url(clave.sign(f'{sobre},"data":{data}}}'.encode()))
        return f'{sobre},"signature":"{firma}","data":{enviado}}}'.encode()

    async def caso():
        opciones = SigningOptions(public_keys={"pedidos-api-1": par.public_key_pem}, verify="require")
        async with servidor() as srv, bus(srv, signing=opciones) as b, crudo(srv) as nc:
            await b.subscribe(SUBJECT, _falla)
            original = firmado("e-1", data)
            await nc.jetstream().publish(SUBJECT, original)
            await espera_mensajes(nc, DLQ_STREAM, 1)
            await nc.jetstream().publish(SUBJECT, firmado("e-2", data.replace("4995.00", "4995.0")))
            await espera_mensajes(nc, DLQ_STREAM, 2)
            bueno, malo = await mensajes(nc, DLQ_STREAM)
            assert cuerpo(bueno)["dlqreason"] == "permanent"
            assert cuerpo(malo)["dlqreason"] == "poison"
            sin_dlq = re.sub(r'"dlqreason".*?"dlqtime":"[^"]*",', "", bueno.data.decode())
            assert sin_dlq.encode() == original, "sin las dlq*, el original byte a byte"

    asyncio.run(caso())
