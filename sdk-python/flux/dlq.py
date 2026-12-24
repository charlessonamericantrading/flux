"""
Guardar un mensaje muerto sin perderlo.
Contrato normativo: specification/04-errors.md §3.1
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import replace
from typing import Any, Awaitable, Callable, Final

from .envelope import FluxEvent, serialize
from .protocol import CONSUMER_DEFAULTS, MAX_MESSAGE_BYTES

__all__ = ["dlq_msg_id", "dlq_limit", "fit_dlq_event", "store_in_dlq"]

_RETRY_MIN_S: Final = 0.25
_RETRY_MAX_S: Final = 5.0
#: En una entrega que no es la última basta con esto: si la DLQ sigue sin contestar, se reentrega.
NOT_LAST_BUDGET_S: float = 15.0
#: Lo que ocupan las cabeceras además del `Nats-Msg-Id`: versión, nombres y `Nats-TTL`.
_HEADER_ROOM: Final = 128


def dlq_msg_id(event_id: str, consumer: str, stream_seq: int) -> str:
    """
    Lleva la **secuencia** del mensaje: sin ella, un evento reproducido que vuelve a fallar en menos
    de 2 minutos se descarta por duplicado del primero y su segundo fallo no queda en ninguna parte.
    """
    return f"dlq-{event_id}-{consumer}-{stream_seq}"


def dlq_limit(msg_id: str, max_payload: int | None) -> int:
    """Lo que puede medir el cuerpo: el broker cuenta las cabeceras dentro de `max_payload` (A-278)."""
    tope = min(MAX_MESSAGE_BYTES, max_payload or MAX_MESSAGE_BYTES)
    return tope - _HEADER_ROOM - len(msg_id.encode("utf-8"))


def fit_dlq_event(
    event: FluxEvent[Any], *, stream: str, seq: int, msg_id: str, max_payload: int | None
) -> bytes:
    """
    Los bytes que van a la DLQ. Si con las extensiones `dlq*` ya no cabe, se guarda sin `data`, con
    la referencia a dónde está el original. Un `data` que no se puede volver a escribir (un carácter
    suelto de un par UTF-16, un número fuera de rango) se trata igual: la copia no puede fallar siempre.
    """
    try:
        payload = serialize(event)
        if len(payload) <= dlq_limit(msg_id, max_payload):
            return payload
    except ValueError:
        pass
    try:
        ocupa = len(_json_bytes(event.data))
    except ValueError:
        ocupa = 0
    referencia = {"omitido": "data", "stream": stream, "seq": seq, "bytes": ocupa}
    return serialize(replace(event, data=referencia))


def _json_bytes(data: Any) -> bytes:
    return json.dumps(data, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


async def store_in_dlq(
    store: Callable[[], Awaitable[None]],
    *,
    que: str,
    attempt: int,
    stopped: asyncio.Event,
    log: Callable[..., None],
) -> bool:
    """
    Publica en la DLQ insistiendo, mientras quien llama mantiene vivo el mensaje con `WIP`. Devuelve
    si lo consiguió.

    En la **última** entrega JetStream no va a repetir: no confirmar y esperar es perder el evento
    (A-268). Ahí se insiste hasta conseguirlo o hasta que el servicio se pare, y ese consumo no avanza
    mientras tanto: parar es mejor que perder.
    """
    ultima = attempt >= CONSUMER_DEFAULTS.max_deliver
    inicio = time.monotonic()
    intento = 0
    while True:
        intento += 1
        try:
            await store()
            if intento > 1:
                log("warning", "[flux] %s: guardado en la DLQ al intento %d.", que, intento)
            return True
        except Exception as e:
            rendirse = stopped.is_set() or (
                not ultima and time.monotonic() - inicio >= NOT_LAST_BUDGET_S
            )
            if intento == 1 or intento % 10 == 0 or rendirse:
                if not ultima:
                    consecuencia = "El mensaje NO se termina; se reentregará."
                elif rendirse:
                    consecuencia = (
                        "Era la ÚLTIMA entrega y el servicio se está parando: JetStream no lo "
                        "repetirá. Recupéralo con `flux dlq rescue`."
                    )
                else:
                    consecuencia = (
                        "Es la ÚLTIMA entrega y JetStream no lo repetirá: se sigue intentando, y "
                        "este consumo no avanza hasta conseguirlo."
                    )
                log(
                    "error",
                    "[flux] no se pudo publicar en la DLQ %s (intento %d): %s. %s",
                    que,
                    intento,
                    e,
                    consecuencia,
                )
            if rendirse:
                return False
            espera = min(_RETRY_MAX_S, _RETRY_MIN_S * 2 ** min(intento - 1, 5))
            try:
                await asyncio.wait_for(stopped.wait(), espera)
            except (asyncio.TimeoutError, TimeoutError):
                pass
