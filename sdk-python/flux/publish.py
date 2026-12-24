"""
Publicar sin dejar la duda a quien llama.
Contrato normativo: specification/03-delivery.md §6
"""

from __future__ import annotations

import asyncio
import random
import time
from typing import Any, Awaitable, Callable, Final

import nats.errors
from nats.js.errors import APIError, NoStreamResponseError

from .errors import PermissionDeniedError, RetryableError

__all__ = ["publish_until_known"]

#: Lo que `publish()` espera a que vuelva la conexión antes de decir que no ha enviado nada.
CONNECT_WAIT_S: float = 5.0
#: Lo que insiste con un acuse perdido: la mitad de `duplicate_window`. Más allá, repetir podría
#: guardar dos copias.
REPEAT_MAX_S: float = 60.0
_ATTEMPT_TIMEOUT_S: Final = 5.0
_STORE_FAILED: Final = 10077

#: Fallos en los que el mensaje no ha salido de este proceso.
_NOT_SENT: Final = (
    nats.errors.OutboundBufferLimitError,
    nats.errors.ConnectionClosedError,
    nats.errors.ConnectionDrainingError,
)
#: El mensaje nunca podrá enviarse.
_UNSENDABLE: Final = tuple(
    getattr(nats.errors, nombre)
    for nombre in ("MaxPayloadError", "BadSubjectError", "BadHeaderError")
    if hasattr(nats.errors, nombre)  # `BadHeaderError` no está en todas las versiones
)


def not_connected(subject: str, cause: BaseException | None = None) -> RetryableError:
    return RetryableError(
        f'sin conexión con el broker: NO se ha publicado nada en "{subject}". Se puede repetir sin '
        f"riesgo (03-delivery.md §6).",
        code="NOT_CONNECTED",
        cause=cause,
    )


async def wait_connected(
    connected: Callable[[], bool], closing: asyncio.Event, deadline: float
) -> bool:
    while not connected() and not closing.is_set() and time.monotonic() < deadline:
        await asyncio.sleep(0.025)
    return connected()


async def publish_until_known(
    send: Callable[[float], Awaitable[Any]],
    *,
    subject: str,
    connected: Callable[[], bool],
    closing: asyncio.Event,
    denied_since: Callable[[str, float], bool],
    log: Callable[..., None],
) -> None:
    """
    Ejecuta `send(timeout)` —un intento, SIEMPRE con los mismos bytes y el mismo `Nats-Msg-Id`— hasta
    saber qué ha pasado.

    Un `publish()` que falla significa «no se ha publicado». La excepción es un acuse que se pierde: el
    evento puede estar guardado, y si la aplicación lo repitiera saldría con otro `id`, que es un
    segundo hecho que nadie puede deduplicar (A-267). Por eso lo repite el SDK.
    """
    inicio = time.monotonic()
    limite = inicio + REPEAT_MAX_S
    #: ¿Ha podido llegar alguna copia al broker? Mientras no, el fallo es «no se ha publicado».
    enviado = False
    intento = 0
    while True:
        plazo = limite if enviado else inicio + CONNECT_WAIT_S
        if not await wait_connected(connected, closing, plazo) or (
            enviado and (closing.is_set() or time.monotonic() >= limite)
        ):
            if not enviado:
                raise not_connected(subject)
            raise _unknown(subject)
        antes = time.monotonic()
        try:
            await send(max(0.05, min(_ATTEMPT_TIMEOUT_S, limite - antes)))
            return
        except asyncio.CancelledError:
            raise
        except _UNSENDABLE:
            raise
        except _NOT_SENT as e:
            if closing.is_set() or isinstance(e, nats.errors.ConnectionClosedError):
                if not enviado:
                    raise not_connected(subject, e) from e
                raise _unknown(subject, e) from e
            await asyncio.sleep(0.025)
        except APIError as e:
            # El broker contestó que NO lo guardó. Un 503 no lo dice (es «ahora no puedo»), salvo
            # el de un límite del stream, que llega con 503 y `err_code` 10077.
            if e.code != 503 or e.err_code == _STORE_FAILED:
                raise
            enviado = True
        except NoStreamResponseError:
            # En el primer intento es que ningún stream captura el subject. Después puede ser el
            # broker todavía arrancando, y no dice nada de la primera copia.
            if not enviado:
                raise
        except Exception as e:
            if denied_since(subject, antes):
                raise PermissionDeniedError(
                    f'el broker denegó publicar en "{subject}": no se ha publicado. Revisa la ACL '
                    f"del servicio (06-security.md §3)."
                ) from e
            enviado = True
            if intento == 0:
                log(
                    "warning",
                    '[flux] publicación en "%s" sin acuse (%r): se repite con el mismo id hasta '
                    "que el broker conteste",
                    subject,
                    e,
                )
        if enviado:
            espera = min(0.1 * 2 ** min(intento, 6), 5.0) + random.random() * 0.25
            await asyncio.sleep(min(espera, max(0.0, limite - time.monotonic())))
            intento += 1
        elif time.monotonic() >= inicio + CONNECT_WAIT_S:
            raise not_connected(subject)


def _unknown(subject: str, cause: BaseException | None = None) -> RetryableError:
    return RetryableError(
        f'la publicación en "{subject}" se quedó sin acuse: PUEDE haberse publicado o no. Para '
        f"repetirla sin crear un segundo hecho hay que conservar el `id`, que este SDK todavía no "
        f"deja fijar: compruébalo en el stream antes de publicar otra vez (03-delivery.md §6).",
        code="PUBLISH_UNKNOWN",
        cause=cause,
    )
