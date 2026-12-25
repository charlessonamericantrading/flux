"""
El bucle de consumo. Contrato normativo: specification/03-delivery.md §2.3 y §2.5

Por qué no `fetch()` de `nats-py`: no dice cuándo devolver lo que aún viaja, y `ack_wait` corre desde
que el mensaje **sale del broker**. Aquí se pide por lotes que quepan en ~1 s de trabajo, TODO lo que
se tiene en la mano mantiene vivo su plazo con `WIP`, y lo que se deja de atender se devuelve con `nak`.
"""

from __future__ import annotations

import asyncio
import contextvars
import json
import time
from collections import deque
from dataclasses import dataclass
from functools import partial
from typing import Any, Awaitable, Callable, Final, Literal

import nats
from nats.aio.msg import Msg
from nats.js import JetStreamContext
from nats.js.api import ConsumerConfig

from . import protocol

__all__ = ["Disposition", "PullLoop", "next_batch"]

_MAX_BATCH: Final = 100
_TARGET_BATCH_S: Final = 1.0
#: Cuánto guarda el broker una petición sin contestar, y cada cuánto avisa de que la tiene.
_EXPIRES_S: float = 10.0
_HEARTBEAT_S: float = 4.0
#: Sin señales de una petición durante este tiempo, se da por perdida (A-285: 15 s como mucho).
_LOST_S: float = 10.0
#: Lo que se espera, al dejar de pedir, a los mensajes que el broker ya envió.
_IN_FLIGHT_WAIT_S: Final = 2.0
#: Tope de la parada ordenada — `protocol.json` → `consumer.shutdown.maxWaitMs`.
SHUTDOWN_WAIT_S: float = 25.0

#: El bucle que ejecuta el código actual: quien se para desde su handler no debe esperarse a sí mismo.
_CURRENT: contextvars.ContextVar["PullLoop | None"] = contextvars.ContextVar(
    "flux_pull_loop", default=None
)


@dataclass(frozen=True)
class Disposition:
    """
    Qué hacer con un mensaje cuando su despacho termina. Lo ejecuta el bucle, cuando el mensaje ya no
    está «en la mano»: ningún `WIP` debe salir después de un `nak`, que anularía su retraso.
    """

    action: Literal["ack", "nak", "term", "leave"]
    delay_s: float | None = None
    #: Métricas y avisos: van DESPUÉS de confirmar y fuera de lo que clasifica errores (A-287).
    after: Callable[[], None] | None = None


def next_batch(average_s: float | None) -> int:
    """Lo que cabe en ~1 s de trabajo; 1 mientras no se sepa cuánto tarda el handler."""
    if average_s is None:
        return 1
    return max(1, min(_MAX_BATCH, int(_TARGET_BATCH_S / max(average_s, 1e-6))))


@dataclass(eq=False)
class _Request:
    left: int
    reconnects: int
    last_seen: float
    sub: Any = None
    done: bool = False
    fault: str | None = None
    closed: bool = False


class PullLoop:
    def __init__(
        self,
        *,
        nc: nats.NATS,
        js: JetStreamContext,
        stream: str,
        durable: str,
        subject: str,
        dispatch: Callable[[Msg, asyncio.Event], Awaitable[Disposition]],
        verify: Callable[[ConsumerConfig], None],
        log: Callable[..., None],
        matches: Callable[[str], bool] | None = None,
    ) -> None:
        self._nc = nc
        self._js = js
        self._stream = stream
        self._durable = durable
        self._subject = subject
        #: ¿Es del filtro del durable? Con comodines (estado), la igualdad no basta.
        self._matches = matches or subject.__eq__
        self._dispatch = dispatch
        self._verify = verify
        self._log = log
        self.stopped = asyncio.Event()
        #: La primera petición de mensajes ya ha salido: si el broker la deniega, ya puede saberse.
        self.opened = asyncio.Event()
        self._held: deque[Msg] = deque()
        self._active: Msg | None = None
        self._request: _Request | None = None
        #: La primera petición ya está escrita: hasta entonces no hay nada que el broker deniegue.
        self.opened = asyncio.Event()
        self._wake = asyncio.Event()
        self._average: float | None = None
        #: Fallos seguidos sin una petición atendida: es lo que espacia las reaperturas.
        self._faults = 0
        self._task: asyncio.Task[None] | None = None
        self._wip: asyncio.Task[None] | None = None
        self._stopping: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name=f"flux-pull:{self._durable}")
        self._wip = asyncio.create_task(self._keep_alive(), name=f"flux-wip:{self._durable}")

    # ─── recepción ────────────────────────────────────────────────────────────

    async def _open(self, size: int) -> None:
        request = _Request(
            left=size, reconnects=self._nc.stats["reconnects"], last_seen=time.monotonic()
        )
        inbox = self._nc.new_inbox()
        request.sub = await self._nc.subscribe(
            inbox,
            cb=partial(self._on_msg, request),
            pending_msgs_limit=1_000,
            pending_bytes_limit=256 * 1024 * 1024,
        )
        self._request = request
        if self.stopped.is_set():
            return
        body = {
            "batch": size,
            "expires": int(_EXPIRES_S * 1e9),
            "idle_heartbeat": int(_HEARTBEAT_S * 1e9),
        }
        await self._nc.publish(
            f"$JS.API.CONSUMER.MSG.NEXT.{self._stream}.{self._durable}",
            json.dumps(body).encode(),
            reply=inbox,
        )
        self.opened.set()

    async def _on_msg(self, request: _Request, m: Msg) -> None:
        request.last_seen = time.monotonic()
        if m.reply.startswith("$JS.ACK."):
            if self.stopped.is_set() or request.closed:
                await self._give_back(m)  # llegó tarde: que lo tome otro ya y no dentro de 30 s
            elif not self._matches(m.subject):
                # El durable se recreó con otro filtro entre dos peticiones: no es de este handler.
                await self._give_back(m)
                request.fault = f"llegó un mensaje de {m.subject}, que no es {self._subject}"
                request.done = True
            else:
                request.left -= 1
                self._faults = 0
                self._held.append(m)
        else:
            headers = m.headers or {}
            status = headers.get("Status")
            if status in ("404", "408"):
                request.done = True
                self._faults = 0
            elif status not in (None, "100"):
                request.fault = f"el broker contestó {status}: {headers.get('Description', '')}"
                request.done = True
        self._wake.set()

    async def _give_back(self, m: Msg) -> None:
        try:
            await m.nak()
        except Exception:  # sin conexión no hay a quién devolverlo: caducará su ack_wait
            pass

    async def _abandon(self) -> None:
        """
        Deja de pedir y devuelve lo que el broker ya había enviado: baja, un viaje de ida y vuelta sin
        dejar de escuchar y, **después** de la baja, `nak` desde `_on_msg` (A-274).

        `drain()` solo no vale: `nats-py` escribe el `PING` **por delante** de lo que aún tiene en el
        búfer, así que su respuesta puede llegar antes de que el broker haya visto la baja y lo que
        entregue entre medias se descarta. El primer `flush()` saca la baja; el segundo es la barrera.
        """
        request, self._request = self._request, None
        if request is None or request.sub is None:
            return
        request.closed = True
        try:
            if self._nc.is_connected:
                await asyncio.wait_for(self._unsubscribe_and_listen(request.sub), _IN_FLIGHT_WAIT_S)
            else:
                await request.sub.unsubscribe()
        except Exception as e:
            self._log("debug", "[flux] al dejar de pedir en %s: %r", self._durable, e)

    async def _unsubscribe_and_listen(self, sub: Any) -> None:
        await self._nc._send_unsubscribe(sub._id)  # baja sin dejar de encaminar lo que llegue
        await self._nc.flush()
        await self._nc.flush()
        await sub.drain()

    async def _end_request(self) -> None:
        """Una petición servida o caducada: ya no puede llegar nada más por ella."""
        request, self._request = self._request, None
        if request is not None:
            request.closed = True
            try:
                await request.sub.unsubscribe()
            except Exception:
                pass

    # ─── el bucle ─────────────────────────────────────────────────────────────

    async def _run(self) -> None:
        _CURRENT.set(self)
        while not self.stopped.is_set():
            self._wake.clear()
            try:
                await self._step()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if self._nc.is_closed:
                    self._log(
                        "error",
                        "[flux] %s deja de consumir: la conexión se cerró sin pedirlo (%s)",
                        self._durable,
                        e,
                    )
                    return
                await self._abandon()
                if self._nc.is_connected:
                    await self._reopen(f"{type(e).__name__}: {e}")
                else:
                    await self._pause(0.1)

    async def _step(self) -> None:
        if self._held:
            await self._one(self._held.popleft())
            return
        if not self._nc.is_connected:
            if self._nc.is_closed:
                raise nats.errors.ConnectionClosedError
            await self._abandon()
            await self._pause(0.1)
            return
        request = self._request
        if request is None:
            await self._open(next_batch(self._average))
        elif request.done or request.left <= 0:
            await self._end_request()
            if request.fault:
                await self._reopen(request.fault)
        elif request.reconnects != self._nc.stats["reconnects"]:
            await self._abandon()  # el broker olvida las peticiones al reconectar
        elif time.monotonic() - request.last_seen > _LOST_S:
            await self._abandon()
            await self._reopen(f"una petición lleva {_LOST_S:.0f} s sin ninguna respuesta")
        else:
            await self._pause(0.5, self._wake)

    async def _one(self, m: Msg) -> None:
        self._active = m
        inicio = time.monotonic()
        try:
            disposition = await self._dispatch(m, self.stopped)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            # Ni ack ni term: se reentrega. Un bucle muerto con la conexión viva parece sano.
            self._log("error", "[flux] fallo inesperado despachando %s: %s", self._subject, e)
            disposition = Disposition("leave")
        finally:
            self._active = None
        try:
            if disposition.action == "ack":
                await m.ack()
            elif disposition.action == "nak":
                await m.nak(delay=disposition.delay_s)
            elif disposition.action == "term":
                await m.term()
        except Exception as e:
            self._log(
                "warning",
                "[flux] el %s de un mensaje de %s no salió (%s): se reentregará",
                disposition.action,
                self._subject,
                e,
            )
        if disposition.after is not None:
            try:
                disposition.after()
            except Exception as e:
                self._log("warning", "[flux] fallo en una métrica o aviso de %s: %s", self._subject, e)
        tardo = time.monotonic() - inicio
        # Un handler que de pronto se vuelve lento pesa entero y enseguida; uno que se acelera,
        # poco a poco: pedir de más es lo que cuesta caro.
        if self._average is None or tardo > self._average:
            self._average = tardo
        else:
            self._average = (self._average * 4 + tardo) / 5

    async def _keep_alive(self) -> None:
        """`WIP` cada ack_wait/2 por TODO lo que hay en la mano, no solo por lo que se ejecuta."""
        while True:
            await asyncio.sleep(protocol.seconds(protocol.CONSUMER_DEFAULTS.ack_wait_ms) / 2)
            en_mano = [m for m in (self._active, *self._held) if m is not None]
            for m in en_mano:
                if m is not self._active and all(m is not h for h in self._held):
                    continue  # se resolvió mientras se avisaba de los anteriores
                try:
                    await m.in_progress()
                except Exception:
                    pass

    async def _reopen(self, causa: str) -> None:
        """
        El consumo se ha interrumpido con la conexión viva: el durable se borró, el stream cambió de
        líder, JetStream no contesta… Se vuelve a abrir con espera creciente y **diciéndolo**.
        """
        texto = causa.lower()
        borrado = "consumer deleted" in texto or "503" in texto or "consumer not found" in texto
        self._log(
            "warning",
            "[flux] el durable %s se borró o dejó de contestar (%s): se vuelve a abrir el consumo"
            if borrado
            else "[flux] se interrumpió el consumo de %s (%s): se vuelve a abrir",
            self._durable,
            causa,
        )
        self._faults += 1
        if self._faults > 1:
            await self._pause(min(5.0, 0.1 * 2 ** min(self._faults - 2, 6)))
        intento, motivo = 0, causa
        while not self.stopped.is_set() and not self._nc.is_closed:
            intento += 1
            if self._nc.is_connected:
                try:
                    info = await self._js.consumer_info(self._stream, self._durable)
                    self._verify(info.config)
                    self._log(
                        "warning", "[flux] consumo de %s reabierto (intento %d)", self._durable, intento
                    )
                    return
                except Exception as e:
                    # La primera vez, cada 10 y siempre que la causa cambie: un durable recreado
                    # con otra configuración no es «aún no existe».
                    if intento == 1 or intento % 10 == 0 or str(e) != motivo:
                        motivo = str(e)
                        self._log(
                            "warning",
                            "[flux] no se pudo reabrir el consumo de %s (intento %d): %s",
                            self._durable,
                            intento,
                            e,
                        )
            await self._pause(min(5.0, 0.1 * 2 ** min(intento - 1, 6)))

    async def _pause(self, segundos: float, despierta: asyncio.Event | None = None) -> None:
        """Espera que la parada interrumpe (`despierta` por defecto es `stopped`)."""
        try:
            await asyncio.wait_for((despierta or self.stopped).wait(), segundos)
        except (asyncio.TimeoutError, TimeoutError):
            pass

    # ─── parada ───────────────────────────────────────────────────────────────

    async def stop(self) -> None:
        """
        No pide más, devuelve lo que tenía sin empezar y espera al handler en curso y a su `ack`.
        Con tope: un handler colgado no debe impedir un despliegue.
        """
        if self._stopping is None:
            self._stopping = asyncio.create_task(self._stop(_CURRENT.get() is self))
        if _CURRENT.get() is not self:
            await asyncio.shield(self._stopping)

    async def _stop(self, desde_el_handler: bool) -> None:
        self.stopped.set()
        self._wake.set()
        await self._abandon()
        while self._held:
            await self._give_back(self._held.popleft())
        if self._task is not None:
            hechas, _ = await asyncio.wait({self._task}, timeout=SHUTDOWN_WAIT_S)
            if not hechas:
                self._log(
                    "warning",
                    "[flux] el handler de %s sigue en marcha %.0f s después de pedir la parada: se "
                    "cancela. Si no llegó a confirmarse, el mensaje se reentregará",
                    self._subject,
                    SHUTDOWN_WAIT_S,
                )
                self._task.cancel()
                await asyncio.wait({self._task}, timeout=1)
        if self._wip is not None:
            self._wip.cancel()
        if self._nc.is_connected:
            try:
                await self._nc.flush(timeout=2)
            except Exception:
                pass
