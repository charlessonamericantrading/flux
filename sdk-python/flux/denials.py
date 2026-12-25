"""
Las denegaciones de permisos se ven.
Contrato normativo: specification/06-security.md §3.7, 11-request-reply.md §7.1

Cuando una ACL deniega algo, el broker descarta el mensaje y manda un `-ERR 'Permissions Violation …'`
aparte, por la conexión. `nats-py` solo se lo da al `error_cb`: la operación denegada no falla, agota
su plazo. Aquí se reparten esos avisos: `guard` los COMPITE con la respuesta de una operación, `check`
los busca tras un PING/PONG, y los que no tienen a quién fallar (un ack, un pull) van al log.

`nats-py` pasa el texto entero a minúsculas antes de darlo (`protocol/parser.py`): los subjects se
comparan sin mayúsculas, y el del aviso no sirve para volver a publicar en él.
"""

from __future__ import annotations

import asyncio
import re
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Final, Iterator, Literal, TypeVar

from .errors import PermissionDeniedError

__all__ = ["Denial", "DenialHub", "Operation"]

Operation = Literal["publish", "subscribe"]
T = TypeVar("T")

_VIOLATION: Final = re.compile(
    r'permissions violation for (publish|subscription) to "([^"]*)"(?: using queue "([^"]*)")?',
    re.IGNORECASE,
)
#: Denegaciones recordadas. Una respuesta denegada lleva un subject distinto cada vez.
_MAX_SEEN: Final = 1024


@dataclass(frozen=True)
class Denial:
    operation: Operation
    #: En minúsculas, como lo da `nats-py`.
    subject: str
    queue: str | None = None
    at: float = field(default_factory=time.monotonic)

    @classmethod
    def parse(cls, error: object) -> "Denial | None":
        m = _VIOLATION.search(str(error))
        if m is None:
            return None
        return cls("subscribe" if m[1].lower() == "subscription" else "publish", m[2].lower(), m[3])


def _normalize(subject: str) -> str:
    """
    El subject de un ack lleva secuencia y hora, y el de una respuesta es distinto en cada petición: sin
    esto habría una línea de log por mensaje. Solo para el log: el error lleva el subject entero.
    """
    partes = subject.split(".")
    if subject.startswith("$js.ack."):
        return ".".join(partes[:4]) + ".>"
    if subject.startswith("_inbox.") and len(partes) > 3:
        return ".".join(partes[:2]) + ".>"
    return subject


def _consequence(d: Denial) -> str:
    if d.subject.startswith("$js.ack."):
        return " Sin permiso de ack, cada evento se procesa y se REENTREGA, sin fin y sin error."
    if d.subject.startswith("$js.api.consumer.msg.next."):
        return " Sin permiso de pull, el consumidor no recibe nada y parece sano."
    if d.subject.startswith("_inbox.") and d.operation == "publish":
        return (
            " Es la RESPUESTA a una petición: sin `allow_responses` en su ACL no se puede contestar, y "
            "quien llama solo verá un RPC_TIMEOUT (11-request-reply.md §7.2)."
        )
    return ""


class DenialHub:
    """Una por conexión. `handle` es su `error_cb`."""

    def __init__(self, service: str, log: Callable[..., None]) -> None:
        self._service = service
        self._log = log
        self._warned: set[tuple[str, str]] = set()
        self._seen: dict[tuple[str, str], Denial] = {}
        self._watchers: dict[asyncio.Future[Denial], Callable[[Denial], bool]] = {}
        self._listeners: list[Callable[[Denial], None]] = []

    def listen(self, listener: Callable[[Denial], None]) -> None:
        """Se llama con cada denegación mientras viva la conexión: para quien no puede pagar un futuro."""
        self._listeners.append(listener)

    def handle(self, error: object) -> bool:
        """Reparte `error` si es una denegación; si no lo es, devuelve `False` y no hace nada."""
        d = Denial.parse(error)
        if d is None:
            return False
        clave = (d.operation, d.subject)
        self._seen.pop(clave, None)
        self._seen[clave] = d
        if len(self._seen) > _MAX_SEEN:
            del self._seen[next(iter(self._seen))]
        for futuro, match in list(self._watchers.items()):
            if not futuro.done() and match(d):
                futuro.set_result(d)
        for listener in self._listeners:
            listener(d)
        normal = (d.operation, _normalize(d.subject))
        if normal not in self._warned:
            self._warned.add(normal)
            self._log(
                "error",
                '[flux] el broker denegó %s "%s" a "%s": falta ese permiso en su ACL.%s '
                "(06-security.md §3)",
                "publicar en" if d.operation == "publish" else "suscribirse a",
                normal[1],
                self._service,
                _consequence(d),
            )
        return True

    def seen(self, operation: Operation, subject: str, since: float) -> bool:
        """¿Se ha denegado esto desde `since` (`time.monotonic()`)?"""
        d = self._seen.get((operation, subject.lower()))
        return d is not None and d.at >= since

    def check(
        self, operation: Operation, subject: str, since: float, *, hint: str | None = None
    ) -> None:
        """
        Lanza si se ha denegado desde `since`. Es determinista tras DOS `await nc.flush()`: `nats-py`
        espera al `error_cb` antes de leer el PONG, pero escribe el `PING` por delante de lo que aún
        tiene en el búfer, así que con uno solo el PONG puede adelantar al `-ERR`.
        """
        if self.seen(operation, subject, since):
            raise PermissionDeniedError(self._service, operation, subject, hint=hint)

    @contextmanager
    def watch(self, match: Callable[[Denial], bool]) -> Iterator["asyncio.Future[Denial]"]:
        """Un futuro que se cumple con la primera denegación que encaje mientras dure el bloque."""
        futuro: asyncio.Future[Denial] = asyncio.get_running_loop().create_future()
        self._watchers[futuro] = match
        try:
            yield futuro
        finally:
            del self._watchers[futuro]
            futuro.cancel()

    async def guard(
        self,
        operation: Awaitable[T],
        match: Callable[[Denial], bool],
        *,
        subject: str | None = None,
        hint: str | None = None,
    ) -> T:
        """
        El resultado de `operation`, o `PermissionDeniedError` en cuanto el broker deniegue algo que
        encaje. `subject` es el que se cita en el error; sin él, el del aviso (en minúsculas).
        """
        with self.watch(match) as aviso:
            tarea = asyncio.ensure_future(operation)
            try:
                await asyncio.wait({tarea, aviso}, return_when=asyncio.FIRST_COMPLETED)
                if tarea.done():
                    return tarea.result()
                d = aviso.result()
                raise PermissionDeniedError(
                    self._service, d.operation, subject or d.subject, hint=hint
                )
            finally:
                if not tarea.done():
                    await _discard(tarea)

    async def guard_publish(
        self, operation: Awaitable[T], subject: str, *, hint: str | None = None
    ) -> T:
        """`guard` para una petición a un subject exacto."""
        exacto = subject.lower()
        return await self.guard(
            operation,
            lambda d: d.operation == "publish" and d.subject == exacto,
            subject=subject,
            hint=hint,
        )


async def _discard(task: "asyncio.Future[Any]") -> None:
    task.cancel()
    await asyncio.wait({task})
    if not task.cancelled():
        task.exception()  # leída: si no, asyncio la escribe en el log como olvidada
