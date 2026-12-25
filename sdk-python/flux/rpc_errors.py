"""
Errores de la capacidad `rpc`.
Contrato normativo: specification/04-errors.md §7, specification/11-request-reply.md §6

La lista de códigos propios es cerrada: seis. Ningún mensaje lleva valores de `data`.
"""

from __future__ import annotations

from .errors import PermanentError, RetryableError

__all__ = [
    "RpcUnavailableError",
    "RpcTimeoutError",
    "StaleRequestError",
    "RpcInvalidReplyError",
    "RpcMessageTooLargeError",
    "InvalidRpcCallError",
    "RpcRetryableError",
    "RpcPermanentError",
]


class RpcUnavailableError(RetryableError):
    """Nadie escucha la operación (`no responders`), o la petición no pudo salir."""

    def __init__(
        self, operation: str, *, motivo: str | None = None, cause: BaseException | None = None
    ) -> None:
        super().__init__(
            f'{motivo}. No se ha enviado la petición a "{operation}".'
            if motivo
            else f'nadie escucha la operación "{operation}": el broker contestó `no responders`. '
            f'¿Está '
            f"arrancado el servicio dueño? ¿Son los de su contrato el nombre y la versión mayor? "
            f"¿Hay un "
            f"respond() para esta operación EXACTA? Es reintentable y falla al instante, sin "
            f"esperar al "
            f"timeout (11-request-reply.md §4.3).",
            code="RPC_UNAVAILABLE",
            cause=cause,
        )
        self.operation = operation


class RpcTimeoutError(RetryableError):
    """No llegó una respuesta a tiempo. Ambiguo: la operación PUEDE haberse ejecutado."""

    def __init__(
        self, operation: str, timeout_ms: int, *, cause: BaseException | None = None
    ) -> None:
        super().__init__(
            f'no llegó una respuesta a "{operation}" en {timeout_ms} ms. La operación PUEDE '
            f'haberse '
            f"ejecutado. Un reintento debe ser seguro: usa `retries` (reutiliza el MISMO id) y que "
            f"quien "
            f"responde deduplique por el id de la petición (11-request-reply.md §4.5). Si es un "
            f"cálculo "
            f"lento, sube `timeout_ms` (máximo 25000).",
            code="RPC_TIMEOUT",
            cause=cause,
        )
        self.operation = operation
        self.timeout_ms = timeout_ms


class StaleRequestError(PermanentError):
    """Firma en `require` y `time` a más de 300 s del reloj de quien responde."""

    def __init__(self, time: str, window_seconds: int, now_iso: str) -> None:
        super().__init__(
            f"la petición lleva `time` {time[:40]!r} y la hora local de quien responde es "
            f"{now_iso}: se "
            f"aleja más de {window_seconds} s (por delante o por detrás). Sincroniza los relojes "
            f"(NTP); "
            f"reintentar la misma petición da lo mismo (11-request-reply.md §7.4).",
            code="STALE_REQUEST",
        )


class RpcInvalidReplyError(PermanentError):
    """Lo que llegó no es la respuesta a esta petición. Es un incidente, no un fallo que esperar."""

    def __init__(
        self,
        operation: str,
        motivo: str,
        *,
        stream_hint: bool = False,
        cause: BaseException | None = None,
    ) -> None:
        pista = (
            'El cuerpo parece el acuse de un stream de JetStream (`{"stream":…,"seq":…}`): algún '
            "stream captura `rpc.>`, contesta a cada petición con su acuse y la guarda. Ejecuta "
            "`flux doctor` (11-request-reply.md §8)."
            if stream_hint
            else "Es un productor roto, un stream mal puesto o algo hostil: reintentar no lo "
            "arregla "
            "(11-request-reply.md §4.3)."
        )
        super().__init__(
            f'lo que llegó como respuesta a "{operation}" no es la respuesta a esta petición: '
            f'{motivo}. '
            f"{pista}",
            code="RPC_INVALID_REPLY",
            cause=cause,
        )
        self.operation = operation
        self.motivo = motivo


class RpcMessageTooLargeError(PermanentError):
    """El mensaje no cabe en el mínimo entre 1 MiB y el `max_payload` del broker."""

    def __init__(self, size: int, limit: int, what: str, operation: str) -> None:
        super().__init__(
            f'la {what} de "{operation}" serializa a {size} bytes y el límite es {limit} (el '
            f'mínimo entre '
            f"1 MiB y el max_payload que anuncia el broker). Aplica claim-check: guarda el "
            f"contenido en un "
            f"almacén de objetos y envía {{ uri, sha256, bytes }}, o pagina con un cursor en "
            f"`data` "
            f"(01-envelope.md §7, 11-request-reply.md §4.4).",
            code="RPC_MESSAGE_TOO_LARGE",
        )
        self.size = size
        self.limit = limit
        self.operation = operation


class InvalidRpcCallError(PermanentError):
    """La llamada o el registro está mal formado y se sabe sin red."""

    def __init__(self, motivo: str, *, cause: BaseException | None = None) -> None:
        super().__init__(
            f"llamada de petición/respuesta inválida: {motivo}",
            code="INVALID_RPC_CALL",
            cause=cause,
        )


class RpcRetryableError(RetryableError):
    """Quien responde contestó `class: retryable`: conserva su `code` y su `retry_after_ms`."""

    def __init__(
        self, operation: str, code: str, message: str, retry_after_ms: int | None = None
    ) -> None:
        super().__init__(message, code=code, retry_after_ms=retry_after_ms)
        self.operation = operation


class RpcPermanentError(PermanentError):
    """Quien responde contestó `class: permanent`, o su respuesta no pasó la firma."""

    def __init__(self, operation: str, code: str, message: str) -> None:
        super().__init__(message, code=code)
        self.operation = operation
