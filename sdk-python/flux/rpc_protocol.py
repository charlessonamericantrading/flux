"""
Petición/respuesta, la parte pura: nombres, sobres y comprobación de la respuesta.
Contrato normativo: specification/11-request-reply.md §2 a §4

Sin reloj, sin UUID y sin red: `id` y `time` se pasan de fuera, y por eso los bytes se pueden
comparar
con los de los demás SDKs.
"""

from __future__ import annotations

import json
import re
import sys
from dataclasses import dataclass
from datetime import datetime
from functools import lru_cache
from typing import Any, Final, Mapping

from .envelope import (
    VALID_CLASSIFICATIONS,
    DataClassification,
    FluxEvent,
    _canonical_time,
    parse_event,
    serialize,
)
from .errors import InvalidDataClassificationError, PoisonError
from .protocol import assert_not_reserved_domain
from .rpc_errors import InvalidRpcCallError, RpcInvalidReplyError

RPC_TIMEOUT_DEFAULT_MS: Final = 5_000
RPC_TIMEOUT_MIN_MS: Final = 1
#: Por debajo del `ack_wait` de 30 s: una llamada hecha desde un handler no provoca su reentrega.
RPC_TIMEOUT_MAX_MS: Final = 25_000
RPC_STALE_WINDOW_SECONDS: Final = 300
RPC_MAX_CONCURRENT_HANDLERS: Final = 256

RPC_ERROR_TYPE: Final = "com.flux.rpc.error.v1"
RPC_ERROR_DATASCHEMA: Final = "https://schemas.internal/system/rpc/error/1.0.0.json"
RPC_SCHEMA_BASE: Final = "https://schemas.internal"
RPC_ERROR_CODE_MAX: Final = 64
RPC_ERROR_MESSAGE_MAX: Final = 1000

#: Se usa SIEMPRE con `fullmatch`: con `$`, Python aceptaría un salto de línea final.
_OPERATION: Final = re.compile(
    r"[a-z0-9]+(-[a-z0-9]+)*\.[a-z0-9]+(-[a-z0-9]+)*\.v[1-9][0-9]{0,3}\.[a-z0-9]+(-[a-z0-9]+)*"
)
_ERROR_CODE: Final = re.compile(r"[A-Z][A-Z0-9]*(_[A-Z0-9]+)*")
_MISSING: Final = object()
#: La forma que ya tiene `now_iso()`: reescribirla costaba varios µs por mensaje.
_CANONICAL: Final = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z")


@dataclass(frozen=True)
class RpcOperation:
    operation: str
    domain: str
    aggregate: str
    major: int
    name: str

    @property
    def subject(self) -> str:
        return f"rpc.{self.operation}"


def parse_rpc_operation(operation: object) -> RpcOperation:
    """El dominio reservado se mira antes que la forma — 11-request-reply.md §2.6."""
    if not isinstance(operation, str):
        raise InvalidRpcCallError(
            "la operación debe ser una cadena `<dominio>.<agregado>.v<major>.<operacion>`, y llegó "
            f"{type(operation).__name__}."
        )
    return _parse_operation(operation)


# Las operaciones de un servicio son pocas y cada petición las mira varias veces. Un fallo no se
# guarda.
@lru_cache(maxsize=256)
def _parse_operation(operation: str) -> RpcOperation:
    assert_not_reserved_domain(operation, "operación")
    if not _OPERATION.fullmatch(operation):
        tokens = operation.split(".")
        if operation != operation.lower():
            porque = (
                "debe ir todo en minúsculas (NATS distingue mayúsculas, y una errata crea un "
                "subject al "
                "que nadie está suscrito, sin error)"
            )
        elif "*" in operation or ">" in operation:
            porque = "no admite comodines (`*`, `>`): se llama o se atiende una operación concreta"
        elif len(tokens) != 4:
            porque = f"debe tener exactamente 4 tokens, tiene {len(tokens)}"
        else:
            porque = (
                "la versión mayor es `v` y un entero de 1 a 4 dígitos sin ceros a la izquierda, y "
                "cada "
                "token va en kebab-case (letras minúsculas, dígitos y guiones)"
            )
        raise InvalidRpcCallError(
            f"la operación {operation[:90]!r} no es válida: {porque}. El nombre es "
            "`<dominio>.<agregado>.v<major>.<operacion>` (el subject sin `rpc.`), con la operación "
            "en "
            "infinitivo: `clientes.cliente.v1.calcular-descuento` (11-request-reply.md §2.2)."
        )
    domain, aggregate, v, name = operation.split(".")
    return RpcOperation(operation, domain, aggregate, int(v[1:]), name)


def resolve_rpc_timeout(timeout_ms: object = _MISSING) -> int:
    """Los milisegundos efectivos: sin valor, 5000. Fuera de rango no se recorta."""
    if timeout_ms is _MISSING:
        return RPC_TIMEOUT_DEFAULT_MS
    # `5000.0` es el entero 5000 en JSON; `True` es subclase de `int` y no es un número aquí.
    entero = (
        not isinstance(timeout_ms, bool)
        and isinstance(timeout_ms, (int, float))
        and timeout_ms == timeout_ms
        and RPC_TIMEOUT_MIN_MS <= timeout_ms <= RPC_TIMEOUT_MAX_MS
        and timeout_ms == int(timeout_ms)
    )
    if not entero:
        llego = (
            str(timeout_ms)[:40]
            if isinstance(timeout_ms, (int, float))
            else f"un valor de tipo {type(timeout_ms).__name__}"
        )
        raise InvalidRpcCallError(
            f"`timeout_ms` debe ser un entero entre {RPC_TIMEOUT_MIN_MS} y {RPC_TIMEOUT_MAX_MS} "
            f"(milisegundos; {RPC_TIMEOUT_DEFAULT_MS} por defecto) y llegó {llego}. No se recorta "
            f"en "
            "silencio. El máximo está por debajo del `ack_wait` de 30 s (11-request-reply.md §4.2)."
        )
    return int(timeout_ms)  # type: ignore[arg-type]


def rpc_subject(operation: str) -> str:
    """El subject de NATS. No es el atributo `subject` del sobre."""
    return parse_rpc_operation(operation).subject


def rpc_request_type(operation: str) -> str:
    p = parse_rpc_operation(operation)
    return f"com.flux.rpc.{p.domain}.{p.aggregate}.{p.name}.request.v{p.major}"


def rpc_reply_type(operation: str) -> str:
    p = parse_rpc_operation(operation)
    return f"com.flux.rpc.{p.domain}.{p.aggregate}.{p.name}.reply.v{p.major}"


def rpc_dataschema(operation: str, side: str, base: str = RPC_SCHEMA_BASE) -> str:
    """Lo que se puede asumir sin bundle: el `<major>.0.0`."""
    p = parse_rpc_operation(operation)
    return f"{base.rstrip('/')}/rpc/{p.domain}/{p.aggregate}/{p.name}/{side}/{p.major}.0.0.json"


# ─── El sobre ────────────────────────────────────────────────────────────────


def require_object(data: object, what: str) -> dict[str, Any]:
    if isinstance(data, dict):
        return data
    if isinstance(data, Mapping):
        return dict(data)
    llego = (
        "null"
        if data is None
        else "un array"
        if isinstance(data, (list, tuple))
        else type(data).__name__
    )
    raise InvalidRpcCallError(
        f"{what} debe ser un objeto JSON en la raíz (ni array ni escalar), para poder añadir "
        f"campos sin "
        f"romper el contrato (01-envelope.md §4); llegó {llego}."
    )


def require_classification(classification: object) -> DataClassification:
    if not isinstance(classification, str) or classification not in VALID_CLASSIFICATIONS:
        raise InvalidDataClassificationError(classification, "rpc")
    return classification  # type: ignore[return-value]


def _required(fields: tuple[tuple[str, object], ...], time: object) -> str:
    """Los atributos que rellena el SDK no llegan vacíos; devuelve `time` canónico."""
    for nombre, valor in fields:
        if not isinstance(valor, str) or valor == "":
            raise InvalidRpcCallError(
                f"`{nombre}` es obligatorio y debe ser una cadena no vacía: lo rellena el SDK "
                "(01-envelope.md §5)."
            )
    canonico = None
    if isinstance(time, str):
        if _CANONICAL.fullmatch(time):
            try:
                datetime.fromisoformat(time)  # un 30 de febrero tiene la forma y no es un instante
                return time
            except ValueError:
                pass
        canonico = _canonical_time(time)
    if canonico is None:
        raise InvalidRpcCallError("`time` debe ser un instante RFC 3339 (01-envelope.md §2.2).")
    return canonico


def build_rpc_request(
    *,
    operation: str,
    data: Any,
    tenantid: str,
    id: str,
    source: str,
    time: str,
    correlationid: str,
    producerversion: str,
    classification: DataClassification,
    aggregate_id: str | None = None,
    causationid: str | None = None,
    dataschema: str | None = None,
    traceparent: str | None = None,
    tracestate: str | None = None,
) -> FluxEvent[Any]:
    p = parse_rpc_operation(operation)
    data = require_object(data, "`data`")
    classification = require_classification(classification)
    time = _required(
        (
            ("id", id),
            ("source", source),
            ("correlationid", correlationid),
            ("tenantid", tenantid),
            ("producerversion", producerversion),
        ),
        time,
    )
    return FluxEvent(
        id=id,
        source=source,
        type=f"com.flux.rpc.{p.domain}.{p.aggregate}.{p.name}.request.v{p.major}",
        time=time,
        dataschema=dataschema if dataschema is not None else rpc_dataschema(operation, "request"),
        subject=aggregate_id,
        correlationid=correlationid,
        tenantid=tenantid,
        producerversion=producerversion,
        dataclassification=classification,
        causationid=causationid,
        partitionkey=aggregate_id,
        traceparent=traceparent,
        tracestate=tracestate,
        data=data,
    )


@dataclass(frozen=True)
class RpcRequestRef:
    """Lo que la respuesta hereda de la petición."""

    operation: str
    id: str
    correlationid: str
    tenantid: str
    subject: str | None = None
    partitionkey: str | None = None


def _response(
    request: RpcRequestRef,
    *,
    type: str,
    dataschema: str,
    classification: DataClassification,
    data: Any,
    id: str,
    source: str,
    time: str,
    producerversion: str,
    traceparent: str | None,
) -> FluxEvent[Any]:
    time = _required(
        (
            ("id", id),
            ("source", source),
            ("producerversion", producerversion),
            ("request.id", request.id),
            ("request.correlationid", request.correlationid),
            ("request.tenantid", request.tenantid),
        ),
        time,
    )
    return FluxEvent(
        id=id,
        source=source,
        type=type,
        time=time,
        dataschema=dataschema,
        subject=request.subject,
        correlationid=request.correlationid,
        tenantid=request.tenantid,
        producerversion=producerversion,
        dataclassification=classification,
        causationid=request.id,
        partitionkey=request.partitionkey if request.partitionkey is not None else request.subject,
        traceparent=traceparent,
        data=data,
    )


def build_rpc_reply(
    *,
    request: RpcRequestRef,
    data: Any,
    id: str,
    source: str,
    time: str,
    producerversion: str,
    classification: DataClassification,
    dataschema: str | None = None,
    traceparent: str | None = None,
) -> FluxEvent[Any]:
    """Hereda `correlationid`, `tenantid`, `subject` y `partitionkey`; `id` es NUEVO."""
    p = parse_rpc_operation(request.operation)
    data = require_object(data, "la respuesta")
    classification = require_classification(classification)
    return _response(
        request,
        type=f"com.flux.rpc.{p.domain}.{p.aggregate}.{p.name}.reply.v{p.major}",
        dataschema=dataschema if dataschema is not None else rpc_dataschema(p.operation, "reply"),
        classification=classification,
        data=data,
        id=id,
        source=source,
        time=time,
        producerversion=producerversion,
        traceparent=traceparent,
    )


def rpc_error_data_problem(d: object) -> str | None:
    """
    El primer incumplimiento de `schemas/system/rpc/error/1.0.0.json`, o `None`. A mano porque L3 es
    opcional y esta comprobación no lo es.
    """
    if not isinstance(d, Mapping):
        return "`data` del error no es un objeto"
    desconocidas = [k for k in d if k not in ("class", "code", "message", "retryAfterMs")]
    if desconocidas:
        return (
            f"el error lleva atributos que su esquema no admite ({', '.join(desconocidas)[:100]})"
        )
    if d.get("class") not in ("retryable", "permanent"):
        return "`class` del error debe ser `retryable` o `permanent` (`poison` no viaja)"
    code = d.get("code")
    if (
        not isinstance(code, str)
        or len(code) > RPC_ERROR_CODE_MAX
        or not _ERROR_CODE.fullmatch(code)
    ):
        return (
            "`code` del error debe ser un identificador estable en MAYÚSCULAS y guiones bajos "
            "(máx. 64)"
        )
    message = d.get("message")
    if not isinstance(message, str) or not 1 <= len(message) <= RPC_ERROR_MESSAGE_MAX:
        return "`message` del error debe ser un texto de 1 a 1000 caracteres"
    if "retryAfterMs" in d:
        ms = d["retryAfterMs"]
        if (
            isinstance(ms, bool)
            or not isinstance(ms, (int, float))
            or not 0 <= ms < float("inf")
            or ms != int(ms)
        ):
            return "`retryAfterMs` del error debe ser un entero ≥ 0"
        if d["class"] != "retryable":
            return "`retryAfterMs` solo tiene sentido con `class: retryable`"
    return None


def valid_error_code(code: object) -> bool:
    return (
        isinstance(code, str)
        and len(code) <= RPC_ERROR_CODE_MAX
        and bool(_ERROR_CODE.fullmatch(code))
    )


def build_rpc_error(
    *,
    request: RpcRequestRef,
    error: Mapping[str, Any],
    id: str,
    source: str,
    time: str,
    producerversion: str,
    traceparent: str | None = None,
) -> FluxEvent[Any]:
    """
    `type`, `dataschema` y `internal` son fijos; `data`, en el orden class, code, message,
    retryAfterMs.
    """
    parse_rpc_operation(request.operation)
    problema = rpc_error_data_problem(error)
    if problema:
        raise InvalidRpcCallError(
            f"el error que se iba a contestar no cumple su esquema: {problema}"
        )
    data = {"class": error["class"], "code": error["code"], "message": error["message"]}
    if "retryAfterMs" in error:
        data["retryAfterMs"] = int(error["retryAfterMs"])
    return _response(
        request,
        type=RPC_ERROR_TYPE,
        dataschema=RPC_ERROR_DATASCHEMA,
        classification="internal",
        data=data,
        id=id,
        source=source,
        time=time,
        producerversion=producerversion,
        traceparent=traceparent,
    )


def encode_rpc_message(event: FluxEvent[Any]) -> bytes:
    """Los bytes del mensaje. El límite de tamaño lo pone quien envía."""
    return serialize(event, sys.maxsize)


# ─── La respuesta contra su petición (§4.3) ──────────────────────────────────


def _looks_like_stream_ack(raw: bytes) -> bool:
    try:
        o = json.loads(raw)
        return isinstance(o["stream"], str) and isinstance(o["seq"], int)
    except Exception:
        return False


def check_rpc_reply(
    operation: str, request: FluxEvent[Any], raw: bytes
) -> tuple[FluxEvent[Any], bool]:
    """
    El sobre de lo que llegó y si es un error. Lanza `RpcInvalidReplyError` si no es la respuesta a
    ESTA petición.
    """

    def invalida(motivo: str, cause: BaseException | None = None) -> RpcInvalidReplyError:
        return RpcInvalidReplyError(
            operation, motivo, stream_hint=_looks_like_stream_ack(raw), cause=cause
        )

    try:
        event = parse_event(raw)
    except PoisonError as e:
        raise invalida(f"no es un CloudEvent válido de flux ({e.code})", e) from e
    esperado = rpc_reply_type(operation)
    es_error = event.type == RPC_ERROR_TYPE
    if not es_error and event.type != esperado:
        raise invalida(
            f"su `type` es {event.type[:100]!r} y se esperaba {esperado!r} o {RPC_ERROR_TYPE!r}"
        )
    if event.causationid != request.id:
        visto = str(event.causationid)[:80] if event.causationid is not None else "ninguno"
        raise invalida(f"su `causationid` ({visto!r}) no es el `id` de la petición ({request.id})")
    # Única excepción (§4.3, 4): el error de una petición que quien responde no pudo leer no tiene
    # nada
    # que heredar; la comprobación del `causationid` sigue en pie y es la que lo atribuye.
    ilegible = es_error and event.tenantid == "system" and event.correlationid == event.id
    if not ilegible:
        if event.correlationid != request.correlationid:
            raise invalida("su `correlationid` no es el de la petición")
        if event.tenantid != request.tenantid:
            raise invalida("su `tenantid` no es el de la petición")
    if es_error:
        problema = rpc_error_data_problem(event.data)
        if problema:
            raise invalida(f"el error no cumple su esquema ({problema})")
    return event, es_error
