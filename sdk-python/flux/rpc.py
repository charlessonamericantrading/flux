"""
Petición/respuesta: `bus.request` y `bus.respond`.
Contrato normativo: specification/11-request-reply.md, specification/04-errors.md §7

Core NATS, sin stream ni DLQ: si nadie escucha, quien llama lo sabe en milisegundos. Los sobres los
construye `rpc_protocol.py`; aquí está lo que habla con el broker.

Medido con `nats-py` 2.17 contra nats-server 2.14.5:

- `nc.request` a un subject denegado agota su plazo: la denegación solo llega al `error_cb`. Por eso
  el
  aviso cancela la tarea que espera la respuesta (ver `_on_denial`).
- `no responders` llega como `NoRespondersError` en ~1 ms: `headers` y `no_responders` van en
  CONNECT.
- Una suscripción denegada no lanza: el aviso ya está tras DOS `flush()` (con uno, por TLS, no).
- `sub.drain()` espera a lo que ya viaja y a que el callback termine, no a las tareas que este
  lanzó.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import time
import unicodedata
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Final, Mapping

import nats.errors
from nats.aio.msg import Msg

from .context import active_traceparent, context_from_event, current_context, use_context
from .denials import Denial
from .envelope import DataClassification, EnvelopeError, FluxEvent, now_iso, parse_event
from .metrics import NoMetrics
from .errors import (
    ErrorClass,
    PermanentError,
    PermissionDeniedError,
    PoisonError,
    RetryableError,
)
from .protocol import MAX_MESSAGE_BYTES, uuid7
from .rpc_errors import (
    InvalidRpcCallError,
    RpcInvalidReplyError,
    RpcMessageTooLargeError,
    RpcPermanentError,
    RpcRetryableError,
    RpcTimeoutError,
    RpcUnavailableError,
    StaleRequestError,
)
from .rpc_protocol import (
    RPC_ERROR_MESSAGE_MAX,
    RPC_MAX_CONCURRENT_HANDLERS,
    RPC_STALE_WINDOW_SECONDS,
    RPC_TIMEOUT_MAX_MS,
    RpcOperation,
    RpcRequestRef,
    build_rpc_error,
    build_rpc_reply,
    build_rpc_request,
    check_rpc_reply,
    encode_rpc_message,
    parse_rpc_operation,
    require_classification,
    require_object,
    resolve_rpc_timeout,
    rpc_dataschema,
    valid_error_code,
)
from .user_code import unwrapped_sink
from .validation import (
    _FAMILIA,
    SchemaNotFoundError,
    SchemaValidationError,
)

if TYPE_CHECKING:
    from .client import FluxBus

__all__ = ["RpcContext", "RpcHandler", "Responder", "RpcClient", "RpcSchemaError"]

#: Cuánto espera la parada a los handlers en vuelo: el timeout máximo.
RPC_STOP_TIMEOUT_MS: Final = RPC_TIMEOUT_MAX_MS
#: Margen tras dejar de escuchar: en un cluster el interés se propaga de forma asíncrona (A-70).
RPC_STOP_MARGIN_S: Final = 0.025
#: Cola de la suscripción. Llena, `nats-py` descarta y avisa por el `error_cb`: quien llama ve un
#: timeout.
RPC_MAX_PENDING_MSGS: Final = 65_536
RPC_MAX_PENDING_BYTES: Final = 64 * 1024 * 1024
_RETRY_PAUSE_S: Final = 0.05
#: `White_Space` de Unicode: un mensaje así no dice nada.
_BLANK: Final = frozenset(
    "\t\n\v\f\r \u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009"
    "\u200a\u2028\u2029\u202f\u205f\u3000"
)
_REDACTED: Final = frozenset({"confidential", "restricted"})


@dataclass(frozen=True)
class RpcContext:
    """Lo que recibe un handler junto a los datos: el sobre de la petición y lo más usado de él."""

    operation: str
    event: FluxEvent[Any]

    @property
    def id(self) -> str:
        """La clave de deduplicación: una orden puede llegar dos veces."""
        return self.event.id

    @property
    def correlation_id(self) -> str:
        return self.event.correlationid

    @property
    def tenant_id(self) -> str:
        """Es del handler autorizarlo: quien responde no filtra por el tenant de `connect()`."""
        return self.event.tenantid

    @property
    def aggregate_id(self) -> str | None:
        return self.event.subject

    @property
    def time(self) -> str:
        return self.event.time


RpcHandler = Callable[
    [dict[str, Any], RpcContext], "Mapping[str, Any] | Awaitable[Mapping[str, Any]]"
]


class RpcSchemaError(SchemaValidationError):
    """`INVALID_SCHEMA` de una petición o de una respuesta: el mensaje dice de quién es el fallo."""

    def __init__(self, side: str, operation: str, dataschema: str, errors: list[str]) -> None:
        super().__init__(operation, dataschema, errors)
        quien = (
            "El fallo es de quien llama: arregla los datos de la petición, o actualiza su bundle."
            if side == "petición"
            else "El fallo es de quien responde (o los bundles difieren): se despliega primero "
            "quien responde."
        )
        texto = f'la {side} de "{operation}" no cumple {dataschema}: {", ".join(errors)}. {quien}'
        self.args = (texto,)
        self.message = texto
        self.side = side


class Responder:
    """Una operación atendida. Se obtiene con `bus.respond`."""

    def __init__(
        self,
        client: "RpcClient",
        operation: RpcOperation,
        handler: RpcHandler,
        classification: DataClassification | None,
        request_uri: str,
        reply_uri: str,
        max_concurrent: int,
    ) -> None:
        self.operation = operation.operation
        #: El subject EXACTO. Nunca `rpc.<dominio>.>`: convertiría `no responders` en timeout
        #: (A-64).
        self.subject = operation.subject
        self._client = client
        self._handler = handler
        self._classification = classification
        self._request_uri = request_uri
        self._reply_uri = reply_uri
        self._slots = asyncio.Semaphore(max_concurrent)
        self._in_flight: set[asyncio.Task[None]] = set()
        self._sub: Any = None
        self._stopping: asyncio.Task[None] | None = None

    async def stop(self, *, timeout_ms: int = RPC_STOP_TIMEOUT_MS) -> None:
        """
        Parada ordenada (§5.5): deja de escuchar —las peticiones nuevas dan `no responders`— y
        espera,
        como mucho `timeout_ms`, a que lo ya aceptado termine y conteste.
        """
        if self._stopping is None:
            # Quien para desde su propio handler no puede esperarse a sí mismo.
            self._stopping = asyncio.create_task(
                self._stop(timeout_ms / 1000, asyncio.current_task())
            )
        await asyncio.shield(self._stopping)

    async def _stop(self, timeout: float, caller: "asyncio.Task[Any] | None") -> None:
        client = self._client
        client._forget(self)
        limite = time.monotonic() + timeout
        try:
            await asyncio.wait_for(self._sub.drain(), timeout)
        except asyncio.TimeoutError:
            self._sub._stop_processing()  # `drain` cancelado deja viva la tarea que lee
        except (nats.errors.Error, OSError) as e:
            client._log("warning", f'"{self.operation}": no se pudo drenar la suscripción: {e!r}')
        pendientes = self._in_flight - {caller}
        if pendientes:
            _, quedan = await asyncio.wait(pendientes, timeout=max(0.0, limite - time.monotonic()))
            if quedan:
                client._log(
                    "warning",
                    f'"{self.operation}": {len(quedan)} handler(s) siguen en vuelo al vencer la '
                    f'parada; '
                    "quien llamó con menos plazo ya los dio por perdidos.",
                )
        await asyncio.sleep(RPC_STOP_MARGIN_S)

    async def _on_message(self, msg: Msg) -> None:
        # Sin cupo, el callback espera: el resto queda en la cola de la suscripción.
        await self._slots.acquire()
        task = asyncio.create_task(self._client._serve(self, msg))
        self._in_flight.add(task)
        task.add_done_callback(self._done)

    def _done(self, task: "asyncio.Task[None]") -> None:
        self._in_flight.discard(task)
        self._slots.release()


class _Call:
    """Una petición ya validada: `id`, `time` y bytes son los mismos en todos los intentos."""

    __slots__ = ("operation", "subject", "payload", "event", "reply_uri", "timeout_ms", "warned")

    def __init__(
        self, operation: str, payload: bytes, event: FluxEvent[Any], reply_uri: str, timeout_ms: int
    ) -> None:
        self.operation = operation
        self.subject = f"rpc.{operation}"
        self.payload = payload
        self.event = event
        self.reply_uri = reply_uri
        self.timeout_ms = timeout_ms
        #: En `warn`, la petición o la respuesta incumplen su esquema.
        self.warned = False


class RpcClient:
    def __init__(self, bus: "FluxBus") -> None:
        self._bus = bus
        self._responders: dict[str, Responder | None] = {}
        #: Subject de la operación → tareas que esperan su respuesta.
        self._waiting: dict[str, set[asyncio.Task[Any]]] = {}
        self._denied: dict[asyncio.Task[Any], Denial] = {}
        #: (operación, lado) → `dataschema`: el bundle y las opciones no cambian tras conectar.
        self._schemas: dict[tuple[str, str], str] = {}
        #: La denegación del inbox privado y en qué reconexión fue: `nats-py` no vuelve a
        #: suscribirlo.
        self._inbox_denied: tuple[Denial, int] | None = None
        #: El reloj de la ventana de `STALE_REQUEST`.
        self._now = time.time
        # Un sumidero escrito antes de `rpc` no tiene estos métodos.
        sink = unwrapped_sink(bus._metrics)
        self._metric_names = (
            frozenset()
            if isinstance(sink, NoMetrics)
            else frozenset(
                n
                for n in ("rpc_client_request", "rpc_server_request", "rpc_duration")
                if callable(getattr(sink, n, None))
            )
        )
        bus._denials.listen(self._on_denial)

    # ─── lo común ─────────────────────────────────────────────────────────────

    def _log(self, level: str, message: str) -> None:
        self._bus._log(level, "[flux] %s", message)

    def _metric(self, name: str, *args: Any) -> None:
        if name in self._metric_names:
            getattr(self._bus._metrics, name)(*args)

    def _schema_for(self, operation: str, side: str) -> str:
        uri = self._schemas.get((operation, side))
        if uri is None:
            uri = self._schemas[operation, side] = self._find_schema(operation, side)
        return uri

    def _find_schema(self, operation: str, side: str) -> str:
        """El índice `rpc` del bundle (sin red) o `schema_base_url`. Nunca por red."""
        opts = self._bus._opts
        validation = opts.validation
        bundle = validation.bundle if validation is not None else None
        if bundle is not None:
            uri = bundle.rpc.get(operation, {}).get(side)
            if uri:
                return uri
        if opts.schema_base_url:
            return rpc_dataschema(operation, side, opts.schema_base_url)
        if bundle is not None and validation is not None and validation.mode != "off":
            # La URI derivada no está en el bundle: saldrá `SCHEMA_NOT_FOUND`, que es lo que pasa.
            return rpc_dataschema(operation, side)
        raise ValueError(
            f'no hay dataschema para la operación "{operation}" ({side}). Pasa un bundle con el '
            f'índice '
            "`rpc` en `validation.bundle`, o fija `schema_base_url` (connect())."
        )

    def _encode(self, event: FluxEvent[Any], what: str, operation: str) -> bytes:
        """
        Los bytes, firmados si procede, con el tamaño comprobado antes de publicar (§4.4, §5.4).
        """
        limit = min(MAX_MESSAGE_BYTES, self._bus._nc.max_payload or MAX_MESSAGE_BYTES)
        payload = encode_rpc_message(event)
        signer = self._bus._signer
        if signer is not None and len(payload) <= limit:
            try:
                payload = encode_rpc_message(signer.sign(event))
            except EnvelopeError:
                # El firmante serializa con el límite de 1 MiB: en el borde, la firma ya no cabe.
                raise RpcMessageTooLargeError(len(payload) + 200, limit, what, operation) from None
        if len(payload) > limit:
            raise RpcMessageTooLargeError(len(payload), limit, what, operation)
        return payload

    def _check_schema(
        self, event: FluxEvent[Any], operation: str, use: str = "write"
    ) -> Exception | None:
        """Lanza en `strict`; en `warn` devuelve el fallo, ya registrado."""
        validate = self._bus._validate
        if validate is None:
            return None
        return validate(event, operation, use, redact=True)

    # ─── llamar ───────────────────────────────────────────────────────────────

    async def request(
        self,
        operation: str,
        data: Mapping[str, Any],
        *,
        timeout_ms: int | None = None,
        aggregate_id: str | None = None,
        tenant_id: str | None = None,
        classification: DataClassification | None = None,
        retries: int = 0,
    ) -> dict[str, Any]:
        call = self._prepare(
            operation, data, timeout_ms, aggregate_id, tenant_id, classification, retries
        )
        started = time.perf_counter()
        attempt = 0
        outcome: str | None = None
        try:
            while True:
                attempt += 1
                try:
                    result = await self._attempt(call)
                except (RpcUnavailableError, RpcTimeoutError) as e:
                    if attempt > retries:
                        raise
                    if isinstance(e, RpcUnavailableError):
                        await asyncio.sleep(_RETRY_PAUSE_S * attempt)
                    continue
                outcome = "invalid_schema" if call.warned else "ok"
                return result
        except RpcUnavailableError:
            outcome = "unavailable"
            raise
        except RpcTimeoutError:
            outcome = "timeout"
            raise
        except RpcInvalidReplyError:
            outcome = "invalid_reply"
            raise
        except (SchemaValidationError, SchemaNotFoundError):
            outcome = "invalid_schema"
            raise
        except RetryableError as e:
            outcome = "retryable" if isinstance(e, RpcRetryableError) else None
            raise
        except PermanentError:
            outcome = "permanent"
            raise
        finally:
            if outcome is not None:
                self._metric("rpc_client_request", call.operation, outcome)
                self._metric(
                    "rpc_duration", call.operation, "client", time.perf_counter() - started
                )

    def _prepare(
        self,
        operation: str,
        data: Mapping[str, Any],
        timeout_ms: int | None,
        aggregate_id: str | None,
        tenant_id: str | None,
        classification: DataClassification | None,
        retries: int,
    ) -> _Call:
        """Paso 0 de §4.1: validar y construir sin red, en ese orden."""
        bus = self._bus
        p = parse_rpc_operation(operation)
        timeout = resolve_rpc_timeout() if timeout_ms is None else resolve_rpc_timeout(timeout_ms)
        data = require_object(data, "`data`")
        if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
            raise InvalidRpcCallError("`retries` debe ser un entero ≥ 0 (0 por defecto).")
        for nombre, valor in (("aggregate_id", aggregate_id), ("tenant_id", tenant_id)):
            if valor is not None and (not isinstance(valor, str) or valor == ""):
                raise InvalidRpcCallError(f"`{nombre}` debe ser un texto no vacío.")
        classification = require_classification(
            classification if classification is not None else bus._opts.classification
        )

        request_id = uuid7()
        inherited = current_context()
        traceparent = inherited.traceparent if inherited else None
        event = build_rpc_request(
            operation=p.operation,
            data=data,
            # Una llamada hecha desde un handler continúa la cadena: el contexto gana al de
            # connect().
            tenantid=tenant_id
            or (inherited.tenantid if inherited else None)
            or bus._opts.tenant_id
            or "system",
            id=request_id,
            source=bus._source,
            time=now_iso(),
            correlationid=inherited.correlationid if inherited else request_id,
            causationid=inherited.causationid if inherited else None,
            producerversion=bus._opts.version,
            classification=classification,
            aggregate_id=aggregate_id,
            dataschema=self._schema_for(p.operation, "request"),
            traceparent=traceparent or active_traceparent(),
            tracestate=inherited.tracestate if inherited else None,
        )
        reply_uri = self._schema_for(p.operation, "reply")
        try:
            fallo = self._check_schema(event, p.operation)
            payload = self._encode(event, "petición", p.operation)
        except (SchemaValidationError, SchemaNotFoundError) as e:
            self._metric("rpc_client_request", p.operation, "invalid_schema")
            if isinstance(e, SchemaValidationError):
                raise RpcSchemaError("petición", p.operation, e.dataschema, e.errors) from None
            raise
        except RpcMessageTooLargeError:
            self._metric("rpc_client_request", p.operation, "permanent")
            raise
        except (TypeError, ValueError, RecursionError) as e:
            raise InvalidRpcCallError(
                f"`data` no se puede escribir como JSON ({type(e).__name__}).", cause=e
            ) from e
        call = _Call(p.operation, payload, event, reply_uri, timeout)
        call.warned = fallo is not None
        return call

    async def _attempt(self, call: _Call) -> dict[str, Any]:
        msg = await self._send(call)
        event, is_error = check_rpc_reply(call.operation, call.event, msg.data)
        verifier = self._bus._verifier
        if verifier is not None:
            try:
                verifier.check(event)
            except PoisonError as e:
                raise RpcPermanentError(
                    call.operation,
                    e.code or "INVALID_SIGNATURE",
                    f'la respuesta a "{call.operation}" no pasó la verificación de su firma '
                    f'({e.code}): {e}',
                ) from e
        if is_error:
            d = event.data
            if d["class"] == "retryable":
                retry = d.get("retryAfterMs")
                raise RpcRetryableError(
                    call.operation, d["code"], d["message"], None if retry is None else int(retry)
                )
            raise RpcPermanentError(call.operation, d["code"], d["message"])
        if self._bus._validate is not None:
            # Quien responde puede ir un MINOR por delante y se lee en modo lector; si declara otro
            # contrato, se mira contra el propio.
            leida = event
            suya, mia = _FAMILIA.fullmatch(event.dataschema), _FAMILIA.fullmatch(call.reply_uri)
            if not (suya and mia and suya[1] == mia[1]):
                leida = replace(event, dataschema=call.reply_uri)
            try:
                if self._check_schema(leida, call.operation, "read") is not None:
                    call.warned = True
            except SchemaValidationError as e:
                raise RpcSchemaError("respuesta", call.operation, e.dataschema, e.errors) from None
        return event.data

    async def _send(self, call: _Call) -> Msg:
        """
        Publica y espera, lo primero que ocurra: `no responders`, una denegación, la respuesta o el
        timeout.
        """
        nc = self._bus._nc
        service = self._bus._opts.service
        if not nc.is_connected:
            # Sin conexión `nats-py` no guarda nada, y su `request` además olvidaría el futuro.
            raise RpcUnavailableError(call.operation, motivo="sin conexión con el broker")
        if self._inbox_denied is not None:
            denial, reconnects = self._inbox_denied
            if reconnects == nc.stats["reconnects"]:
                # La orden llegaría al dueño y su respuesta no podría volver.
                raise PermissionDeniedError(
                    service, "subscribe", denial.subject, hint=self._hint_caller("subscribe", call)
                )
        task = asyncio.current_task()
        assert task is not None
        cancelling = task.cancelling()
        waiting = self._waiting.get(call.subject)
        if waiting is None:
            waiting = self._waiting[call.subject] = set()
        waiting.add(task)
        msg = None
        try:
            msg = await nc.request(call.subject, call.payload, timeout=call.timeout_ms / 1000)
        except nats.errors.NoRespondersError as e:
            raise RpcUnavailableError(call.operation, cause=e) from e
        except nats.errors.TimeoutError as e:
            raise RpcTimeoutError(call.operation, call.timeout_ms, cause=e) from e
        except (
            nats.errors.OutboundBufferLimitError,
            nats.errors.ConnectionClosedError,
            nats.errors.ConnectionDrainingError,
        ) as e:
            raise RpcUnavailableError(
                call.operation, motivo="sin conexión con el broker", cause=e
            ) from e
        finally:
            waiting.discard(task)
            if not waiting:
                self._waiting.pop(call.subject, None)
            denial = self._denied.pop(task, None) if self._denied else None
            # Sustituye a lo que hubiera salido: la cancelación era nuestra. Si además cancelan
            # desde
            # fuera, manda esa.
            if denial is not None and task.uncancel() <= cancelling:
                raise PermissionDeniedError(
                    service,
                    denial.operation,
                    call.subject if denial.operation == "publish" else denial.subject,
                    hint=self._hint_caller(denial.operation, call),
                )
        return msg

    def _on_denial(self, d: Denial) -> None:
        """Las denegaciones que hacen fallar una petición en curso: su publicación o su inbox."""
        if d.operation == "publish":
            tasks = self._waiting.get(d.subject, ())
        elif d.subject.startswith(self._inbox_prefix()):
            self._inbox_denied = (d, self._bus._nc.stats["reconnects"])
            tasks = [t for waiting in self._waiting.values() for t in waiting]
        else:
            return
        for task in list(tasks):
            if task not in self._denied:
                self._denied[task] = d
                task.cancel()

    def _inbox_prefix(self) -> str:
        prefix = getattr(self._bus._nc, "_inbox_prefix", b"_INBOX")
        return bytes(prefix).decode().lower() + "."

    def _hint_caller(self, operation: str, call: _Call) -> str:
        if operation == "publish":
            return (
                "Quien llama necesita permiso de PUBLICACIÓN sobre el subject EXACTO de cada "
                "operación "
                f"concedida (`{call.subject}`; nunca `rpc.>`): la clave `calls` del manifiesto de "
                "`gen-acl.mjs` (11-request-reply.md §7.1)."
            )
        return (
            "Quien llama necesita permiso de SUSCRIPCIÓN sobre su inbox privado "
            f"`_INBOX.{self._bus._opts.service}.>`: por ahí llegan las respuestas (§7.3)."
        )

    # ─── responder ────────────────────────────────────────────────────────────

    async def respond(
        self,
        operation: str,
        handler: RpcHandler,
        *,
        classification: DataClassification | None = None,
        max_concurrent: int = RPC_MAX_CONCURRENT_HANDLERS,
        max_pending: int = RPC_MAX_PENDING_MSGS,
    ) -> Responder:
        bus = self._bus
        p = parse_rpc_operation(operation)
        if not callable(handler):
            raise TypeError(
                "respond(operation, handler): el handler debe ser una función `(data, ctx)`, y "
                "llegó "
                f"{type(handler).__name__}."
            )
        for nombre, valor in (("max_concurrent", max_concurrent), ("max_pending", max_pending)):
            if isinstance(valor, bool) or not isinstance(valor, int) or valor < 1:
                raise InvalidRpcCallError(f"`{nombre}` debe ser un entero ≥ 1.")
        if classification is not None:
            require_classification(classification)
        if p.operation in self._responders:
            raise InvalidRpcCallError(
                f'ya hay un respond() de "{p.operation}" en este servicio. Dos suscripciones del '
                f'mismo '
                "grupo de cola en una conexión se repartirían las peticiones: regístrala una vez, "
                "o para "
                "el responder anterior."
            )
        request_uri = self._schema_for(p.operation, "request")
        reply_uri = self._schema_for(p.operation, "reply")
        validation = bus._opts.validation
        if validation is not None and validation.mode == "strict" and validation.bundle is not None:
            for uri, lado in ((request_uri, "petición"), (reply_uri, "respuesta")):
                if uri not in validation.bundle.schemas:
                    raise SchemaNotFoundError(f"{p.operation} ({lado})", uri)

        responder = Responder(
            self, p, handler, classification, request_uri, reply_uri, max_concurrent
        )
        self._responders[p.operation] = None  # reservada: otro respond() no se cuela en los `await`
        since = time.monotonic()
        try:
            responder._sub = await bus._nc.subscribe(
                p.subject,
                queue=bus._opts.service,
                cb=responder._on_message,
                pending_msgs_limit=max_pending,
                pending_bytes_limit=RPC_MAX_PENDING_BYTES,
            )
            # Una suscripción denegada no lanza: el `-ERR` llega antes que el PONG. DOS veces, como
            # en
            # `pull.py`: `nats-py` escribe el PING directo al socket y puede adelantar al SUB
            # encolado.
            await bus._nc.flush()
            await bus._nc.flush()
            bus._denials.check(
                "subscribe",
                p.subject,
                since,
                hint=(
                    "El dueño de un dominio necesita permiso de SUSCRIPCIÓN sobre "
                    "`rpc.<dominio>.>` (la "
                    "clave `owns` del manifiesto de `gen-acl.mjs`). Sin él la operación parecería "
                    "un "
                    "servicio caído (11-request-reply.md §7.1)."
                ),
            )
        except BaseException:
            del self._responders[p.operation]
            if responder._sub is not None and not bus._nc.is_closed:
                await responder._sub.unsubscribe()
            raise
        self._responders[p.operation] = responder
        return responder

    def _forget(self, responder: Responder) -> None:
        if self._responders.get(responder.operation) is responder:
            del self._responders[responder.operation]

    async def stop_all(self) -> None:
        """Lo que hace `bus.close()` antes de cerrar la conexión."""
        await asyncio.gather(*(r.stop() for r in list(self._responders.values()) if r is not None))

    # ─── atender ──────────────────────────────────────────────────────────────

    async def _serve(self, r: Responder, msg: Msg) -> None:
        """
        Una petición. Siempre se contesta si hay a quién: callar dejaría esperando a quien llama.
        """
        started = time.perf_counter()
        outcome: str | None = None
        try:
            outcome = await self._handle(r, msg)
        except Exception as e:
            self._log(
                "error",
                f'fallo inesperado atendiendo "{r.operation}": {type(e).__name__}: {e}. Quien '
                f'llamó verá '
                "un timeout.",
            )
        if outcome is not None:
            self._metric("rpc_server_request", r.operation, outcome)
            self._metric("rpc_duration", r.operation, "server", time.perf_counter() - started)

    async def _handle(self, r: Responder, msg: Msg) -> str:
        """Los pasos de §5.1. Devuelve el `outcome`."""
        bus = self._bus
        op = r.operation
        if not msg.reply:
            self._poison(
                op,
                "NO_REPLY_SUBJECT",
                f'llegó una petición a "{op}" sin subject de respuesta (¿un `nats pub` a mano?): '
                f'no se '
                "atiende, porque nadie espera el resultado de una orden.",
            )
            return "poison"

        try:
            event = parse_event(msg.data)
        except PoisonError as e:
            code = e.code or "MALFORMED_JSON"
            self._poison(op, code, f'una petición a "{op}" no es un CloudEvent válido ({code}).', e)
            await self._send_error(
                msg.reply,
                r,
                None,
                _readable_id(msg.data),
                "permanent",
                code,
                f"la petición no es un CloudEvent válido de flux ({code}): se espera JSON con los "
                "atributos obligatorios y las cuatro extensiones, con tipos exactos "
                "(01-envelope.md §3.1)",
            )
            return "poison"

        async def fail(code: str, message: str, outcome: str) -> str:
            await self._send_error(msg.reply, r, event, None, "permanent", code, message)
            return outcome

        expected = f"com.flux.rpc.{_type_stem(op)}"
        if event.type != expected:
            self._poison(
                op,
                "INVALID_RPC_CALL",
                f'una petición a "{op}" trae el `type` {event.type[:100]!r}.',
            )
            return await fail(
                "INVALID_RPC_CALL",
                f'la petición llegó al subject de "{op}" con `type` {event.type[:100]!r}, y el de '
                f'esta '
                f"operación es {expected!r}. Quien llama debe construirla con el SDK (§5.2)",
                "poison",
            )

        verifier = bus._verifier
        if verifier is not None:
            try:
                verifier.check(event)
            except PoisonError as e:
                code = e.code or "INVALID_SIGNATURE"
                self._log("error", f'la petición a "{op}" ({event.id}) no pasó su firma ({code}).')
                return await fail(
                    code,
                    f'la petición a "{op}" no pasó la verificación de su firma ({code}): con la '
                    f'firma en '
                    "`require` se exige una petición firmada con una clave conocida (07-signing.md "
                    "§7)",
                    "invalid_signature",
                )
            if verifier.mode == "require":
                now = self._now()
                sent = _instant(event.time)
                if sent is None or abs(now - sent) > RPC_STALE_WINDOW_SECONDS:
                    stale = StaleRequestError(
                        event.time,
                        RPC_STALE_WINDOW_SECONDS,
                        datetime.fromtimestamp(now, timezone.utc).isoformat(timespec="seconds"),
                    )
                    self._log("error", f'STALE_REQUEST en "{op}" ({event.id}).')
                    return await fail("STALE_REQUEST", stale.message, "stale_request")

        warned = False
        if bus._validate is not None:
            try:
                candidate = replace(event, dataschema=r._request_uri)
                warned = self._check_schema(candidate, op) is not None
            except SchemaValidationError as e:
                return await fail(
                    "INVALID_SCHEMA",
                    f"la petición no cumple {e.dataschema}: {', '.join(e.errors)}",
                    "invalid_schema",
                )
            except SchemaNotFoundError:
                return await fail(
                    "SCHEMA_NOT_FOUND",
                    f'no hay esquema de la petición de "{op}" ({r._request_uri}) en quien responde',
                    "invalid_schema",
                )

        try:
            with use_context(context_from_event(event)):
                result = r._handler(event.data, RpcContext(op, event))
                if inspect.isawaitable(result):
                    result = await result
        except asyncio.CancelledError as e:
            task = asyncio.current_task()
            if task is None or task.cancelling():
                raise
            # Una subtarea suya cancelada: es un fallo del handler, no una parada.
            return await self._handler_failed(msg.reply, r, event, e)
        except Exception as e:
            return await self._handler_failed(msg.reply, r, event, e)

        if not isinstance(result, Mapping):
            return await fail(
                "INVALID_SCHEMA",
                f'la respuesta no es un objeto: el handler de "{op}" devolvió '
                f'{type(result).__name__}. '
                "El fallo es de quien responde (01-envelope.md §4)",
                "invalid_schema",
            )
        try:
            reply = build_rpc_reply(
                request=_ref(op, event),
                data=result,
                id=uuid7(),
                source=bus._source,
                time=now_iso(),
                producerversion=bus._opts.version,
                classification=r._classification or bus._opts.classification,
                dataschema=r._reply_uri,
                traceparent=active_traceparent() or event.traceparent,
            )
            if self._check_schema(reply, op) is not None:
                warned = True
            payload = self._encode(reply, "respuesta", op)
        except SchemaValidationError as e:
            return await fail(
                "INVALID_SCHEMA",
                f"la respuesta no cumple {e.dataschema}: {', '.join(e.errors)}. El fallo es de "
                f"quien "
                "responde, no de quien llama",
                "invalid_schema",
            )
        except SchemaNotFoundError:
            return await fail(
                "SCHEMA_NOT_FOUND",
                f'no hay esquema de la respuesta de "{op}" ({r._reply_uri}) en quien responde',
                "invalid_schema",
            )
        except RpcMessageTooLargeError as e:
            # Publicarla lanzaría AQUÍ y quien llama solo vería un timeout (A-65).
            self._log("error", f'la respuesta de "{op}" a la petición {event.id} no cabe: {e}')
            return await fail("RPC_MESSAGE_TOO_LARGE", e.message, "permanent")
        except (TypeError, ValueError, RecursionError) as e:
            self._log(
                "error",
                f'la respuesta de "{op}" a la petición {event.id} no es JSON: {type(e).__name__}.',
            )
            return await fail(
                "INVALID_SCHEMA",
                "la respuesta no se puede escribir como JSON. El fallo es de quien responde",
                "invalid_schema",
            )
        await self._publish(msg.reply, payload, op)
        return "invalid_schema" if warned else "ok"

    async def _handler_failed(
        self, reply: str, r: Responder, event: FluxEvent[Any], e: BaseException
    ) -> str:
        """
        §5.3: los errores que lanza la aplicación viajan con su código y su mensaje; los demás, con
        un
        mensaje genérico, porque el texto puede llevar valores de `data` o rutas del servidor.
        """
        op = r.operation
        reserved = event.dataclassification in _REDACTED
        detail = type(e).__name__ if reserved else f"{type(e).__name__}: {str(e)[:500]}"
        retry_after: float | None = None
        if isinstance(e, (SchemaValidationError, SchemaNotFoundError)):
            # Los lanza el SDK (un `publish` dentro del handler) y su texto cita valores.
            self._log("error", f'el handler de "{op}" falló ({e.code}) en la petición {event.id}.')
            klass, code, message = (
                "permanent",
                e.code or "PERMANENT",
                "error de validación interno del servicio",
            )
        elif isinstance(e, (RetryableError, PermanentError, PoisonError)):
            klass = "retryable" if isinstance(e, RetryableError) else "permanent"
            fallback = klass.upper()  # `poison` no viaja
            code = e.code if valid_error_code(e.code) else fallback
            if e.code is not None and code != e.code:
                self._log(
                    "warning",
                    f'el handler de "{op}" usó el código {str(e.code)[:70]!r}, que no cumple el '
                    f'patrón '
                    f"(04-errors.md §7): se responde con {fallback}. Petición {event.id}.",
                )
            message = str(e)
            retry_after = getattr(e, "retry_after_ms", None)
        else:
            c = self._bus._classify(e)
            if c.recognized:
                klass = "retryable" if c.error_class is ErrorClass.RETRYABLE else "permanent"
                code = c.code if valid_error_code(c.code) else klass.upper()
                message = (
                    "dependencia no disponible"
                    if klass == "retryable"
                    else "una dependencia rechazó la operación"
                )
                retry_after = c.retry_after_ms
                self._log(
                    "error",
                    f'el handler de "{op}" falló con {code} en la petición {event.id}: {detail}',
                )
            else:
                # Sin número de entrega no hay presupuesto que acotar: solo `retryable` da
                # `retryable`.
                klass = (
                    "retryable"
                    if c.error_class is ErrorClass.RETRYABLE and c.max_attempts is None
                    else "permanent"
                )
                code, message = "UNKNOWN", "error interno del servicio"
                self._log(
                    "error",
                    f'el handler de "{op}" lanzó un error sin clasificar en la petición '
                    f'{event.id}: '
                    f"{detail}. Quien llamó recibió `{klass}` UNKNOWN con un mensaje genérico.",
                )
        await self._send_error(reply, r, event, None, klass, code, message, retry_after)
        return klass

    async def _send_error(
        self,
        reply: str,
        r: Responder,
        request: FluxEvent[Any] | None,
        request_id: str | None,
        klass: str,
        code: str,
        message: str,
        retry_after_ms: float | None = None,
    ) -> None:
        """
        `request` es el sobre de la petición, o `None` si no se pudo leer: entonces el error lleva
        `correlationid` propio y `tenantid: system`.
        """
        op = r.operation
        error_id = uuid7()
        message = message.encode("utf-8", "replace").decode("utf-8")
        if not set(message[:2000]) - _BLANK:
            message = "el servicio rechazó la petición"
        if len(message) > RPC_ERROR_MESSAGE_MAX:
            message = message[: RPC_ERROR_MESSAGE_MAX - 1] + "…"
        error: dict[str, Any] = {"class": klass, "code": code, "message": message}
        if (
            klass == "retryable"
            and retry_after_ms is not None
            and 0 <= retry_after_ms < float("inf")
            and retry_after_ms == int(retry_after_ms)
        ):
            error["retryAfterMs"] = int(retry_after_ms)
        ref = (
            _ref(op, request)
            if request is not None
            else RpcRequestRef(op, request_id or error_id, error_id, "system")
        )
        try:
            event = build_rpc_error(
                request=ref,
                error=error,
                id=error_id,
                source=self._bus._source,
                time=now_iso(),
                producerversion=self._bus._opts.version,
                traceparent=(active_traceparent() or request.traceparent) if request else None,
            )
            if request is None and request_id is None:
                event = replace(event, causationid=None)
            payload = self._encode(event, "respuesta", op)
        except Exception as e:
            self._log("error", f'no se pudo contestar con un error a "{op}": {e}')
            return
        await self._publish(reply, payload, op)

    async def _publish(self, reply: str, payload: bytes, operation: str) -> None:
        try:
            await self._bus._nc.publish(reply, payload)
        except (nats.errors.Error, OSError) as e:
            self._log(
                "error",
                f'no se pudo publicar la respuesta de "{operation}": {e!r}. Quien llamó verá un '
                f'timeout.',
            )

    def _poison(
        self, operation: str, code: str, message: str, cause: PoisonError | None = None
    ) -> None:
        self._log("error", f'POISON en "{operation}": {message}')
        on_poison = self._bus._opts.on_poison
        if on_poison is not None:
            from .client import PoisonInfo

            # `raw` va vacío a propósito: una petición puede llevar datos personales (§3.6).
            on_poison(PoisonInfo(f"rpc.{operation}", cause or PoisonError(message, code=code), b""))


def _type_stem(operation: str) -> str:
    domain, aggregate, v, name = operation.split(".")
    return f"{domain}.{aggregate}.{name}.request.{v}"


def _ref(operation: str, e: FluxEvent[Any]) -> RpcRequestRef:
    return RpcRequestRef(operation, e.id, e.correlationid, e.tenantid, e.subject, e.partitionkey)


def _instant(text: str) -> float | None:
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed.timestamp() if parsed.tzinfo else None


def _readable_id(raw: bytes) -> str | None:
    """El `id` de un mensaje ilegible, solo si es una cadena que se puede copiar (§5.2)."""
    try:
        value = json.loads(raw)["id"]
    except Exception:
        return None
    if (
        isinstance(value, str)
        and 1 <= len(value) <= 128
        and not any(unicodedata.category(c) in ("Cc", "Cs") for c in value)
    ):
        return value
    return None
