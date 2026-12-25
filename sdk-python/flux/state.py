"""
Estado replicado (`bus.state`): el valor ACTUAL de un agregado, que su dueño publica y los demás
observan. Contrato normativo: specification/10-state.md, specification/04-errors.md §6
"""

from __future__ import annotations

import asyncio
import json
import random
import time
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Final, Mapping

import nats.errors
from nats.aio.msg import Msg
from nats.js.api import (
    AckPolicy,
    ConsumerConfig,
    DeliverPolicy,
    DiscardPolicy,
    ReplayPolicy,
    RetentionPolicy,
    StorageType,
    StreamConfig,
)
from nats.js.errors import APIError, NoStreamResponseError, NotFoundError

from . import publish
from .client import ConsumerConfigMismatchError, DlqInfo, PoisonInfo, _run_handler
from .context import active_traceparent, context_from_event, current_context, use_context
from .dlq import dlq_limit, dlq_msg_id, store_in_dlq
from .envelope import FluxEvent, parse_event, serialize
from .errors import (
    ErrorClass,
    NotProvisionedError,
    PermissionDeniedError,
    PoisonError,
    RetryableError,
    is_classified_error,
)
from .metrics import ConsumeOutcome
from .protocol import (
    CONSUMER_DEFAULTS,
    STREAM_DEFAULTS,
    dlq_stream_name,
    seconds,
    uuid7,
)
from .pull import Disposition, PullLoop
from .state_errors import (
    MissingAggregateVersionError,
    StateConflictError,
)
from .state_protocol import (
    STATE_CONFLICT_CODES,
    STATE_MAX_ATTEMPTS,
    UNCLASSIFIED_DLQ_ERROR,
    StateContract,
    aggregate_version_of,
    assert_identity,
    assert_state_key,
    assert_state_tenant,
    build_state_event,
    build_state_tombstone,
    build_unreadable_state_dlq_event,
    parse_state_contract,
    state_classification,
    state_dataschema,
    state_dlq_subject,
    state_durable_name,
    state_filter_subject,
    state_stream_name,
    state_subject,
    to_state_dlq_event,
)
from .tenant import TenantIsolationError
from .user_code import _Isolated
from .validation import SchemaNotFoundError, SchemaValidationError

if TYPE_CHECKING:
    from .client import FluxBus

__all__ = [
    "StateEntry",
    "StateWriteResult",
    "StateHandlerContext",
    "StateHandler",
    "StateSubscription",
    "StateClient",
]

_DIRECT_GET_TIMEOUT_S: Final = 5.0
_PUBLISH_TIMEOUT_S: Final = 5.0
#: Cada cuánto se vuelve a preguntar si un `watch` está al día, hasta que lo está.
_SYNC_POLL_S: float = 2.0
_STORE_FAILED: Final = 10077
_STREAM_NOT_FOUND: Final = 10059
_SIGNATURE_CODES: Final = frozenset(
    {"MISSING_SIGNATURE", "UNKNOWN_SIGNING_KEY", "INVALID_SIGNATURE", "SIGNING_KEY_MISMATCH"}
)


@dataclass(frozen=True)
class StateEntry:
    """Lo que devuelve `get` y recibe el handler de `watch` — 10-state.md §5.3."""

    key: str
    #: El del subject: un `watch` sin tenant recibe la misma clave de varios.
    tenant_id: str
    #: `True` si es una lápida: borra o anonimiza tu copia.
    deleted: bool
    data: dict[str, Any] | None
    aggregate_version: int
    #: La secuencia del stream: dice QUÉ mensaje es; no ordena versiones.
    revision: int


@dataclass(frozen=True)
class StateWriteResult:
    applied: bool
    #: `ok` o `stale`. No hay más: un conflicto agotado es `STATE_CONFLICT`.
    outcome: str
    #: `ok`: la secuencia del mensaje nuevo. `stale`: la del que la hizo obsoleta.
    revision: int


@dataclass(frozen=True)
class StateHandlerContext:
    attempt: int
    max_attempts: int
    #: El subject de NATS de la entrada.
    subject: str
    contract: str

    def ack(self) -> None:
        """No-op: devolver normalmente del handler confirma."""


StateHandler = Callable[[StateEntry, StateHandlerContext], Awaitable[None] | None]


class StateSubscription:
    """Handle de un `watch` vivo."""

    def __init__(
        self,
        contract: str,
        durable: str,
        tenant_id: str | None,
        stop: Callable[[], Awaitable[None]],
    ) -> None:
        self.contract = contract
        self.durable = durable
        self.tenant_id = tenant_id
        self._stop = stop

    async def unsubscribe(self) -> None:
        """Espera al handler en curso y a su `ack`, y devuelve lo pedido sin empezar."""
        await self._stop()


@dataclass(frozen=True)
class _Stored:
    seq: int
    data: bytes
    #: El `id` del sobre y el de la cabecera `Nats-Msg-Id`, que el broker conserva.
    ids: tuple[str, ...]
    #: `None`: sin versión legible, y se sobrescribe (§3.3).
    version: int | None


class _Sync:
    """Cuándo se ha procesado todo lo que había pendiente al abrir un `watch` — §5.5."""

    def __init__(self, fire: Callable[[], Any] | None) -> None:
        self._fire = fire
        self.done = False
        self._inflight = 0
        self._saw_last = False

    def _finish(self) -> None:
        if not self.done:
            self.done = True
            if self._fire is not None:
                self._fire()

    def nothing_pending(self) -> None:
        if self._inflight == 0:
            self._finish()

    def started(self, pending: int | None) -> None:
        self._inflight += 1
        if pending == 0:
            self._saw_last = True

    def finished(self) -> None:
        self._inflight -= 1
        if self._saw_last and self._inflight == 0:
            self._finish()


@dataclass(eq=False)
class _Watch:
    contract: str
    handler: StateHandler
    durable: str
    #: `state.<contrato>`: la etiqueta `subject` de las métricas.
    subject: str
    #: El durable SIN el sufijo de tenant: la etiqueta `consumer`.
    consumer: str
    sync: _Sync


def _captures(pattern: str, subject: str) -> bool:
    p, s = pattern.split("."), subject.split(".")
    for i, token in enumerate(p):
        if token == ">":
            return len(s) > i
        if i >= len(s) or token not in ("*", s[i]):
            return False
    return len(p) == len(s)


class StateClient:
    """`bus.state`."""

    def __init__(self, bus: "FluxBus") -> None:
        self._bus = bus
        self._dlq_checked: set[str] = set()

    # ─── escribir ─────────────────────────────────────────────────────────────

    async def put(
        self,
        contract: str,
        key: str,
        data: Mapping[str, Any],
        *,
        tenant_id: str | None = None,
        classification: str | None = None,
        time: datetime | str | None = None,
    ) -> StateWriteResult:
        """
        Escribe el valor actual de una clave. Condicional: una versión que no avanza es `stale`, que
        no es un error. `data` debe llevar `aggregateVersion`, que pone el dueño.
        """
        # §3.6, en este orden y sin red: el primero que falla gana.
        c = parse_state_contract(contract)
        assert_state_key(key)
        tenant = self._tenant_for(tenant_id)
        version = self._counting_invalid(c.contract, lambda: aggregate_version_of(data))
        classification = state_classification(classification)
        event = build_state_event(
            **self._attributes(c, tenant, key, time),
            data=data,
            classification=classification,
            dataschema=self._schema_for(c.contract),
        )
        return await self._write(c, key, state_subject(c.contract, tenant, key), version, event)

    async def delete(
        self,
        contract: str,
        key: str,
        *,
        aggregate_version: int,
        tenant_id: str | None = None,
        time: datetime | str | None = None,
    ) -> StateWriteResult:
        """
        Borra una clave con una lápida, que sustituye al valor. `aggregate_version` es la de la
        lápida y debe superar la actual. Borrar una clave que nunca existió la escribe igual.
        """
        c = parse_state_contract(contract)
        assert_state_key(key)
        tenant = self._tenant_for(tenant_id)
        version = self._counting_invalid(
            c.contract, lambda: aggregate_version_of({"aggregateVersion": aggregate_version})
        )
        event = build_state_tombstone(
            **self._attributes(c, tenant, key, time), aggregate_version=version
        )
        return await self._write(c, key, state_subject(c.contract, tenant, key), version, event)

    def _attributes(
        self, c: StateContract, tenant: str, key: str, when: datetime | str | None
    ) -> dict[str, Any]:
        """Lo que rellena el SDK. Dentro de un handler se hereda el contexto del evento en curso."""
        event_id = uuid7()
        inherited = current_context()
        traceparent = inherited.traceparent if inherited else None
        return {
            "contract": c.contract,
            "tenant_id": tenant,
            "key": key,
            "id": event_id,
            "source": self._bus._source,
            "time": datetime.now().astimezone() if when is None else when,
            "correlationid": inherited.correlationid if inherited else event_id,
            "causationid": inherited.causationid if inherited else None,
            "traceparent": traceparent or active_traceparent(),
            "tracestate": inherited.tracestate if inherited else None,
            "producerversion": self._bus._opts.version,
        }

    async def _write(
        self, c: StateContract, key: str, subject: str, version: int, event: FluxEvent[Any]
    ) -> StateWriteResult:
        """
        El algoritmo de §3.2. El evento se construye UNA vez: `id` y bytes son los mismos en todos
        los intentos, y así se reconoce la propia escritura.

        Un acuse perdido no deja la duda a quien llama: se relee la clave y, si no está, se vuelve a
        publicar con la misma secuencia esperada, con la que el broker aplica como mucho una.
        """
        bus = self._bus
        # L3 ANTES de leer ni escribir.
        self._counting_invalid(c.contract, lambda: self._validate(event, subject, "write"))
        if bus._signer is not None:
            event = bus._signer.sign(event)
        payload = serialize(event)
        stream = state_stream_name(c.domain)
        conflicts = 0
        #: ¿Puede haber llegado alguna publicación al broker sin que sepamos el resultado?
        unknown = False
        failures = 0
        limit = time.monotonic() + publish.REPEAT_MAX_S

        async def retry_later(cause: BaseException) -> None:
            nonlocal failures
            if bus._closing.is_set() or time.monotonic() >= limit:
                raise self._unknown(subject, cause) from cause
            if failures == 0:
                bus._log(
                    "warning",
                    '[flux] escritura en "%s" sin acuse (%s): se relee la clave hasta saber qué '
                    "ha pasado",
                    subject,
                    type(cause).__name__,
                )
            await asyncio.sleep(min(0.1 * 2 ** min(failures, 6), 5.0) * (0.5 + random.random()))
            failures += 1

        while True:
            # 1. El último mensaje de la clave.
            try:
                actual = await self._read(stream, subject)
            except (RetryableError, NotProvisionedError) as e:
                if not unknown:
                    raise
                await retry_later(e)
                continue
            expected = actual.seq if actual else 0
            # 1b. ¿Es el MÍO? Se aplicó y solo se perdió el acuse.
            if actual and event.id in actual.ids:
                bus._metrics.state_write(c.contract, "ok")
                return StateWriteResult(True, "ok", actual.seq)
            # 2. Una versión que no avanza no se escribe.
            if actual and actual.version is not None and version <= actual.version:
                bus._metrics.state_write(c.contract, "stale")
                return StateWriteResult(False, "stale", actual.seq)
            if conflicts >= STATE_MAX_ATTEMPTS:
                break
            # 3. Siempre por JetStream y siempre con la secuencia esperada.
            since = time.monotonic()
            try:
                ack = await bus._denials.guard_publish(
                    bus._js.publish(
                        subject,
                        payload,
                        timeout=_PUBLISH_TIMEOUT_S,
                        headers={
                            "Nats-Msg-Id": event.id,
                            "Nats-Expected-Last-Subject-Sequence": str(expected),
                        },
                    ),
                    subject,
                )
            except (PermissionDeniedError, *publish._UNSENDABLE):
                raise
            except APIError as e:
                if e.err_code in STATE_CONFLICT_CODES:
                    # 4. Alguien escribió entre la lectura y la publicación.
                    conflicts += 1
                    if conflicts >= STATE_MAX_ATTEMPTS and not unknown:
                        break
                    if conflicts < STATE_MAX_ATTEMPTS:
                        await asyncio.sleep(random.random() * 0.012 * conflicts)
                    continue
                if e.code != 503 or e.err_code == _STORE_FAILED:
                    raise
                unknown = True
                await retry_later(e)
            except NoStreamResponseError as e:
                if not unknown:
                    raise self._not_provisioned(stream, subject) from e
                await retry_later(e)
            except publish._NOT_SENT as e:
                if not unknown:
                    raise publish.not_connected(subject, e) from e
                await retry_later(e)
            except Exception as e:
                bus._denials.check("publish", subject, since)
                unknown = True
                await retry_later(e)
            else:
                bus._metrics.state_write(c.contract, "ok")
                return StateWriteResult(True, "ok", ack.seq)
        bus._metrics.state_write(c.contract, "conflict")
        raise StateConflictError(c.contract, key, STATE_MAX_ATTEMPTS)

    @staticmethod
    def _unknown(subject: str, cause: BaseException) -> RetryableError:
        return RetryableError(
            f'la escritura en "{subject}" se quedó sin acuse: PUEDE haberse aplicado o no. Repetirla '
            f"es seguro: si se aplicó, la misma versión devuelve `stale` (10-state.md §3.2).",
            code="PUBLISH_UNKNOWN",
            cause=cause,
        )

    # ─── leer ─────────────────────────────────────────────────────────────────

    async def get(
        self, contract: str, key: str, *, tenant_id: str | None = None
    ) -> StateEntry | None:
        """
        Lectura puntual, sin consumidor. `None` si la clave no existe o está borrada. Con réplicas
        puede devolver el valor anterior justo después de un `put` (§3.7).
        """
        c = parse_state_contract(contract)
        assert_state_key(key)
        tenant = self._tenant_for(tenant_id)
        subject = state_subject(c.contract, tenant, key)
        stored = await self._read(state_stream_name(c.domain), subject)
        if stored is None:
            return None
        event = parse_event(stored.data)
        entry, _ = self._check(event, c.contract, tenant, key, stored.seq, subject)
        return None if entry.deleted else entry

    async def _read(self, stream: str, subject: str) -> _Stored | None:
        """
        `DIRECT.GET` por subject, la forma que una ACL puede confinar por tenant. Sin stream, o sin
        `allow_direct`, no contesta nadie: no hay 404 (§5.1).
        """
        bus = self._bus
        deadline = time.monotonic() + publish.CONNECT_WAIT_S
        if not await publish.wait_connected(lambda: bus.connected, bus._closing, deadline):
            raise publish.not_connected(subject)
        api = f"$JS.API.DIRECT.GET.{stream}.{subject}"
        try:
            r: Msg = await bus._denials.guard_publish(
                bus._nc.request(api, b"", timeout=_DIRECT_GET_TIMEOUT_S), api
            )
        except nats.errors.NoRespondersError as e:
            raise self._not_provisioned(stream, subject) from e
        except PermissionDeniedError:
            raise
        except (nats.errors.Error, asyncio.TimeoutError) as e:
            raise RetryableError(
                f'no se pudo leer "{subject}": el broker no contestó ({type(e).__name__}).',
                code="ETIMEDOUT" if bus.connected else "NOT_CONNECTED",
                cause=e,
            ) from e
        headers = r.headers or {}
        status = headers.get("Status")
        if status == "404":
            return None
        if status is not None:
            raise RetryableError(
                f"DIRECT.GET de {subject} contestó {status} {headers.get('Description', '')}",
                code="ETIMEDOUT",
            )
        ids = [headers["Nats-Msg-Id"]] if "Nats-Msg-Id" in headers else []
        version: int | None = None
        # Un valor ilegible no bloquea la clave: ningún servicio puede purgar el stream (§3.3).
        try:
            body = json.loads(r.data.decode("utf-8"))
            if isinstance(body.get("id"), str):
                ids.append(body["id"])
            version = aggregate_version_of(body.get("data"))
        except (ValueError, AttributeError, RecursionError, MissingAggregateVersionError):
            pass
        return _Stored(int(headers["Nats-Sequence"]), r.data, tuple(ids), version)

    def _check(
        self,
        event: FluxEvent[Any],
        contract: str,
        tenant: str,
        key: str,
        revision: int,
        subject: str,
    ) -> tuple[StateEntry, str | None]:
        """§5.4, en su orden. Devuelve la entrada y el aviso de firma, si lo hay."""
        deleted = assert_identity(event, contract, tenant, key)
        version = aggregate_version_of(event.data)
        # La firma antes que el esquema: un evento manipulado puede validar perfectamente.
        verifier = self._bus._verifier
        warning = verifier.check(event) if verifier is not None else None
        if self._bus._validation.on_consume:
            self._validate(event, subject, "read")
        data = None if deleted else dict(event.data)
        return StateEntry(key, tenant, deleted, data, version, revision), warning

    # ─── watch ────────────────────────────────────────────────────────────────

    async def watch(
        self,
        contract: str,
        handler: StateHandler,
        *,
        tenant_id: str | None = None,
        replica: int | None = None,
        on_synced: Callable[[], Any] | None = None,
    ) -> StateSubscription:
        """
        Una foto completa del contrato y después los cambios, por el mismo canal. El handler debe ser
        idempotente, no asumir orden (`… WHERE aggregate_version < $n`) y borrar su copia ante
        `entry.deleted`.

        `tenant_id` es el de esta llamada o el de `connect()`, nunca el del evento en curso; sin
        ninguno se observan todos. `replica` (0 a 999) solo si cada copia del servicio guarda su
        propia réplica: sin él, las copias se reparten las claves. `on_synced` se llama una vez,
        cuando se ha procesado todo lo que había al abrir.
        """
        bus = self._bus
        opts = bus._opts
        c = parse_state_contract(contract)
        if not callable(handler):
            raise TypeError(
                "watch(contract, handler): el handler debe ser una función, y llegó "
                f"{type(handler).__name__}. Con otra cosa, cada entrada acabaría en la DLQ."
            )
        tenant = opts.tenant_id if tenant_id is None else tenant_id
        if tenant is not None:
            assert_state_tenant(tenant)
        elif opts.tenant_isolation == "strict":
            raise TenantIsolationError(
                f"state.{c.contract}", "no hay tenant_id ni en connect() ni en watch()"
            )
        stream = state_stream_name(c.domain)
        durable = state_durable_name(opts.service, c.contract, tenant, replica)
        w = _Watch(
            contract=c.contract,
            handler=handler,
            durable=durable,
            subject=f"state.{c.contract}",
            consumer=state_durable_name(opts.service, c.contract, None, replica),
            sync=_Sync(None if on_synced is None else _Isolated("on_synced", on_synced, opts.logger)),
        )
        # La DLQ se comprueba al abrir, no cuando muera el primer mensaje.
        await self._ensure_dlq(c.domain)

        filtro = state_filter_subject(c.contract, tenant)
        requested = ConsumerConfig(
            name=durable,
            durable_name=durable,
            filter_subject=filtro,
            ack_policy=AckPolicy.EXPLICIT,
            ack_wait=seconds(CONSUMER_DEFAULTS.ack_wait_ms),
            max_deliver=CONSUMER_DEFAULTS.max_deliver,
            backoff=[seconds(b) for b in CONSUMER_DEFAULTS.backoff_ms],
            max_ack_pending=CONSUMER_DEFAULTS.max_ack_pending,
            deliver_policy=DeliverPolicy.LAST_PER_SUBJECT,
            replay_policy=ReplayPolicy.INSTANT,
        )

        def verify(config: ConsumerConfig) -> None:
            # Un durable con otro filtro entregaría otro tenant, o todos, sin ningún error.
            bus._assert_config_honored(durable, requested, config)
            if config.deliver_policy != requested.deliver_policy:
                raise ConsumerConfigMismatchError(
                    durable,
                    [("deliver_policy", requested.deliver_policy, config.deliver_policy)],
                )

        info = await self._ensure_consumer(stream, durable, requested)
        verify(info.config)

        partes = filtro.split(".")
        loop = PullLoop(
            nc=bus._nc,
            js=bus._js,
            stream=stream,
            durable=durable,
            subject=filtro,
            matches=lambda s: _captures(filtro, s) and len(s.split(".")) == len(partes),
            dispatch=lambda m, stopped: self._dispatch(m, stopped, w),
            verify=verify,
            log=bus._log,
        )
        bus._labels[durable] = w.consumer
        tasks: list[asyncio.Task[None]] = []

        def background(coro: Any, name: str) -> None:
            task = asyncio.create_task(coro, name=f"{name}:{durable}")
            tasks.append(task)
            bus._polls.add(task)
            task.add_done_callback(bus._polls.discard)

        async def stop() -> None:
            await loop.stop()
            bus._loops.discard(loop)
            for task in tasks:
                task.cancel()
            if bus._pending.pop((w.subject, durable), None) is not None:
                restantes = [
                    n
                    for (s, d), n in bus._pending.items()
                    if s == w.subject and bus._label(d) == w.consumer
                ]
                bus._metrics.consumer_pending(w.subject, w.consumer, sum(restantes))

        # Sin nada pendiente, `on_synced` de inmediato: esperar una entrada que quizá no llegue
        # nunca dejaría al servicio «sincronizando» para siempre (§5.5).
        if info.num_pending == 0 and info.num_ack_pending == 0:
            w.sync.nothing_pending()

        pull = f"$JS.API.CONSUMER.MSG.NEXT.{stream}.{durable}"
        since = time.monotonic()
        bus._loops.add(loop)
        loop.start()
        try:
            # Una petición de mensajes denegada no lanza: el `watch` quedaría mudo y parecería sano.
            await asyncio.wait_for(loop.opened.wait(), publish.CONNECT_WAIT_S)
            await bus._nc.flush()
            bus._denials.check("publish", pull, since)
        except (asyncio.TimeoutError, TimeoutError, nats.errors.Error) as e:
            # Sin conexión no se sabe: el bucle seguirá intentándolo.
            bus._log("warning", "[flux] no se pudo comprobar el pull de %s: %s", durable, e)
        except BaseException:
            await stop()
            raise

        if on_synced is not None and not w.sync.done:
            background(self._poll_synced(stream, durable, w, loop.stopped), "flux-synced")
        intervalo = bus._pending_poll_seconds()
        if intervalo is not None:
            background(
                bus._poll_pending(stream, durable, w.subject, loop.stopped, intervalo),
                "flux-pending",
            )
        return StateSubscription(c.contract, durable, tenant, stop)

    async def _poll_synced(
        self, stream: str, durable: str, w: _Watch, stopped: asyncio.Event
    ) -> None:
        """Si lo pendiente lo termina otra copia, aquí no llega ninguna entrega con `pending == 0`."""
        while not w.sync.done and not stopped.is_set():
            await asyncio.sleep(_SYNC_POLL_S)
            try:
                info = await self._bus._js.consumer_info(stream, durable)
            except asyncio.CancelledError:
                raise
            except Exception:
                continue
            if info.num_pending == 0 and info.num_ack_pending == 0 and not stopped.is_set():
                w.sync.nothing_pending()

    async def _dispatch(self, m: Msg, stopped: asyncio.Event, w: _Watch) -> Disposition:
        attempt, pending = self._bus._delivery_info(m)
        if pending is not None:
            self._bus._report_pending(w.subject, w.durable, pending)
        w.sync.started(pending)
        try:
            d = await self._process(m, stopped, w, attempt)
        except BaseException:
            w.sync.finished()
            raise

        def after() -> None:
            try:
                if d.after is not None:
                    d.after()
            finally:
                w.sync.finished()

        return Disposition(d.action, d.delay_s, after)

    async def _process(
        self, m: Msg, stopped: asyncio.Event, w: _Watch, attempt: int
    ) -> Disposition:
        bus = self._bus
        max_attempts = CONSUMER_DEFAULTS.max_deliver
        # La identidad la decide EL BROKER, no el sobre.
        tenant, key = m.subject.split(".")[4:6]
        revision = m.metadata.sequence.stream
        start = time.monotonic()
        event: FluxEvent[Any] | None = None
        warning: str | None = None
        try:
            event = parse_event(m.data)
            entry, warning = self._check(event, w.contract, tenant, key, revision, m.subject)
            ctx = StateHandlerContext(attempt, max_attempts, m.subject, w.contract)
            with use_context(context_from_event(event)):
                await _run_handler(w.handler, entry, ctx)  # type: ignore[arg-type]
        except asyncio.CancelledError:
            raise
        except Exception as e:
            error = e
        else:
            duration = time.monotonic() - start

            def count() -> None:
                bus._metrics.event_consumed(
                    w.subject, w.consumer, "invalid_signature" if warning else "ok"
                )
                bus._metrics.handler_duration(w.subject, w.consumer, duration)

            return Disposition("ack", after=count)

        duration = time.monotonic() - start
        c = bus._classify(error)
        budget = min(max_attempts, c.max_attempts or max_attempts)
        if c.error_class is ErrorClass.RETRYABLE and attempt < budget:
            delay_ms = c.retry_after_ms
            if delay_ms is None:
                backoff = CONSUMER_DEFAULTS.backoff_ms
                delay_ms = backoff[min(attempt - 1, len(backoff) - 1)]
            # El mensaje de la excepción no se registra: puede citar `data` (08 §6).
            bus._log(
                "warning",
                "[flux] RETRYABLE %s en %s (clave %s, intento %d/%d), reintento en %dms",
                c.code,
                w.subject,
                key,
                attempt,
                budget,
                delay_ms,
            )
            return Disposition(
                "nak",
                delay_s=delay_ms / 1000,
                after=lambda: bus._metrics.event_retried(w.subject, w.consumer, attempt),
            )

        reason = {ErrorClass.POISON: "poison", ErrorClass.RETRYABLE: "retryable"}.get(
            c.error_class, "permanent"
        )
        # Un error que no es de flux (un driver de base de datos) puede citar la fila entera.
        detail = str(error) if is_classified_error(error) else UNCLASSIFIED_DLQ_ERROR
        info: dict[str, Any] = {
            "key": key,
            "revision": revision,
            "reason": reason,
            "attempts": attempt,
            "consumer": w.durable,
            "error": f"{c.code}: {detail}",
            "dlqtime": datetime.now().astimezone(),
        }
        dead, payload = self._dead_entry(event, w.contract, tenant, info)

        if c.error_class is ErrorClass.POISON:
            bus._log("error", "[flux] POISON %s en %s (clave %s)", c.code, w.subject, key)
            if bus._opts.on_poison is not None:
                poison = error if isinstance(error, PoisonError) else PoisonError(c.code, code=c.code)
                # La causa de un JSON roto lleva el cuerpo entero.
                poison.__cause__ = poison.__context__ = None
                # `raw` va vacío: el cuerpo de una entrada puede llevar datos personales.
                bus._opts.on_poison(PoisonInfo(subject=m.subject, error=poison, raw=b""))

        stored = await store_in_dlq(
            lambda: self._publish_dlq(w.contract, dead, payload, revision, w.durable),
            que=f"de estado para {w.subject} (clave {key})",
            attempt=attempt,
            stopped=stopped,
            log=bus._log,
        )
        if not stored:
            return Disposition("leave")

        outcome: ConsumeOutcome = reason  # type: ignore[assignment]
        if warning or c.code in _SIGNATURE_CODES:
            outcome = "invalid_signature"
        elif c.code in ("INVALID_SCHEMA", "SCHEMA_NOT_FOUND"):
            outcome = "invalid_schema"

        def count_dead() -> None:
            if c.error_class is not ErrorClass.POISON:
                bus._log(
                    "error",
                    "[flux] DLQ de estado (%s) %s en %s (clave %s) tras %d intento(s)",
                    reason,
                    c.code,
                    w.subject,
                    key,
                    attempt,
                )
            bus._metrics.event_consumed(w.subject, w.consumer, outcome)
            bus._metrics.event_dlq(w.subject, w.consumer, reason, c.code)  # type: ignore[arg-type]
            bus._metrics.handler_duration(w.subject, w.consumer, duration)
            if bus._opts.on_dlq is not None:
                bus._opts.on_dlq(DlqInfo(subject=m.subject, event=dead, classification=c))

        return Disposition("term", after=count_dead)

    # ─── DLQ y consumidor ─────────────────────────────────────────────────────

    def _dead_entry(
        self, event: FluxEvent[Any] | None, contract: str, tenant: str, info: dict[str, Any]
    ) -> tuple[FluxEvent[Any], bytes]:
        """El sobre original sin su dato; si no se puede leer o escribir, uno sintetizado."""
        if event is not None:
            dead = to_state_dlq_event(event, **info)
            try:
                payload = serialize(dead)
                msg_id = dlq_msg_id(dead.id, info["consumer"], info["revision"])
                if len(payload) <= dlq_limit(msg_id, self._bus._nc.max_payload):
                    return dead, payload
            except (ValueError, TypeError):
                pass
        try:
            dataschema = self._schema_for(contract)
        except ValueError:
            dataschema = state_dataschema(contract)
        dead = build_unreadable_state_dlq_event(
            contract=contract,
            tenant_id=tenant,
            source=self._bus._source,
            producerversion=self._bus._opts.version,
            id=uuid7(),
            time=info["dlqtime"],
            dataschema=dataschema,
            **info,
        )
        return dead, serialize(dead)

    async def _publish_dlq(
        self, contract: str, dead: FluxEvent[Any], payload: bytes, revision: int, consumer: str
    ) -> None:
        subject = state_dlq_subject(contract)
        await self._bus._denials.guard_publish(
            self._bus._js.publish(
                subject,
                payload,
                headers={"Nats-Msg-Id": dlq_msg_id(dead.id, consumer, revision)},
            ),
            subject,
        )

    async def _ensure_consumer(self, stream: str, durable: str, requested: ConsumerConfig) -> Any:
        """
        Toma el durable si existe y, solo si no, lo crea (desarrollo). No hace falta
        `STREAM.INFO` del estado, que lista todas las claves: `CONSUMER.INFO` ya distingue «no hay
        consumidor» de «no hay stream».
        """
        bus = self._bus
        info_api = f"$JS.API.CONSUMER.INFO.{stream}.{durable}"

        async def info() -> Any:
            return await bus._denials.guard_publish(
                bus._js.consumer_info(stream, durable), info_api
            )

        try:
            return await info()
        except NotFoundError as e:
            if e.err_code == _STREAM_NOT_FOUND:
                raise self._not_provisioned(stream, info_api) from e
        create_api = f"$JS.API.CONSUMER.CREATE.{stream}.{durable}.{requested.filter_subject}"
        try:
            return await bus._denials.guard_publish(
                bus._js.add_consumer(stream, config=requested), create_api
            )
        except PermissionDeniedError as e:
            raise NotProvisionedError(
                f'el consumidor durable "{durable}" de "{stream}" no existe y "{bus._opts.service}" '
                f'no puede crearlo (denegado "{create_api}"). Aprovisiónalo con `flux provision`; '
                f"con un durable por tenant, el tenant va en `watches` del manifiesto "
                f"(04-errors.md §5).",
                cause=e,
            ) from e
        except APIError:
            # Otra instancia pudo crearlo entre la pregunta y la creación.
            try:
                return await info()
            except NotFoundError:
                pass
            raise

    async def _ensure_dlq(self, domain: str) -> None:
        """
        `DLQ_<DOM>` debe capturar `dlq.state.<dom>.>`. Ampliar uno existente es cosa de
        `flux provision`; si no captura, se avisa al abrir.
        """
        bus = self._bus
        name = dlq_stream_name(domain)
        if name in self._dlq_checked:
            return
        try:
            info = await bus._denials.guard_publish(
                bus._js.stream_info(name), f"$JS.API.STREAM.INFO.{name}"
            )
            sample = f"dlq.state.{domain}.x.v1"
            if not any(_captures(s, sample) for s in info.config.subjects or []):
                bus._log(
                    "warning",
                    '[flux] %s no captura "dlq.state.%s.>": una entrada de estado que muera no se '
                    "podrá guardar. Lo amplía `flux provision` y lo audita `flux doctor` "
                    "(10-state.md §6).",
                    name,
                    domain,
                )
        except NotFoundError:
            api = f"$JS.API.STREAM.CREATE.{name}"
            try:
                await bus._denials.guard_publish(
                    bus._js.add_stream(
                        config=StreamConfig(
                            name=name,
                            subjects=[f"dlq.{domain}.>", f"dlq.state.{domain}.>"],
                            storage=StorageType.FILE,
                            retention=RetentionPolicy.LIMITS,
                            discard=DiscardPolicy.OLD,
                            max_age=seconds(STREAM_DEFAULTS.dlq_max_age_ms),
                            # La comparten los eventos muertos, que sí caducan por mensaje.
                            allow_msg_ttl=True,
                        )
                    ),
                    api,
                )
            except PermissionDeniedError as e:
                raise NotProvisionedError(
                    f'el stream "{name}" no existe y "{bus._opts.service}" no puede crearlo '
                    f'(denegado "{api}"). Aprovisiónalo con `flux provision` (04-errors.md §5).',
                    cause=e,
                ) from e
        self._dlq_checked.add(name)

    # ─── tenant, esquema y errores ────────────────────────────────────────────

    def _tenant_for(self, option: str | None) -> str:
        """La opción, el evento en curso y `connect()`. Sin ninguno, error: no hay defecto."""
        tenant = option
        if tenant is None:
            inherited = current_context()
            tenant = inherited.tenantid if inherited else self._bus._opts.tenant_id
        assert_state_tenant(tenant)
        return tenant  # type: ignore[return-value]

    def _schema_for(self, contract: str) -> str:
        """Mapa explícito, índice `state` del bundle o `schema_base_url`. Nunca por red."""
        opts = self._bus._opts
        explicit = opts.schemas.get(contract)
        if explicit:
            return explicit
        bundle = self._bus._validation.bundle
        if bundle is not None and contract in bundle.state:
            return bundle.state[contract]
        if not opts.schema_base_url:
            raise ValueError(
                f'no hay dataschema para el estado "{contract}". Declara `schemas["{contract}"]`, '
                f"`schema_base_url`, o pasa un bundle con el índice `state` (connect())."
            )
        return state_dataschema(contract, opts.schema_base_url)

    def _validate(self, event: FluxEvent[Any], subject: str, use: str) -> None:
        if self._bus._validate is not None:
            self._bus._validate(event, subject, use, redact=True)

    def _not_provisioned(self, stream: str, subject: str) -> NotProvisionedError:
        api = subject if subject.startswith("$JS.") else f"$JS.API.DIRECT.GET.{stream}.{subject}"
        return NotProvisionedError(
            f'nadie contestó en "{api}": el stream "{stream}" no existe, o existe sin '
            f"`allow_direct: true`, y los dos casos se ven igual. Aprovisiónalo con "
            f"`flux provision` y compruébalo con `flux doctor` (10-state.md §5.1)."
        )

    def _counting_invalid(self, contract: str, f: Callable[[], Any]) -> Any:
        """`invalid_schema` se cuenta aunque además se lance — 08-observability.md §2.4."""
        try:
            return f()
        except (MissingAggregateVersionError, SchemaValidationError, SchemaNotFoundError):
            self._bus._metrics.state_write(contract, "invalid_schema")
            raise
