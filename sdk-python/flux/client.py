"""
Cliente de flux. Nivel de conformidad: **L3** (validación de esquema opt-in, `off` por
defecto; sin activarla el comportamiento es exactamente el de L2).
Contrato normativo: specification/00-protocol.md §5

Regla de diseño: este fichero NO debe exponer ningún tipo de NATS en su API pública.
Si lo hiciera, sustituir el broker dejaría de ser un cambio de capa 0-1 y pasaría a
tocar las aplicaciones — que es exactamente lo que flux existe para evitar
(00-protocol.md §3).
"""

from __future__ import annotations

import asyncio
import base64
import inspect
import json
import logging
import math
import random
import time
from dataclasses import dataclass, field
from datetime import datetime
from functools import cached_property
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Final, Mapping, Sequence

import nats
import nats.errors
from nats.aio.msg import Msg
from nats.js import JetStreamContext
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
from nats.js.errors import NotFoundError

from .classify import ClassifierOptions, create_classifier
from .context import active_traceparent, context_from_event, current_context, use_context
from .envelope import (
    VALID_CLASSIFICATIONS,
    _truncate_utf8,
    DataClassification,
    DlqReason,
    FluxEvent,
    build_event,
    now_iso,
    parse_event,
    serialize,
    to_dlq_event,
)
from .dlq import dlq_limit, dlq_msg_id, fit_dlq_event, store_in_dlq
from .denials import DenialHub
from .errors import (
    Classification,
    ErrorClass,
    NotProvisionedError,
    PermissionDeniedError,
    PoisonError,
)
from .metrics import NO_METRICS, ConnectionState, ConsumeOutcome, MetricsSink
from . import publish
from .publish import publish_until_known
from .user_code import isolate, unwrapped_sink
from .pull import Disposition, PullLoop
from .rpc import Responder, RpcClient, RpcHandler
from .protocol import (
    CONSUMER_DEFAULTS,
    DEFAULT_PENDING_POLL_MS,
    MAX_EVENT_BYTES,
    RETENTION_SECONDS,
    STREAM_DEFAULTS,
    assert_service_name,
    dlq_stream_name,
    dlq_subject,
    durable_name,
    parse_subject,
    seconds,
    source_uri,
    stream_name,
    uuid7,
)
from .signing import (
    Signer,
    SigningKeyError,
    SigningOptions,
    Verifier,
    create_signer,
    create_verifier,
    signing_key_service,
)
from .security import Credentials, TlsOptions, build_auth, build_tls, first_connect
from .tenant import TenantIsolation, TenantIsolationError, resolve_tenant_filter
from .validation import (
    SchemaBundle,
    ValidationOptions,
    Validator,
    create_validator,
    schema_uri_for,
)

if TYPE_CHECKING:
    from .state import StateClient

__all__ = [
    "Credentials",
    "TlsOptions",
    "ConnectOptions",
    "HandlerContext",
    "Handler",
    "Subscription",
    "PoisonInfo",
    "DlqInfo",
    "ConsumerConfigMismatchError",
    # Se reexportan desde flux.tenant: viven fuera de aquí para poder probarse sin
    # `nats-py` instalado, pero la API pública del SDK es la misma.
    "TenantIsolationError",
    "TenantIsolation",
    "resolve_tenant_filter",
    "FluxBus",
    "connect",
]

#: Códigos POISON que produce la verificación de firma — 07-signing.md §7.
#:
#: Se distinguen del resto de POISON solo para las métricas: `outcome="invalid_signature"`
#: separa "un productor está publicando basura" de "un productor está publicando eventos
#: que no son suyos", que son dos incidentes distintos con dos respuestas distintas.
_SIGNING_CODES: Final[frozenset[str]] = frozenset(
    {"MISSING_SIGNATURE", "INVALID_SIGNATURE", "UNKNOWN_SIGNING_KEY", "SIGNING_KEY_MISMATCH"}
)

#: Códigos que produce la validación L3 al consumir — 00-protocol.md §5.
#:
#: Mismo motivo que `_SIGNING_CODES`: el `dlqreason` sigue siendo `permanent` (es el enum
#: cerrado de 04-errors.md §1), pero el `outcome` de la métrica distingue "este consumidor
#: rechaza el evento" de "el productor está publicando payloads que violan su contrato".
#: Son dos incidentes con dos dueños distintos.
_SCHEMA_CODES: Final[frozenset[str]] = frozenset({"INVALID_SCHEMA", "SCHEMA_NOT_FOUND"})



#: Tope del cierre de la conexión: con el broker parado, el socket puede no terminar de cerrarse.
_CLOSE_WAIT_S: Final = 5.0

# ─── Opciones ────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class PoisonInfo:
    subject: str
    error: BaseException
    raw: bytes


@dataclass(frozen=True)
class DlqInfo:
    subject: str
    event: FluxEvent[Any]
    classification: Classification


@dataclass(frozen=True)
class ConnectOptions:
    """Configuración de la conexión. La construye `connect()` a partir de sus kwargs."""

    #: `nats://host:4222`, o varios para HA.
    servers: str | Sequence[str]
    #: Nombre del servicio. Alimenta `source` y los nombres de durable consumer.
    service: str
    #: `produccion`, `staging`, `dev`. Alimenta `source`.
    environment: str
    #: SemVer del servicio. Va en `producerversion`.
    version: str
    #: Tenant por defecto de los eventos publicados (sin él, `system`), y filtro por defecto al
    #: consumir. `None` es «no dicho»: en estado no hay tenant por defecto — 10-state.md §2.4.
    tenant_id: str | None = None
    #: Aislamiento entre tenants — 09-multitenancy.md §3.
    #:
    #: `"strict"`: toda suscripción filtra por tenant, y suscribirse sin tenant
    #: configurado es un **error de configuración**. Un filtro que hay que acordarse de
    #: poner es un filtro que alguien olvidará, y el fallo —ver los datos de otro tenant—
    #: no produce ningún error: produce un incidente de privacidad que se descubre
    #: semanas después.
    #:
    #: `"off"` (default): el filtrado sigue ocurriendo si hay `tenant_id`, pero olvidarlo
    #: no rompe nada.
    tenant_isolation: TenantIsolation = "off"
    #: Clasificación por defecto. Ver 06-security.md §5.
    classification: DataClassification = "internal"
    #: Firma Ed25519 de eventos. Extensión OPCIONAL — 07-signing.md. Traslada la
    #: autenticidad del canal al evento: un evento firmado sigue siendo verificable
    #: dentro de un fichero, un backup o un correo, donde ya no hay ACL.
    signing: SigningOptions | None = None
    #: Destino de métricas. Los nombres y etiquetas los fija el protocolo
    #: (08-observability.md), no la aplicación: si cada SDK nombrara a su manera, un panel
    #: del ecosistema sería imposible. El default no registra nada.
    metrics: MetricsSink = NO_METRICS
    #: Mapa exacto subject → URI de `dataschema`. Gana sobre `schema_base_url`.
    schemas: Mapping[str, str] = field(default_factory=dict)
    #: Base para derivar `dataschema` cuando no está en `schemas`.
    schema_base_url: str | None = None
    #: Validación L3 contra el JSON Schema del evento. Ver validation.py.
    #:
    #: Con `mode="strict"`, publicar un payload que viola su contrato falla en el
    #: productor en vez de aparecer como un misterio en un consumidor de otro equipo la
    #: semana que viene — 00-protocol.md §5. El default (`off`) es L2 y no cuesta nada.
    validation: ValidationOptions | None = None
    #: Cada cuánto sondear `num_pending` de cada consumidor, en ms. `0` lo desactiva.
    #:
    #: No es opcional por capricho: `flux_consumer_pending` es la ÚNICA señal que delata a
    #: un consumidor cuyo bucle murió, porque la conexión sigue reportándose sana y el
    #: healthcheck dice que todo va bien (08-observability.md §4). Pero el dato solo se
    #: obtiene preguntándole al servidor, así que hace falta un sondeo.
    pending_poll_ms: float = DEFAULT_PENDING_POLL_MS
    #: Política de clasificación de errores. Ver classify.py.
    classifier: ClassifierOptions | None = None
    credentials: Credentials | None = None
    tls: TlsOptions | None = None
    #: Se invoca ante un POISON. Es el único caso que debe despertar a alguien.
    on_poison: Callable[[PoisonInfo], None] | None = None
    #: Se invoca al enrutar cualquier evento a la DLQ.
    on_dlq: Callable[[DlqInfo], None] | None = None
    #: Logger opcional. Por defecto, silencio.
    logger: logging.Logger | None = None


@dataclass(frozen=True)
class HandlerContext:
    """Lo que el handler recibe además del evento."""

    #: Nº de entrega, empezando en 1.
    attempt: int
    max_attempts: int
    subject: str

    def ack(self) -> None:
        """
        Confirma el evento. Es un no-op: devolver normalmente del handler hace lo mismo.

        Existe porque los ejemplos de la spec terminan en `return ctx.ack()` y porque
        escribirlo obliga a pensar en la idempotencia (03-delivery.md §4) — que es el
        único requisito de admisión al ecosistema.
        """


Handler = Callable[[FluxEvent[Any], HandlerContext], Awaitable[None] | None]


class Subscription:
    """Handle de una suscripción viva. No expone nada de NATS."""

    def __init__(self, subject: str, durable: str, stop: Callable[[], Awaitable[None]]) -> None:
        self.subject = subject
        self.durable = durable
        self._stop = stop

    async def unsubscribe(self) -> None:
        await self._stop()


# ─── Errores del cliente ─────────────────────────────────────────────────────


class ConsumerConfigMismatchError(RuntimeError):
    def __init__(self, durable: str, differences: Sequence[tuple[str, Any, Any]]) -> None:
        detail = "\n".join(
            f"  {field_}: solicitado {requested!r}, efectivo {effective!r}"
            for field_, requested, effective in differences
        )
        super().__init__(
            f'el servidor devolvió una configuración distinta de la solicitada para "{durable}":\n'
            f"{detail}\n"
            f"JetStream sobrescribe algunos campos en silencio (03-delivery.md §2.1)."
        )
        self.durable = durable
        self.differences = list(differences)


def _same_duration(requested_s: float, effective: Any) -> bool:
    """
    ¿Coinciden dos duraciones que pueden venir en unidades distintas?

    `nats-py` convierte `ack_wait` de nanosegundos a segundos al leer la respuesta del
    servidor, pero según la versión deja `backoff` tal cual llegó (nanosegundos).
    Aceptar ambas representaciones evita un falso positivo de "config alterada" que
    haría fallar el arranque de todo servicio Python del ecosistema.
    """
    if not isinstance(effective, (int, float)):
        return False
    return math.isclose(effective, requested_s, rel_tol=1e-6) or math.isclose(
        effective, requested_s * 1e9, rel_tol=1e-6
    )


def _compact(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8", "replace")


def _ttl_headers(classification: str) -> dict[str, str]:
    """`Nats-TTL` según la clasificación — 06-security.md §5."""
    segundos = RETENTION_SECONDS.get(classification)
    return {} if segundos is None else {"Nats-TTL": str(segundos)}


def _declared_classification(raw: bytes) -> str | None:
    """La clasificación que un cuerpo que no se puede tratar como evento dice de sí mismo."""
    try:
        valor = json.loads(raw)["dataclassification"]
    except Exception:
        return None
    return valor if isinstance(valor, str) and valor in VALID_CLASSIFICATIONS else None


def _ttl_disabled(e: BaseException) -> bool:
    """10166: el stream no tiene `allow_msg_ttl` y el broker rechaza el mensaje (A-260)."""
    return getattr(e, "err_code", None) == 10166


def _ttl_not_provisioned(stream: str, classification: str) -> NotProvisionedError:
    horas = RETENTION_SECONDS[classification] // 3600
    return NotProvisionedError(
        f'el stream "{stream}" no admite caducidad por mensaje (`allow_msg_ttl`), y un evento '
        f"`{classification}` debe borrarse a las {horas} h (06-security.md §5). No se ha "
        f"publicado. Actualízalo con `flux provision <services.json>`, con credenciales de "
        f"operación; no toca los mensajes que ya tiene."
    )


def _only_filter(config: Any, subject: str | None) -> bool:
    """
    ¿Es `subject` el único filtro? Con varios, o con ninguno, el broker no escribe `filter_subject`
    y un durable que no dijera nada entregaría lo que no se pidió (A-302).
    """
    filtros = getattr(config, "filter_subjects", None) or []
    uno = getattr(config, "filter_subject", None) or (filtros[0] if len(filtros) == 1 else None)
    return uno == subject and len(filtros) <= 1


class _HandlerCancelled(RuntimeError):
    def __init__(self) -> None:
        super().__init__("el handler terminó con CancelledError")


async def _run_handler(handler: Handler, event: FluxEvent[Any], ctx: HandlerContext) -> None:
    """
    El handler, en su propia tarea: un `CancelledError` suyo (una subtarea cancelada) es un fallo del
    handler y no la parada del SDK. Sin separarlos, mataba el bucle de consumo en silencio.
    """
    try:
        result = handler(event, ctx)
    except asyncio.CancelledError:
        raise _HandlerCancelled() from None
    if not inspect.isawaitable(result):
        return
    tarea = asyncio.ensure_future(result)
    try:
        await asyncio.wait({tarea})
    except asyncio.CancelledError:
        tarea.cancel()
        raise
    if tarea.cancelled():
        raise _HandlerCancelled()
    tarea.result()


# ─── Cliente ─────────────────────────────────────────────────────────────────


class FluxBus:
    def __init__(
        self,
        nc: nats.NATS,
        js: JetStreamContext,
        options: ConnectOptions,
        denials: DenialHub | None = None,
    ) -> None:
        self._nc = nc
        # En `nats-py` el contexto de JetStream hereda de `JetStreamManager`, así que
        # no hay dos objetos como en Node (`js` + `jsm`): este único `js` sirve para
        # publicar y para administrar streams y consumidores.
        self._js = js
        self._denials = denials or DenialHub(options.service, self._log)
        self._closing = asyncio.Event()
        options = isolate(options)
        self._opts = options
        self._classify = create_classifier(options.classifier)
        self._source = source_uri(options.environment, options.service)
        self._loops: set[PullLoop] = set()
        # Durable → etiqueta de métricas (sin el tenant), y lo pendiente de cada uno.
        self._labels: dict[str, str] = {}
        self._pending: dict[tuple[str, str], int] = {}
        self._ensured: set[str] = set()
        self._polls: set[asyncio.Task[None]] = set()
        self._metrics: MetricsSink = options.metrics
        # Se construyen aquí y no por evento: parsear un PEM en la ruta caliente sería
        # tirar el throughput por comodidad de escritura.
        signing = options.signing or SigningOptions()
        self._signer: Signer | None = create_signer(signing)
        self._verifier: Verifier | None = create_verifier(signing, options.logger)
        # Igual con el validador L3: compilar los esquemas por evento sería tirar el
        # throughput, y un bundle ausente o un esquema roto deben romper el ARRANQUE, que
        # es donde se ve un fallo de configuración — 00-protocol.md §5.
        self._validation = options.validation or ValidationOptions()
        self._validate: Validator | None = create_validator(self._validation, options.logger)
        self._metrics.connection_state(ConnectionState.CONNECTED)
        self._rpc = RpcClient(self)

    # ─── petición/respuesta ───────────────────────────────────────────────────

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
        """
        Una orden o un cálculo con respuesta inmediata (11-request-reply.md). Devuelve el `data` de
        la respuesta. `operation` es `<dominio>.<agregado>.v<major>.<operacion>`, sin `rpc.`.

        `timeout_ms` es el de UN intento (5000 por defecto, 25000 como máximo). `retries` repite solo
        ante `RPC_UNAVAILABLE` y `RPC_TIMEOUT`, con el mismo `id`: quien responde debe deduplicar.
        """
        return await self._rpc.request(
            operation,
            data,
            timeout_ms=timeout_ms,
            aggregate_id=aggregate_id,
            tenant_id=tenant_id,
            classification=classification,
            retries=retries,
        )

    async def respond(
        self,
        operation: str,
        handler: RpcHandler,
        *,
        classification: DataClassification | None = None,
        max_concurrent: int = 256,
        max_pending: int = 65_536,
    ) -> Responder:
        """
        Atiende una operación con `handler(data, ctx)`, síncrono o `async`, que devuelve un objeto.
        `RetryableError`/`PermanentError` contestan un error con su código. Las instancias del mismo
        servicio se reparten las peticiones.

        Un handler síncrono corre en el bucle de eventos: lo lento, `async` con `asyncio.to_thread`.
        """
        return await self._rpc.respond(
            operation,
            handler,
            classification=classification,
            max_concurrent=max_concurrent,
            max_pending=max_pending,
        )

    @cached_property
    def state(self) -> "StateClient":
        """Estado replicado: `put`, `delete`, `get` y `watch` — 10-state.md."""
        from .state import StateClient  # `state.py` importa de este módulo

        return StateClient(self)

    # ─── publish ──────────────────────────────────────────────────────────────

    async def publish(
        self,
        subject: str,
        data: Mapping[str, Any],
        *,
        aggregate_id: str | None = None,
        tenant_id: str | None = None,
        classification: DataClassification | None = None,
        time: datetime | str | None = None,
        partition_key: str | None = None,
    ) -> FluxEvent[Any]:
        """
        Publica un evento. El desarrollador solo escribe `subject`, `data` y
        opcionalmente `aggregate_id` — 01-envelope.md §5.

        ⚠️ `aggregate_id` es el atributo `subject` de CloudEvents (`"ped-123"`), NO el
        subject de NATS. Son dos cosas distintas con el mismo nombre y confundirlas es
        el error más frecuente al adoptar CloudEvents sobre NATS (01-envelope.md §2.1).
        """
        parsed = parse_subject(subject)  # falla temprano y con un mensaje útil

        event_id = uuid7()
        inherited = current_context()

        traceparent = inherited.traceparent if inherited is not None else None
        if traceparent is None:
            traceparent = active_traceparent()

        event = build_event(
            subject=subject,
            data=data,
            id=event_id,
            source=self._source,
            producerversion=self._opts.version,
            # El contexto heredado gana sobre el default de conexión: un evento derivado
            # pertenece al tenant del evento que lo causó, no al del servicio.
            tenantid=_first(
                tenant_id,
                inherited.tenantid if inherited is not None else None,
                self._opts.tenant_id,
                "system",
            ),
            dataclassification=_first(classification, self._opts.classification, "internal"),
            dataschema=self._schema_for(subject),
            # Si el evento no nace de otro, se inicializa con su propio id — 01-envelope.md §3.1.
            correlationid=inherited.correlationid if inherited is not None else event_id,
            causationid=inherited.causationid if inherited is not None else None,
            time=time,
            aggregate_id=aggregate_id,
            partitionkey=partition_key,
            traceparent=traceparent,
            tracestate=inherited.tracestate if inherited is not None else None,
        )

        # L3: validar ANTES de publicar. Un payload que viola su contrato debe fallar
        # aquí, en el servicio que lo generó, y no aparecer como un misterio en un
        # consumidor de otro equipo la semana que viene — 00-protocol.md §5.
        if self._validate is not None:
            try:
                self._validate(event, subject)
            except Exception:
                self._metrics.event_published(subject, "invalid_schema")
                raise

        # Firmar es LO ÚLTIMO antes de serializar: la firma cubre el envelope completo,
        # así que cualquier atributo añadido después la invalidaría — 07-signing.md §5.
        publicado = self._signer.sign(event) if self._signer is not None else event

        # Con las extensiones `dlq*`, un evento mayor ya no cabría en la DLQ — 04-errors.md §3.1.
        payload = serialize(publicado, MAX_EVENT_BYTES)

        try:
            await self._ensure_stream_connected(subject, parsed.domain)
            # La cabecera Nats-Msg-Id deduplica reintentos de PUBLICACIÓN dentro de
            # duplicate_window. NO deduplica reentregas de consumo — 03-delivery.md §3.
            headers = {"Nats-Msg-Id": publicado.id, **_ttl_headers(publicado.dataclassification)}
            await publish_until_known(
                lambda timeout: self._denials.guard_publish(
                    self._js.publish(subject, payload, timeout=timeout, headers=dict(headers)),
                    subject,
                ),
                subject=subject,
                connected=lambda: self.connected,
                closing=self._closing,
                denials=self._denials,
                log=self._log,
            )
        except Exception as e:
            self._metrics.event_published(subject, "error")
            if _ttl_disabled(e):
                raise _ttl_not_provisioned(
                    stream_name(parsed.domain), publicado.dataclassification
                ) from e
            raise
        self._metrics.event_published(subject, "ok")
        return publicado

    async def _ensure_stream_connected(self, subject: str, domain: str) -> None:
        """Sin conexión no se pregunta por el stream: el fallo sería otro y no diría la verdad."""
        deadline = time.monotonic() + publish.CONNECT_WAIT_S
        if not await publish.wait_connected(lambda: self.connected, self._closing, deadline):
            raise publish.not_connected(subject)
        try:
            await self._ensure_stream(domain)
        except Exception as e:
            if not self.connected:
                raise publish.not_connected(subject, e) from e
            raise

    def _schema_for(self, subject: str) -> str:
        explicit = self._opts.schemas.get(subject)
        if explicit:
            return explicit

        # El bundle L3 conoce el MINOR real de cada subject: dentro de un mayor todo es
        # BACKWARD-compatible, así que el más alto acepta lo que aceptan los anteriores
        # — 05-compatibility.md §2.
        bundle: SchemaBundle | None = self._validation.bundle
        if bundle is not None:
            del_bundle = schema_uri_for(bundle, subject)
            if del_bundle:
                return del_bundle

        base = self._opts.schema_base_url
        if not base:
            raise ValueError(
                f'no hay dataschema para "{subject}". Declara `schemas["{subject}"]`, '
                f"`schema_base_url`, o pasa un bundle en `validation.bundle` (connect())."
            )
        p = parse_subject(subject)
        # Sin bundle ni mapa explícito solo se puede asumir el .0.0 del mayor. Es
        # suficiente para L2 —el atributo es informativo— pero no para L3.
        return f"{base.rstrip('/')}/{p.domain}/{p.aggregate}/{p.event}/{p.major}.0.0.json"

    # ─── subscribe ────────────────────────────────────────────────────────────

    async def subscribe(
        self,
        subject: str,
        handler: Handler,
        *,
        durable: str | None = None,
        max_ack_pending: int | None = None,
        tenant_id: str | None = None,
    ) -> Subscription:
        """
        Suscribe un handler. El durable se deriva del servicio y el subject
        (02-naming.md §4) salvo que se dé uno explícito.

        El handler puede ser síncrono o `async`. Devolver normalmente = ack; lanzar =
        clasificar y decidir entre nak, DLQ o alerta (04-errors.md).

        Con `tenant_isolation="strict"`, suscribirse sin tenant configurado lanza
        `TenantIsolationError` — 09-multitenancy.md §3.
        """
        parsed = parse_subject(subject)
        # ANTES de tocar el broker: un error de configuración debe romper el arranque,
        # no dejar un consumidor a medio crear.
        if not callable(handler):
            raise TypeError(
                "subscribe(subject, handler): el handler debe ser una función, y llegó "
                f"{type(handler).__name__}. Con otra cosa, cada evento fallaría y acabaría en la DLQ."
            )
        tenant_filter = resolve_tenant_filter(
            subject, self._opts.tenant_id, tenant_id, self._opts.tenant_isolation
        )
        # Cada tenant, su consumidor: uno compartido se reparte los eventos. La etiqueta de
        # las métricas va SIN el tenant, o cada tenant nuevo crearía series.
        etiqueta = durable or durable_name(self._opts.service, subject)
        durable = durable or durable_name(self._opts.service, subject, tenant_filter)
        await self._ensure_stream(parsed.domain)
        await self._ensure_dlq_stream(parsed.domain)

        stream = stream_name(parsed.domain)

        requested = ConsumerConfig(
            # Con `name`, `nats-py` usa `CONSUMER.CREATE.<S>.<d>.<filtro>`: sin él, la API antigua
            # `DURABLE.CREATE`, que ninguna ACL concede (06-security.md §3.5).
            name=durable,
            durable_name=durable,
            filter_subject=subject,
            ack_policy=AckPolicy.EXPLICIT,
            # ack_wait DEBE ser backoff[0]: JetStream lo sobrescribe con ese valor sin
            # avisar. Ver 03-delivery.md §2.1. Y en segundos, no en nanosegundos:
            # `nats-py` hace la conversión (ver `protocol.seconds`).
            ack_wait=seconds(CONSUMER_DEFAULTS.ack_wait_ms),
            max_deliver=CONSUMER_DEFAULTS.max_deliver,
            backoff=[seconds(b) for b in CONSUMER_DEFAULTS.backoff_ms],
            max_ack_pending=max_ack_pending or CONSUMER_DEFAULTS.max_ack_pending,
            deliver_policy=DeliverPolicy.ALL,
            replay_policy=ReplayPolicy.INSTANT,
        )

        nota = ""
        if tenant_filter is not None and durable == durable_name(
            self._opts.service, subject, tenant_filter
        ):
            nota = (
                f' Es el durable del tenant "{tenant_filter}": se declara en `consumes[].tenants` '
                f"del manifiesto (06-security.md §3.0)."
            )
        effective = await self._ensure_consumer(stream, requested, nota)
        self._assert_config_honored(durable, requested, effective)
        self._labels[durable] = etiqueta

        loop = PullLoop(
            nc=self._nc,
            js=self._js,
            stream=stream,
            durable=durable,
            subject=subject,
            dispatch=lambda m, stopped: self._dispatch(
                m, stopped, subject, durable, handler, tenant_filter
            ),
            verify=lambda config: self._assert_config_honored(durable, requested, config),
            log=self._log,
        )
        self._loops.add(loop)
        desde = time.monotonic()
        loop.start()
        try:
            await self._ensure_pull_allowed(loop, stream, durable, desde, nota)
        except BaseException:
            await loop.stop()
            self._loops.discard(loop)
            raise

        # Sondeo de num_pending. Sin él, `flux_consumer_pending` solo se alimenta de los
        # metadatos de los mensajes entregados — y si el bucle muere dejan de llegar
        # mensajes, así que el gauge se queda PLANO en vez de crecer. Un panel mostraría
        # una línea horizontal, indistinguible de "no pasa nada" (08-observability.md §2.3
        # y §4). No se lanza con el sumidero nulo: sería una petición cada 15 s por
        # consumidor para tirar el resultado.
        sondeo: asyncio.Task[None] | None = None
        intervalo = self._pending_poll_seconds()
        if intervalo is not None:
            sondeo = asyncio.create_task(
                self._poll_pending(stream, durable, subject, loop.stopped, intervalo),
                name=f"flux-pending:{durable}",
            )
            self._polls.add(sondeo)
            sondeo.add_done_callback(self._polls.discard)

        async def stop() -> None:
            await loop.stop()
            self._loops.discard(loop)
            self._pending.pop((subject, durable), None)
            if sondeo is not None:
                sondeo.cancel()

        return Subscription(subject, durable, stop)

    async def _ensure_consumer(
        self, stream: str, requested: ConsumerConfig, note: str = ""
    ) -> ConsumerConfig:
        """
        La configuración efectiva del durable, creándolo solo si falta o difiere. Primero se
        consulta: en producción lo crea `flux provision` y el servicio no tiene `CREATE`
        (06-security.md §3.4). `NOT_PROVISIONED` exige la pareja «crear denegado» y «no existe».
        """
        durable, subject = requested.durable_name or "", requested.filter_subject or ""
        consulta = f"$JS.API.CONSUMER.INFO.{stream}.{durable}"
        hint = (
            f'El SDK intentaba consultar el consumidor "{durable}" del stream "{stream}". '
            f"Genera la ACL con `node scripts/gen-acl.mjs`.{note}"
        )

        async def consultar() -> ConsumerConfig | None:
            try:
                info = await self._denials.guard_publish(
                    self._js.consumer_info(stream, durable), consulta, hint=hint
                )
            except NotFoundError as e:
                if e.err_code == 10059:  # falta el stream, no el consumidor
                    raise self._not_provisioned(f'el stream "{stream}"', consulta, note) from e
                return None
            return info.config

        previo = await consultar()
        # `add_consumer` le cambiaría el filtro a un durable de otro subject, y su suscripción
        # dejaría de recibir sin que nada fallara (A-262).
        if previo is not None:
            if not _only_filter(previo, subject):
                raise ConsumerConfigMismatchError(
                    durable,
                    [("filter_subject", subject, previo.filter_subject or previo.filter_subjects)],
                )
            try:
                self._assert_config_honored(durable, requested, previo)
                return previo
            except ConsumerConfigMismatchError:
                pass  # se intenta actualizar; sin permiso, quien llama verá la diferencia

        creacion = f"$JS.API.CONSUMER.CREATE.{stream}.{durable}".lower()
        try:
            return (
                await self._denials.guard(
                    self._js.add_consumer(stream, config=requested),
                    lambda d: d.operation == "publish"
                    and (d.subject == creacion or d.subject.startswith(creacion + ".")),
                    subject=f"$JS.API.CONSUMER.CREATE.{stream}.{durable}.{subject}",
                )
            ).config
        except PermissionDeniedError as e:
            actual = previo or await consultar()
            if actual is None:
                raise self._not_provisioned(
                    f'el consumidor "{durable}" del stream "{stream}"', e.subject, note
                ) from e
            return actual
        except Exception:
            # El servidor rechazó el `add`: se lee lo que hay para decir en qué difiere.
            actual = await consultar()
            if actual is None:
                raise
            return actual

    async def _ensure_pull_allowed(
        self, loop: PullLoop, stream: str, durable: str, since: float, note: str = ""
    ) -> None:
        """
        Un pull denegado no da error: el consumidor se queda mudo (A-20). Tras la primera petición,
        un PING/PONG: el `-ERR` llega antes que el PONG y `nats-py` lo atiende antes de seguir.
        """
        try:
            await asyncio.wait_for(loop.opened.wait(), 2)
            # Dos: `nats-py` puede escribir el `PING` por delante de lo que aún tiene en el búfer.
            await self._nc.flush(timeout=2)
            await self._nc.flush(timeout=2)
        except (asyncio.TimeoutError, TimeoutError, nats.errors.Error) as e:
            self._log(
                "warning",
                '[flux] no se pudo comprobar el permiso de pull de "%s" (%r): sin él no recibirá '
                "nada y solo lo dirá este logger",
                durable,
                e,
            )
        self._denials.check(
            "publish",
            f"$JS.API.CONSUMER.MSG.NEXT.{stream}.{durable}",
            since,
            hint=f'Es el permiso de PEDIR MENSAJES del consumidor "{durable}" del stream '
            f'"{stream}": sin él no recibiría nada.{note}',
        )

    def _not_provisioned(self, que: str, denegado: str, note: str = "") -> NotProvisionedError:
        return NotProvisionedError(
            f'{que} no existe y "{self._opts.service}" no tiene permiso para crearlo (el broker '
            f'denegó publicar en "{denegado}" o no hay quien lo cree). En producción se aprovisiona '
            f"con `flux provision <services.json>`, con credenciales de operación, no las del "
            f"servicio (06-security.md §3).{note}"
        )

    def _assert_config_honored(
        self, durable: str, requested: ConsumerConfig, effective: ConsumerConfig
    ) -> None:
        """
        Requisito L2: verificar que el servidor aplicó lo que se le pidió.
        Es la única defensa contra sobrescrituras silenciosas — 03-delivery.md §2.1.
        """
        diffs: list[tuple[str, Any, Any]] = []

        # Un `durable` reutilizado para otro subject entrega los eventos del primero al
        # handler del segundo, y los suyos no llegan nunca (A-262).
        if not _only_filter(effective, requested.filter_subject):
            filtro = effective.filter_subject or getattr(effective, "filter_subjects", None)
            diffs.append(("filter_subject", requested.filter_subject, filtro))

        if effective.ack_wait is not None and not _same_duration(
            requested.ack_wait or 0, effective.ack_wait
        ):
            diffs.append(("ack_wait", requested.ack_wait, effective.ack_wait))

        for name in ("max_deliver", "max_ack_pending"):
            eff = getattr(effective, name, None)
            req = getattr(requested, name)
            if eff is not None and eff != req:
                diffs.append((name, req, eff))

        req_backoff = list(requested.backoff or [])
        eff_backoff = list(effective.backoff or [])
        if len(eff_backoff) != len(req_backoff) or any(
            not _same_duration(r, e) for r, e in zip(req_backoff, eff_backoff)
        ):
            diffs.append(("backoff", req_backoff, eff_backoff))

        if diffs:
            raise ConsumerConfigMismatchError(durable, diffs)

    # ─── consumo ──────────────────────────────────────────────────────────────

    def _pending_poll_seconds(self) -> float | None:
        """
        Intervalo del sondeo en segundos, o `None` si no procede.

        No procede con `pending_poll_ms = 0` —desactivado explícitamente— ni con el
        sumidero nulo: sería una petición cada 15 s por consumidor para tirar el
        resultado.
        """
        ms = self._opts.pending_poll_ms
        if ms <= 0 or unwrapped_sink(self._opts.metrics) is NO_METRICS:
            return None
        return ms / 1000

    def _label(self, durable: str) -> str:
        """El valor de `consumer` en las métricas: el durable sin el tenant."""
        return self._labels.get(durable, durable)

    def _report_pending(self, subject: str, durable: str, pending: int) -> None:
        """Suma los durables que comparten etiqueta: uno por tenant en el mismo proceso."""
        label = self._label(durable)
        self._pending[(subject, durable)] = pending
        total = sum(
            n for (s, d), n in self._pending.items() if s == subject and self._label(d) == label
        )
        self._metrics.consumer_pending(subject, label, total)

    async def _poll_pending(
        self,
        stream: str,
        durable: str,
        subject: str,
        stopped: asyncio.Event,
        intervalo_s: float,
    ) -> None:
        """
        Sondea `num_pending` cada `pending_poll_ms` — 08-observability.md §2.3.

        Qué mide con precisión: los mensajes del stream **aún no entregados** a este
        consumidor. Un handler lento NO la hace crecer (sus mensajes ya se entregaron y
        esperan ack: eso se ve en el histograma de duración); un consumidor muerto sí, y
        sin techo, mientras la conexión sigue reportándose sana.
        """
        while not stopped.is_set():
            try:
                # Esperar sobre el Event y no `sleep`: al desuscribir, la parada es
                # inmediata en vez de tardar hasta 15 s en notarse.
                await asyncio.wait_for(stopped.wait(), timeout=intervalo_s)
                return
            except (asyncio.TimeoutError, TimeoutError):
                pass
            except asyncio.CancelledError:
                raise

            try:
                info = await self._js.consumer_info(stream, durable)
                self._report_pending(subject, durable, info.num_pending)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                # Un fallo del sondeo NO DEBE afectar al consumo: es telemetría. Se
                # registra y se vuelve a intentar en el siguiente ciclo.
                self._log(
                    "warning", "[flux] no se pudo sondear num_pending de %s: %s", durable, e
                )

    async def _dispatch(
        self,
        m: Msg,
        stopped: asyncio.Event,
        subject: str,
        durable: str,
        handler: Handler,
        tenant_filter: str | None,
    ) -> Disposition:
        attempt, pending = self._delivery_info(m)
        seq = m.metadata.sequence.stream
        max_attempts = CONSUMER_DEFAULTS.max_deliver

        # Los metadatos traen `num_pending` gratis en cada entrega: más fresco que el
        # sondeo y sin coste. Pero NO lo sustituye — si el bucle muere dejan de llegar
        # mensajes y el gauge se quedaría plano en su último valor en vez de crecer, que
        # es exactamente lo contrario de la señal que hace falta (08-observability.md
        # §2.3). Por eso el SDK usa las dos fuentes.
        if pending is not None:
            self._report_pending(subject, durable, pending)

        # POISON se detecta antes del handler: el mensaje no es interpretable, así que
        # el handler nunca llega a verlo — 04-errors.md §1.3.
        try:
            event = parse_event(m.data)
        except Exception as e:
            return await self._poison(m, stopped, subject, durable, attempt, seq, e)

        # Filtrar ANTES del handler: un evento de otro tenant no es un fallo, no es para
        # nosotros. Se confirma y se descarta — 09-multitenancy.md §3.
        if tenant_filter is not None and event.tenantid != tenant_filter:
            return Disposition("ack")

        inicio = time.monotonic()
        aviso_firma: str | None = None
        # ⚠️ Este `try` clasifica errores: dentro va SOLO firma, esquema y handler. El ack y las
        # métricas van en la `Disposition` — 04-errors.md §3.2.
        try:
            # La firma se comprueba ANTES de invocar al handler: si el evento fue
            # manipulado, su payload puede ser perfectamente válido y aun así no venir
            # del productor que dice — 07-signing.md §5.1.
            if self._verifier is not None:
                aviso_firma = self._verifier.check(event)
            # L3 al consumir: el evento es sintácticamente válido pero incumple su
            # contrato. Reintentarlo dará exactamente el mismo resultado, así que la
            # clasificación correcta es PERMANENT — la fija el propio error, que hereda
            # de PermanentError (validation.py), no la política del clasificador.
            #
            # Va DESPUÉS de la firma a propósito: si el evento fue manipulado, su payload
            # puede validar perfectamente y aun así no ser del productor que dice.
            if self._validation.on_consume and self._validate is not None:
                self._validate(event, subject, "read")
            with use_context(context_from_event(event)):
                await _run_handler(handler, event, HandlerContext(attempt, max_attempts, subject))
        except asyncio.CancelledError:
            # El SDK se está cerrando: ni ack ni term. El mensaje se reentregará, que es
            # exactamente el caso que cubre la idempotencia del consumidor.
            raise
        except Exception as e:
            c = self._classify(e)
            tipo_error = type(e).__name__
            message = str(e) or tipo_error
        else:

            def contar() -> None:
                # Una vez por evento, y el aviso de firma gana sobre el `ok` — 07-signing.md §7.1.
                self._metrics.event_consumed(
                    subject, self._label(durable), "invalid_signature" if aviso_firma else "ok"
                )
                self._metrics.handler_duration(subject, self._label(durable), duracion)

            duracion = time.monotonic() - inicio
            return Disposition("ack", after=contar)

        duracion = time.monotonic() - inicio
        # El presupuesto efectivo es el menor entre el del consumidor y el que la
        # clasificación imponga para ESTE error. Así un error desconocido agota su
        # presupuesto acotado sin recortar los 6 intentos de un ECONNRESET
        # reconocido — 04-errors.md §2.1.
        budget = min(max_attempts, c.max_attempts or max_attempts)

        if c.error_class is ErrorClass.RETRYABLE and attempt < budget:
            # Retraso explícito según el backoff canónico, en vez de dejar expirar
            # ack_wait: no retiene la ranura de ack_pending 30 s de más.
            delay_ms = c.retry_after_ms
            if delay_ms is None:
                backoff = CONSUMER_DEFAULTS.backoff_ms
                delay_ms = backoff[min(attempt - 1, len(backoff) - 1)]
            self._log(
                "warning",
                "[flux] RETRYABLE %s en %s (intento %d/%d), reintento en %dms: %s",
                c.code,
                subject,
                attempt,
                budget,
                delay_ms,
                # El texto de la excepción puede citar `data` — 08-observability.md §6.
                f"{tipo_error} (el mensaje se omite: el evento es {event.dataclassification})"
                if event.dataclassification in ("confidential", "restricted")
                else message,
            )
            # ⚠️ El delay solo se honra en la PRIMERA reentrega: con `backoff`
            # configurado —y flux lo configura siempre— JetStream manda el array a
            # partir de la segunda y lo ignora sin avisar (03-delivery.md §2.2).
            return Disposition(
                "nak",
                delay_s=delay_ms / 1000,
                after=lambda: self._metrics.event_retried(subject, self._label(durable), attempt),
            )

        if c.error_class is ErrorClass.POISON:
            reason: DlqReason = "poison"
        elif c.error_class is ErrorClass.RETRYABLE:
            reason = "retryable"  # agotó los reintentos
        else:
            reason = "permanent"

        # Sin guardarlo no hay term(): terminar borraría el evento sin que esté en ningún
        # sitio — 04-errors.md §3.1.
        guardado = await store_in_dlq(
            lambda: self._send_to_dlq(
                subject, event, durable, seq, attempt, reason, f"{c.code}: {message}"
            ),
            que=f"para {subject} (evento {event.id})",
            attempt=attempt,
            stopped=stopped,
            log=self._log,
        )
        if not guardado:
            return Disposition("leave")

        def contar_muerto() -> None:
            # `outcome` distingue la firma inválida del POISON común: son dos incidentes
            # distintos —basura frente a suplantación— y la etiqueta existe para eso
            # (08-observability.md §2.1). El `reason` de la DLQ sigue siendo `poison`,
            # que es el enum de 04-errors.md §1.
            outcome: ConsumeOutcome = reason
            if aviso_firma or c.code in _SIGNING_CODES:
                outcome = "invalid_signature"
            elif c.code in _SCHEMA_CODES:
                outcome = "invalid_schema"
            self._metrics.event_consumed(subject, self._label(durable), outcome)
            self._metrics.event_dlq(subject, self._label(durable), reason, c.code)
            self._metrics.handler_duration(subject, self._label(durable), duracion)
            self._log(
                "error",
                "[flux] DLQ (%s) %s en %s tras %d intento(s): %s",
                reason,
                c.code,
                subject,
                attempt,
                message,
            )
            if self._opts.on_dlq is not None:
                self._opts.on_dlq(DlqInfo(subject=subject, event=event, classification=c))

        return Disposition("term", after=contar_muerto)

    async def _poison(
        self,
        m: Msg,
        stopped: asyncio.Event,
        subject: str,
        durable: str,
        attempt: int,
        seq: int,
        e: Exception,
    ) -> Disposition:
        err = e if isinstance(e, PoisonError) else PoisonError(str(e), cause=e)
        self._log("error", "[flux] POISON en %s: %s", subject, err)
        # El aviso va antes de la DLQ: si la DLQ no contesta, alguien tiene que enterarse igual.
        if self._opts.on_poison is not None:
            self._opts.on_poison(PoisonInfo(subject=subject, error=err, raw=m.data))
        guardado = await store_in_dlq(
            lambda: self._send_raw_to_dlq(subject, m.data, durable, seq, attempt, str(err)),
            que=f"el POISON de {subject} (secuencia {seq})",
            attempt=attempt,
            stopped=stopped,
            log=self._log,
        )
        if not guardado:
            return Disposition("leave")

        def contar() -> None:
            self._metrics.event_consumed(subject, self._label(durable), "poison")
            self._metrics.event_dlq(subject, self._label(durable), "poison", err.code or "POISON")

        return Disposition("term", after=contar)

    @staticmethod
    def _delivery_info(m: Msg) -> tuple[int, int | None]:
        """
        `(intento, num_pending)` de esta entrega.

        Los dos salen del mismo objeto de metadatos y se leen a la vez porque `m.metadata`
        reparsea el subject de reply en cada acceso. `num_pending` puede no venir (un
        mensaje que no sea de JetStream no tiene metadatos), y entonces manda el sondeo.
        """
        try:
            meta = m.metadata
        except Exception:
            return 1, None
        pending = meta.num_pending
        return (meta.num_delivered or 1), (pending if isinstance(pending, int) else None)

    # ─── DLQ ──────────────────────────────────────────────────────────────────

    async def _send_to_dlq(
        self,
        subject: str,
        event: FluxEvent[Any],
        consumer: str,
        seq: int,
        attempts: int,
        reason: DlqReason,
        error: str,
    ) -> None:
        dlq_event = to_dlq_event(
            event, reason=reason, attempts=attempts, consumer=consumer, error=error
        )
        msg_id = dlq_msg_id(event.id, consumer, seq)
        payload = fit_dlq_event(
            dlq_event,
            stream=stream_name(parse_subject(subject).domain),
            seq=seq,
            msg_id=msg_id,
            max_payload=self._nc.max_payload,
        )
        await self._publish_dlq(subject, payload, msg_id, event.dataclassification)

    async def _publish_dlq(
        self, subject: str, payload: bytes, msg_id: str, classification: str
    ) -> None:
        """La copia caduca como el evento: 90 días de un dato que se prometió borrar a los 7 es la misma fuga."""
        destino = dlq_subject(subject)
        try:
            await self._denials.guard_publish(
                self._js.publish(
                    destino,
                    payload,
                    headers={"Nats-Msg-Id": msg_id, **_ttl_headers(classification)},
                ),
                destino,
            )
        except Exception as e:
            if _ttl_disabled(e):
                domain = parse_subject(subject).domain
                raise _ttl_not_provisioned(dlq_stream_name(domain), classification) from e
            raise

    async def _send_raw_to_dlq(
        self, subject: str, raw: bytes, consumer: str, seq: int, attempts: int, error: str
    ) -> None:
        """Un POISON no tiene CloudEvent que preservar; se guarda el cuerpo crudo."""
        envelope_id = uuid7()
        # Lleva el cuerpo entero, así que hereda lo que diga de sí mismo; si no lo dice,
        # puede ser cualquier cosa, también PII — 06-security.md §5.
        classification = _declared_classification(raw) or "confidential"
        # El `id` es nuevo en cada intento: la identidad del mensaje es su secuencia.
        stream = stream_name(parse_subject(subject).domain)
        msg_id = f"poison-{stream}-{consumer}-{seq}"
        envelope = {
            "specversion": "1.0",
            "id": envelope_id,
            "source": self._source,
            "type": "com.flux.system.poison.capturado.v1",
            "time": now_iso(),
            "datacontenttype": "application/json",
            "dataschema": "https://schemas.internal/system/poison/capturado/1.0.0.json",
            "correlationid": envelope_id,
            "tenantid": "system",
            "producerversion": self._opts.version,
            "dataclassification": classification,
            "dlqreason": "poison",
            "dlqattempts": attempts,
            "dlqconsumer": consumer,
            "dlqerror": _truncate_utf8(error, 1024),
            "dlqtime": now_iso(),
            "data": {"originalSubject": subject, "rawBase64": "", "rawBytes": len(raw)},
        }
        # El cuerpo se recorta a lo que quepa junto al resto: una copia que no cabe no entra nunca.
        libre = dlq_limit(msg_id, self._nc.max_payload) - len(_compact(envelope))
        envelope["data"]["rawBase64"] = base64.b64encode(raw).decode("ascii")[
            : max(0, min(libre, 700_000))
        ]
        await self._publish_dlq(subject, _compact(envelope), msg_id, classification)

    # ─── provisión de streams ─────────────────────────────────────────────────

    async def _ensure_stream(self, domain: str) -> None:
        name = stream_name(domain)
        if name in self._ensured:
            return
        await self._add_stream_if_absent(
            name,
            [f"{domain}.>"],
            max_age=seconds(STREAM_DEFAULTS.max_age_ms),
            duplicate_window=seconds(STREAM_DEFAULTS.duplicate_window_ms),
        )
        self._ensured.add(name)

    async def _ensure_dlq_stream(self, domain: str) -> None:
        name = dlq_stream_name(domain)
        if name in self._ensured:
            return
        # Prefijo `dlq.`, no sufijo: si fuese sufijo encajaría con `<domain>.>` y el
        # stream principal capturaría sus propios muertos — 02-naming.md §3.1.
        await self._add_stream_if_absent(
            name, [f"dlq.{domain}.>"], max_age=seconds(STREAM_DEFAULTS.dlq_max_age_ms)
        )
        self._ensured.add(name)

    async def _add_stream_if_absent(
        self, name: str, subjects: list[str], **extra: Any
    ) -> None:
        consulta = f"$JS.API.STREAM.INFO.{name}"
        try:
            await self._denials.guard_publish(
                self._js.stream_info(name),
                consulta,
                hint=f'El SDK intentaba abrir el stream "{name}". Genera la ACL con '
                f"`node scripts/gen-acl.mjs`.",
            )
            return
        except NotFoundError:
            pass
        config = StreamConfig(
            name=name,
            subjects=subjects,
            storage=StorageType.FILE,
            retention=RetentionPolicy.LIMITS,
            discard=DiscardPolicy.OLD,
            # Sin esto el broker rechaza un evento `confidential` — 06-security.md §5.
            allow_msg_ttl=True,
            **extra,
        )
        creacion = f"$JS.API.STREAM.CREATE.{name}"
        try:
            await self._denials.guard_publish(self._js.add_stream(config=config), creacion)
        except PermissionDeniedError as e:
            raise self._not_provisioned(f'el stream "{name}"', creacion) from e

    # ─── ciclo de vida ────────────────────────────────────────────────────────

    @property
    def connected(self) -> bool:
        """¿Conectado AHORA? Mientras la librería reintenta, no — 03-delivery.md §6."""
        return self._nc.is_connected and not self._nc.is_closed

    async def close(self) -> None:
        # Primero quien responde: deja terminar lo aceptado, con la conexión todavía abierta.
        await self._rpc.stop_all()
        self._closing.set()
        await asyncio.gather(*(loop.stop() for loop in list(self._loops)))
        self._loops.clear()
        for task in list(self._polls):
            task.cancel()
        # No `drain()`: con el broker caído lanza y la conexión se queda reconectando. Lo que había
        # que vaciar ya se vació al parar cada consumidor.
        try:
            if self._nc.is_connected:
                await self._nc.flush(timeout=2)
        except Exception as e:
            self._log("warning", "[flux] al cerrar, lo pendiente no llegó al broker: %s", e)
        try:
            await asyncio.wait_for(self._nc.close(), _CLOSE_WAIT_S)
        except Exception as e:
            self._log("warning", "[flux] al cerrar la conexión: %r", e)
        self._metrics.connection_state(ConnectionState.DISCONNECTED)

    def _log(self, level: str, message: str, *args: Any) -> None:
        if self._opts.logger is not None:
            getattr(self._opts.logger, level)(message, *args)


def _first(*values: Any) -> Any:
    """Primer valor no `None`. Equivalente al `??` encadenado del SDK de Node."""
    for v in values:
        if v is not None:
            return v
    return None


async def connect(
    *,
    servers: str | Sequence[str],
    service: str,
    environment: str,
    version: str,
    tenant_id: str | None = None,
    tenant_isolation: TenantIsolation = "off",
    classification: DataClassification = "internal",
    schemas: Mapping[str, str] | None = None,
    schema_base_url: str | None = None,
    classifier: ClassifierOptions | None = None,
    signing: SigningOptions | None = None,
    validation: ValidationOptions | None = None,
    metrics: MetricsSink | None = None,
    pending_poll_ms: float = DEFAULT_PENDING_POLL_MS,
    credentials: Credentials | None = None,
    tls: TlsOptions | None = None,
    on_poison: Callable[[PoisonInfo], None] | None = None,
    on_dlq: Callable[[DlqInfo], None] | None = None,
    logger: logging.Logger | None = None,
) -> FluxBus:
    """
    Conecta al bus. Espera sin límite a un broker que aún no está, y falla en el acto con
    `CONNECTION_REJECTED`, `INVALID_CREDENTIALS` o `INVALID_TLS_OPTIONS` ante lo que no cambia
    por esperar (03-delivery.md §6.1). Una vez conectado, reconecta indefinidamente: sin reconexión, un reinicio del cluster
    obliga a reiniciar todos los servicios — 03-delivery.md §6.

    Sobre el jitter: `nats-py` no expone un parámetro para él (el cliente de Node sí,
    con `reconnectJitter`), así que se aplica aquí desordenando el `reconnect_time_wait`
    de cada proceso al conectar. Consigue lo que el jitter persigue de verdad — que mil
    servicios no reconecten en el mismo milisegundo y tiren el cluster que acaba de
    levantarse — aunque los reintentos de un mismo proceso queden equiespaciados.
    """
    options = ConnectOptions(
        servers=servers,
        service=service,
        environment=environment,
        version=version,
        tenant_id=tenant_id,
        tenant_isolation=tenant_isolation,
        classification=classification,
        schemas=dict(schemas or {}),
        schema_base_url=schema_base_url,
        classifier=classifier,
        signing=signing,
        validation=validation,
        metrics=metrics if metrics is not None else NO_METRICS,
        pending_poll_ms=pending_poll_ms,
        credentials=credentials,
        tls=tls,
        on_poison=on_poison,
        on_dlq=on_dlq,
        logger=logger,
    )

    # Antes de abrir la conexión: son errores de configuración.
    assert_service_name(service)
    auth = build_auth(credentials)
    contexto_tls = build_tls(tls)
    # — 07-signing.md §5.2.
    if (
        signing
        and signing.private_key_pem
        and signing.key_id
        and signing_key_service(signing.key_id) != service
    ):
        raise SigningKeyError(
            f"signing.key_id = {signing.key_id!r} no es una clave de este servicio: DEBE ser "
            f"'{service}-<n>'. Quien verifica rechaza un evento firmado con la clave de otro "
            f"(07-signing.md §5.2)"
        )

    options = isolate(options)
    sink = options.metrics

    # flux_connection_state: 1 conectado, 0 desconectado, 2 reconectando
    # — 08-observability.md §2.1. Sin estos callbacks el gauge valdría 1 hasta close() y
    # no diría nada, que es peor que no publicarlo.
    def _estado(estado: ConnectionState, nivel: str, texto: str) -> None:
        sink.connection_state(estado)
        if logger is not None:
            getattr(logger, nivel)("[flux] %s", texto)

    async def _reconectando() -> None:
        # Con max_reconnect_attempts=-1 una caída SIEMPRE es "reconectando". `nats-py` llama también
        # a este aviso al cerrar, y entonces no hay caída que contar.
        if not (nc_ref and nc_ref[0].is_closed):
            _estado(ConnectionState.RECONNECTING, "warning", "conexión con el broker perdida")

    async def _reconectado() -> None:
        _estado(ConnectionState.CONNECTED, "warning", "conexión con el broker recuperada")

    async def _cerrada() -> None:
        _estado(ConnectionState.DISCONNECTED, "info", "conexión cerrada")

    nc_ref: list[nats.NATS] = []

    def _log(level: str, message: str, *args: Any) -> None:
        if logger is not None:
            getattr(logger, level)(message, *args)

    denials = DenialHub(service, _log)
    fallos = 0

    async def _aviso(e: Exception) -> None:
        nonlocal fallos
        if denials.handle(e):
            return
        if not nc_ref:
            # Mientras se espera al broker, un aviso cada diez intentos.
            fallos += 1
            if fallos % 10 != 1:
                return
        _log("warning", "[flux] aviso de la conexión: %s", str(e) or type(e).__name__)

    nc = await first_connect(
        servers=servers,
        auth=auth,
        tls=contexto_tls,
        con_cert=tls is not None and tls.cert_file is not None,
        log=_log,
        options=dict(
            name=f"{service}@{environment}",
            # Las respuestas y las entregas viajan por el inbox: el común lo lee cualquiera
            # (06-security.md §3.3). No es una opción.
            inbox_prefix=f"_INBOX.{service}",
            max_reconnect_attempts=-1,
            reconnect_time_wait=1.0 + random.random() * 0.5,
            # Sin conexión, `nats-py` guarda lo publicado y lo envía al volver aunque `publish()`
            # ya hubiera fallado. Con 0 lo rechaza en el acto.
            pending_size=0,
            error_cb=_aviso,
            disconnected_cb=_reconectando,
            reconnected_cb=_reconectado,
            closed_cb=_cerrada,
        ),
    )
    nc_ref.append(nc)
    return FluxBus(nc, nc.jetstream(), options, denials)
