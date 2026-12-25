"""
Lo puro del estado replicado: nombres, validaciones y sobres.
Contrato normativo: specification/10-state.md

Sin reloj, sin UUID y sin red: `id`, `time` y `dlqtime` vienen de fuera, para que los bytes sean los
mismos en todos los SDKs (§2.6; arnés cruzado `state-*`).
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Final, Mapping

from .envelope import (
    DataClassification,
    DlqReason,
    FluxEvent,
    InvalidEnvelopeInputError,
    _truncate_utf8,
    iso_utc,
)
from .errors import InvalidDataClassificationError
from .protocol import assert_not_reserved_domain
from .state_errors import (
    InvalidStateContractError,
    InvalidStateKeyError,
    InvalidTenantForStateError,
    MissingAggregateVersionError,
    RestrictedStateEntryError,
    StateSubjectMismatchError,
)

__all__ = [
    "AGGREGATE_VERSION_MAX",
    "STATE_CONFLICT_CODES",
    "STATE_MAX_ATTEMPTS",
    "STATE_REPLICA_MAX",
    "TOMBSTONE_DATASCHEMA",
    "UNCLASSIFIED_DLQ_ERROR",
    "StateContract",
    "parse_state_contract",
    "assert_state_key",
    "assert_state_tenant",
    "aggregate_version_of",
    "state_classification",
    "state_stream_name",
    "state_subject",
    "state_type",
    "state_tombstone_type",
    "state_dataschema",
    "state_durable_name",
    "state_filter_subject",
    "state_dlq_subject",
    "build_state_event",
    "build_state_tombstone",
    "to_state_dlq_event",
    "build_unreadable_state_dlq_event",
    "assert_identity",
]

_KEY: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")
_TENANT: Final = re.compile(r"[a-z0-9]+(-[a-z0-9]+)*")
_TENANT_MAX_LENGTH: Final = 64
_CONTRACT: Final = re.compile(r"[a-z0-9]+(-[a-z0-9]+)*\.[a-z0-9]+(-[a-z0-9]+)*\.v[1-9][0-9]{0,3}")
_SERVICE: Final = re.compile(r"[a-z0-9]+(-[a-z0-9]+)*")

AGGREGATE_VERSION_MAX: Final = 2**53 - 1
STATE_MAX_ATTEMPTS: Final = 3
#: Los DOS códigos del conflicto de secuencia: 10071 (con número) y 10164 (cluster, bajo carrera).
STATE_CONFLICT_CODES: Final = (10071, 10164)
STATE_REPLICA_MAX: Final = 999
TOMBSTONE_DATASCHEMA: Final = "https://schemas.internal/system/state/eliminado/1.0.0.json"
_SCHEMA_BASE: Final = "https://schemas.internal"
_CLASSIFICATIONS: Final = ("public", "internal", "confidential")
UNCLASSIFIED_DLQ_ERROR: Final = (
    "error sin clasificar de la aplicación; el mensaje se omite para no copiar datos a la DLQ "
    "(10-state.md §6)"
)


@dataclass(frozen=True)
class StateContract:
    contract: str
    domain: str
    aggregate: str
    major: int


def parse_state_contract(contract: object) -> StateContract:
    """Primero el dominio reservado y después la forma: el orden de §3.6."""
    if not isinstance(contract, str):
        raise InvalidStateContractError(contract, "debe ser una cadena")
    assert_not_reserved_domain(contract, "contrato")
    if not _CONTRACT.fullmatch(contract):
        n = len(contract.split("."))
        raise InvalidStateContractError(
            contract,
            f"debe tener exactamente 3 tokens, tiene {n}"
            if n != 3
            else "formato esperado <dominio>.<agregado>.v<major> (versión de 1 a 4 dígitos)",
        )
    domain, aggregate, version = contract.split(".")
    return StateContract(contract, domain, aggregate, int(version[1:]))


def assert_state_key(key: object) -> None:
    # `fullmatch`: con `match` + `$` pasaría un salto de línea al final (§2.3).
    if not isinstance(key, str) or not _KEY.fullmatch(key):
        raise InvalidStateKeyError(key)


def assert_state_tenant(tenant: object) -> None:
    if (
        not isinstance(tenant, str)
        or len(tenant) > _TENANT_MAX_LENGTH
        or not _TENANT.fullmatch(tenant)
    ):
        raise InvalidTenantForStateError(tenant)


def _valid_version(v: object) -> bool:
    # `bool` es un `int` en Python, y `7.0` no es un entero (§3.4).
    return isinstance(v, int) and not isinstance(v, bool) and 1 <= v <= AGGREGATE_VERSION_MAX


def aggregate_version_of(data: object) -> int:
    """El `aggregateVersion` de un `data`, o `MISSING_AGGREGATE_VERSION`."""
    if not isinstance(data, Mapping) or "aggregateVersion" not in data:
        raise MissingAggregateVersionError()
    v = data["aggregateVersion"]
    if not _valid_version(v):
        raise MissingAggregateVersionError(v, present=True)
    return v


def state_classification(classification: object) -> DataClassification:
    """`None` → `confidential`; `restricted` o fuera del enum → `INVALID_DATACLASSIFICATION`."""
    if classification is None:
        return "confidential"
    if not isinstance(classification, str) or classification not in _CLASSIFICATIONS:
        raise InvalidDataClassificationError(classification, "estado")
    return classification  # type: ignore[return-value]


# ─── Nombres ─────────────────────────────────────────────────────────────────


def state_stream_name(domain: str) -> str:
    return f"STATE_{domain.replace('-', '_').upper()}"


def state_subject(contract: str, tenant_id: str, key: str) -> str:
    """El subject de NATS de una entrada. No es el atributo `subject` de CloudEvents (la clave)."""
    c = parse_state_contract(contract)
    assert_state_key(key)
    assert_state_tenant(tenant_id)
    return f"state.{c.contract}.{tenant_id}.{key}"


def state_type(contract: str) -> str:
    c = parse_state_contract(contract)
    return f"com.flux.state.{c.domain}.{c.aggregate}.v{c.major}"


def state_tombstone_type(contract: str) -> str:
    c = parse_state_contract(contract)
    return f"com.flux.state.{c.domain}.{c.aggregate}.deleted.v{c.major}"


def state_dataschema(contract: str, base: str = _SCHEMA_BASE) -> str:
    c = parse_state_contract(contract)
    return f"{base.rstrip('/')}/state/{c.domain}/{c.aggregate}/{c.major}.0.0.json"


def state_durable_name(
    service: str, contract: str, tenant_id: str | None = None, replica: int | None = None
) -> str:
    """`<servicio>__state_<dom>_<agr>_v<M>[__<tenant>][__R<n>]` (§5.2)."""
    if not _SERVICE.fullmatch(service):
        raise ValueError(
            f"el nombre de servicio {service!r} no puede ir en un durable: minúsculas, dígitos y "
            f"guiones (02-naming.md §4)"
        )
    c = parse_state_contract(contract)
    nombre = (
        f"{service}__state_{c.domain.replace('-', '_')}_{c.aggregate.replace('-', '_')}_v{c.major}"
    )
    if tenant_id is not None:
        assert_state_tenant(tenant_id)
        nombre += f"__{tenant_id.replace('-', '_')}"
    if replica is not None:
        if (
            not isinstance(replica, int)
            or isinstance(replica, bool)
            or not 0 <= replica <= STATE_REPLICA_MAX
        ):
            raise ValueError(
                f"`replica` debe ser un entero de 0 a {STATE_REPLICA_MAX} (02-naming.md §4.1)"
            )
        nombre += f"__R{replica}"
    return nombre


def state_filter_subject(contract: str, tenant_id: str | None = None) -> str:
    c = parse_state_contract(contract)
    if tenant_id is not None:
        assert_state_tenant(tenant_id)
    return f"state.{c.contract}.{'*' if tenant_id is None else tenant_id}.*"


def state_dlq_subject(contract: str) -> str:
    """Sin tenant ni clave, para que no se multiplique por ellos (§6)."""
    return f"dlq.state.{parse_state_contract(contract).contract}"


# ─── Sobres ──────────────────────────────────────────────────────────────────


def _sobre(
    *,
    type: str,
    id: str,
    source: str,
    time: datetime | str,
    correlationid: str,
    producerversion: str,
    **resto: Any,
) -> FluxEvent[Any]:
    """Los atributos que rellena el SDK no llegan vacíos, con el código que daría el parser."""
    for nombre, valor, code in (
        ("id", id, "MISSING_REQUIRED_ATTRIBUTE"),
        ("source", source, "MISSING_REQUIRED_ATTRIBUTE"),
        ("correlationid", correlationid, "MISSING_REQUIRED_EXTENSION"),
        ("producerversion", producerversion, "MISSING_REQUIRED_EXTENSION"),
    ):
        if not isinstance(valor, str) or valor == "":
            raise InvalidEnvelopeInputError(
                f"`{nombre}` es obligatorio, y debe ser una cadena no vacía (01-envelope.md §5)",
                code=code,
            )
    return FluxEvent(
        type=type,
        id=id,
        source=source,
        time=iso_utc(time),
        correlationid=correlationid,
        producerversion=producerversion,
        **resto,
    )


def build_state_event(
    *,
    contract: str,
    tenant_id: str,
    key: str,
    data: Mapping[str, Any],
    id: str,
    source: str,
    time: datetime | str,
    correlationid: str,
    producerversion: str,
    classification: str | None = None,
    dataschema: str | None = None,
    causationid: str | None = None,
    traceparent: str | None = None,
    tracestate: str | None = None,
) -> FluxEvent[Any]:
    """El sobre de un `put`: valida lo mismo que `put` (§3.6, salvo L3)."""
    c = parse_state_contract(contract)
    assert_state_key(key)
    assert_state_tenant(tenant_id)
    aggregate_version_of(data)
    return _sobre(
        type=state_type(c.contract),
        id=id,
        source=source,
        time=time,
        correlationid=correlationid,
        producerversion=producerversion,
        dataclassification=state_classification(classification),
        dataschema=state_dataschema(c.contract) if dataschema is None else dataschema,
        subject=key,
        tenantid=tenant_id,
        causationid=causationid,
        partitionkey=key,
        traceparent=traceparent,
        tracestate=tracestate,
        data=dict(data),
    )


def build_state_tombstone(
    *,
    contract: str,
    tenant_id: str,
    key: str,
    aggregate_version: int,
    id: str,
    source: str,
    time: datetime | str,
    correlationid: str,
    producerversion: str,
    causationid: str | None = None,
    traceparent: str | None = None,
    tracestate: str | None = None,
) -> FluxEvent[Any]:
    """La lápida de un `delete`: `dataschema` fijo, `internal` y solo la versión (§4)."""
    c = parse_state_contract(contract)
    assert_state_key(key)
    assert_state_tenant(tenant_id)
    version = aggregate_version_of({"aggregateVersion": aggregate_version})
    return _sobre(
        type=state_tombstone_type(c.contract),
        id=id,
        source=source,
        time=time,
        correlationid=correlationid,
        producerversion=producerversion,
        dataclassification="internal",
        dataschema=TOMBSTONE_DATASCHEMA,
        subject=key,
        tenantid=tenant_id,
        causationid=causationid,
        partitionkey=key,
        traceparent=traceparent,
        tracestate=tracestate,
        data={"aggregateVersion": version},
    )


def to_state_dlq_event(
    event: FluxEvent[Any],
    *,
    key: str,
    revision: int,
    reason: DlqReason,
    attempts: int,
    consumer: str,
    error: str,
    dlqtime: datetime | str,
) -> FluxEvent[Any]:
    """
    El sobre original **sin su dato** (la DLQ guarda 90 días y el dueño puede haberlo borrado) y sin
    la firma, que era de ese dato (§6). `key` es la del subject de NATS.
    """
    return replace(
        event,
        signkeyid=None,
        signature=None,
        dlqreason=reason,
        dlqattempts=attempts,
        dlqconsumer=consumer,
        dlqerror=_truncate_utf8(error, 1024),
        dlqtime=iso_utc(dlqtime),
        data={"key": key, "revision": revision},
    )


def build_unreadable_state_dlq_event(
    *,
    contract: str,
    tenant_id: str,
    key: str,
    revision: int,
    source: str,
    producerversion: str,
    id: str,
    time: datetime | str,
    reason: DlqReason,
    attempts: int,
    consumer: str,
    error: str,
    dlqtime: datetime | str,
    dataschema: str | None = None,
) -> FluxEvent[Any]:
    """Un mensaje ilegible no se copia: se sintetiza un sobre con lo único fiable, el subject (§6)."""
    c = parse_state_contract(contract)
    # La clave y el tenant del subject van tal cual, aunque no cumplan las reglas: son los del broker.
    sintetico = _sobre(
        type=state_type(c.contract),
        id=id,
        source=source,
        time=time,
        correlationid=id,
        producerversion=producerversion,
        dataclassification="internal",
        dataschema=state_dataschema(c.contract) if dataschema is None else dataschema,
        subject=key,
        tenantid=tenant_id,
        partitionkey=key,
        data={},
    )
    return to_state_dlq_event(
        sintetico,
        key=key,
        revision=revision,
        reason=reason,
        attempts=attempts,
        consumer=consumer,
        error=error,
        dlqtime=dlqtime,
    )


def assert_identity(event: FluxEvent[Any], contract: str, tenant_id: str, key: str) -> bool:
    """
    Las comprobaciones de §5.4 que no dependen de la configuración. Devuelve si es una lápida.
    """
    if event.tenantid != tenant_id:
        raise StateSubjectMismatchError("tenantid", event.tenantid, tenant_id)
    if event.subject != key:
        raise StateSubjectMismatchError("subject", event.subject, key)
    esperado = state_type(contract)
    deleted = event.type == state_tombstone_type(contract)
    if not deleted and event.type != esperado:
        raise StateSubjectMismatchError("type", event.type, esperado)
    if event.dataclassification == "restricted":
        raise RestrictedStateEntryError()
    return deleted
