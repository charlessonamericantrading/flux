"""
Errores de la capacidad `state`.
Contrato normativo: specification/04-errors.md §6 y specification/10-state.md

La lista es CERRADA (siete códigos, `RESERVED_DOMAIN` incluido) y el código es fijo: la
aplicación no
puede sustituirlo. Ningún mensaje lleva valores de `data`: acaba en logs y en `dlqerror`.
"""

from __future__ import annotations

from .errors import PermanentError, PoisonError, ReservedDomainError, RetryableError

__all__ = [
    "InvalidStateContractError",
    "InvalidTenantForStateError",
    "InvalidStateKeyError",
    "MissingAggregateVersionError",
    "StateSubjectMismatchError",
    "StateConflictError",
    "RestrictedStateEntryError",
    "ReservedDomainError",
]


def _citar(valor: object) -> str:
    """Un identificador opaco (clave, tenant) sin que un valor largo o raro llene un log."""
    if not isinstance(valor, str):
        return f"un valor de tipo {type(valor).__name__}"
    texto = repr(valor)
    return texto if len(texto) <= 70 else f"{texto[:67]}…'"


class InvalidStateContractError(PermanentError):
    """No es `<dominio>.<agregado>.v<major>`."""

    def __init__(self, contract: object, motivo: str) -> None:
        super().__init__(
            f"contrato de estado inválido {_citar(contract)}: {motivo}. Un contrato es "
            f"`<dominio>.<agregado>.v<major>` —el "
            f"subject del estado sin `state.`, sin tenant y sin "
            f"clave—, en minúsculas y kebab-case: `clientes.cliente.v1` (10-state.md §2.2).",
            code="INVALID_STATE_CONTRACT",
        )
        self.contract = contract


class InvalidTenantForStateError(PermanentError):
    """El tenant no vale para estado, o no se pudo resolver ninguno."""

    def __init__(self, tenant: object) -> None:
        super().__init__(
            "no hay tenant para esta operación de estado. En estado NO hay tenant por defecto (ni "
            '"system" implícito): pásalo en `tenant_id=` o fija `tenant_id` en connect() '
            "(10-state.md §2.4)."
            if tenant is None
            else f"el tenant {_citar(tenant)} no es válido para estado: debe cumplir "
            "^[a-z0-9]+(-[a-z0-9]+)*$ y tener como máximo 64 caracteres, porque va dentro del "
            "subject de NATS. Se da en `tenant_id=` o en connect() (10-state.md §2.4).",
            code="INVALID_TENANT_FOR_STATE",
        )
        self.tenant = tenant


class InvalidStateKeyError(PermanentError):
    """La clave no cabe en un token de NATS."""

    def __init__(self, key: object) -> None:
        super().__init__(
            f"la clave {_citar(key)} no es válida: debe cumplir "
            f"^[A-Za-z0-9][A-Za-z0-9_-]{{0,127}}$ "
            f"(un único token de NATS, sin puntos, comodines ni espacios, y sin empezar por «_», "
            f"reservado al protocolo). El broker NO la valida y no se escapa sola. Usa un "
            f"identificador opaco, nunca un email (10-state.md §2.3).",
            code="INVALID_STATE_KEY",
        )
        self.key = key


class MissingAggregateVersionError(PermanentError):
    """`data.aggregateVersion` falta o no es un entero válido."""

    def __init__(self, received: object = None, *, present: bool = False) -> None:
        # Un número sí se cita (no es PII y explica el fallo); de lo demás, solo el tipo.
        if not present:
            que = "no hay ninguno"
        elif isinstance(received, (int, float)) and not isinstance(received, bool):
            que = f"llegó {received!r}"
        elif received is None:
            que = "llegó null"
        elif isinstance(received, str):
            que = "llegó una cadena"
        else:
            que = f"llegó un valor de tipo {type(received).__name__}"
        super().__init__(
            f"`data.aggregateVersion` debe ser un entero ≥ 1 y ≤ 9007199254740991 (2^53 − 1); "
            f"{que}. "
            f"Lo pone el DUEÑO del agregado: el SDK ni lo inventa "
            f"ni lo incrementa (10-state.md §3.4).",
            code="MISSING_AGGREGATE_VERSION",
        )


class StateSubjectMismatchError(PoisonError):
    """El sobre no coincide con el subject de NATS en el que llegó: miente sobre su identidad."""

    def __init__(self, attribute: str, envelope_value: object, subject_value: str) -> None:
        super().__init__(
            f"el atributo `{attribute}` del sobre ({_citar(envelope_value)}) no coincide "
            f"con el del "
            f"subject de NATS en el que llegó la entrada ({_citar(subject_value)}). La entrada "
            f"NO se "
            f"aplica: la clave conserva su valor anterior (10-state.md §5.4).",
            code="STATE_SUBJECT_MISMATCH",
        )
        self.attribute = attribute


class StateConflictError(RetryableError):
    """El chequeo de secuencia agotó sus intentos: otra instancia escribe la misma clave."""

    def __init__(self, contract: str, key: str, attempts: int) -> None:
        super().__init__(
            f'la clave {_citar(key)} de "{contract}" cambió entre la lectura y la publicación las '
            f"{attempts} veces: se agotaron los {attempts} intentos del put condicional. Es "
            f"reintentable: un nuevo intento relee y lo resuelve, o termina en `stale` "
            f"(10-state.md §3.2).",
            code="STATE_CONFLICT",
        )
        self.contract = contract
        self.key = key
        self.attempts = attempts


class RestrictedStateEntryError(PoisonError):
    """
    Una entrada que LLEGA con `restricted`. Mismo código que `InvalidDataClassificationError`, pero
    POISON: el error es de quien la escribió, no de quien la lee.
    """

    def __init__(self) -> None:
        super().__init__(
            'una entrada de estado no puede llevar dataclassification "restricted": caduca a las '
            "24 h y no cabe en un almacén que no caduca. La entrada NO se aplica (10-state.md §7).",
            code="INVALID_DATACLASSIFICATION",
        )
