"""Petición/respuesta sin broker: nombres, sobres, comprobación de la respuesta y códigos."""

from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path

import pytest

import conformance_harness as arnes
from flux.envelope import build_event, serialize
from flux.errors import FluxError, PermanentError, RetryableError
from flux.rpc_errors import (
    InvalidRpcCallError,
    RpcInvalidReplyError,
    RpcMessageTooLargeError,
    RpcTimeoutError,
    RpcUnavailableError,
    StaleRequestError,
)
from flux.rpc_protocol import (
    RpcRequestRef,
    build_rpc_error,
    build_rpc_reply,
    build_rpc_request,
    check_rpc_reply,
    encode_rpc_message,
    parse_rpc_operation,
    resolve_rpc_timeout,
)

RAIZ = Path(__file__).resolve().parents[2]
PROTOCOLO = json.loads((RAIZ / "protocol.json").read_text("utf-8"))
VECTORES = json.loads((RAIZ / "conformance/harness/vectors.json").read_text("utf-8"))["rpcVectors"]
CODIGOS = {
    k: v
    for k, v in PROTOCOLO["errors"]["codes"].items()
    if isinstance(v, dict) and v.get("capability") == "rpc"
}
OP = "clientes.cliente.v1.calcular-descuento"
AHORA = "2026-08-20T10:41:07.318Z"


def _ejecutar(vector):
    try:
        return arnes._ejecutar({"op": vector["op"], **vector["input"]})
    except Exception as e:
        return {"ok": False, "code": getattr(e, "code", type(e).__name__)}


@pytest.mark.parametrize("vector", VECTORES, ids=[v["id"] for v in VECTORES])
def test_vector(vector):
    r = _ejecutar(vector)
    if "expect" in vector:
        assert (r["ok"], r.get("code")) == (False, vector["expect"])
        return
    assert r["ok"], r
    if "expectSubject" in vector:
        assert r["subject"] == vector["expectSubject"]
    if "expectEffectiveMs" in vector:
        assert r["effectiveMs"] == vector["expectEffectiveMs"]
    if "sha256" in vector:
        raw = base64.b64decode(r["bytes"])
        assert hashlib.sha256(raw).hexdigest() == vector["sha256"]
        assert len(raw) == vector.get("length", len(raw))


EJEMPLOS: dict[str, FluxError] = {
    "RPC_UNAVAILABLE": RpcUnavailableError(OP),
    "RPC_TIMEOUT": RpcTimeoutError(OP, 250),
    "STALE_REQUEST": StaleRequestError(AHORA, 300, AHORA),
    "RPC_INVALID_REPLY": RpcInvalidReplyError(OP, "no es un CloudEvent"),
    "RPC_MESSAGE_TOO_LARGE": RpcMessageTooLargeError(2_000_000, 1_048_576, "petición", OP),
    "INVALID_RPC_CALL": InvalidRpcCallError("mal"),
}


def test_estan_los_seis_codigos_de_rpc_y_ninguno_mas():
    assert set(EJEMPLOS) == set(CODIGOS)


@pytest.mark.parametrize("codigo", sorted(EJEMPLOS))
def test_codigo_y_clase_de_protocol_json(codigo):
    error = EJEMPLOS[codigo]
    assert error.code == codigo
    clase = RetryableError if CODIGOS[codigo]["class"] == "retryable" else PermanentError
    assert isinstance(error, clase)


def test_los_mensajes_nombran_lo_que_protocol_json_exige():
    assert OP in str(EJEMPLOS["RPC_UNAVAILABLE"])
    texto = str(EJEMPLOS["RPC_TIMEOUT"])
    assert OP in texto and "250" in texto and "PUEDE haberse ejecutado" in texto
    assert AHORA in str(EJEMPLOS["STALE_REQUEST"]) and "300" in str(EJEMPLOS["STALE_REQUEST"])
    grande = str(EJEMPLOS["RPC_MESSAGE_TOO_LARGE"])
    assert "2000000" in grande and "1048576" in grande and "claim-check" in grande


# ─── comprobar la respuesta ──────────────────────────────────────────────────


def _peticion(**otros):
    campos = dict(
        operation=OP,
        data={"clienteId": "cli-1"},
        tenantid="acme",
        id="01924f91-5d0b-7c1a-8e22-9a4b3c2d1e10",
        source="/t/a",
        time=AHORA,
        correlationid="01924f91-0000-7c1a-8e22-9a4b3c2d1e10",
        producerversion="1.0.0",
        classification="internal",
        dataschema="https://s/clientes/calcular-descuento-request/1.0.0.json",
    )
    return build_rpc_request(**{**campos, **otros})


def _referencia(p):
    return RpcRequestRef(OP, p.id, p.correlationid, p.tenantid, p.subject, p.partitionkey)


def _respuesta(p):
    return build_rpc_reply(
        request=_referencia(p),
        data={"descuentoCents": 500},
        id="01924f91-5d0f-7e03-9b6a-1c2d3e4f5a67",
        source="/t/b",
        time=AHORA,
        producerversion="2.0.0",
        classification="internal",
        dataschema="https://s/clientes/calcular-descuento-reply/1.0.0.json",
    )


def _error(p, **error):
    return build_rpc_error(
        request=_referencia(p),
        error={"class": "retryable", "code": "X_Y", "message": "m", **error},
        id="01924f91-5d11-7a62-8f0d-4e5f6a7b8c91",
        source="/t/b",
        time=AHORA,
        producerversion="2.0.0",
    )


def _cambiada(evento, **cambios):
    d = evento.to_dict()
    d.update(cambios)
    return json.dumps(d, ensure_ascii=False, separators=(",", ":")).encode()


def test_la_respuesta_y_el_error_de_esta_peticion_se_aceptan():
    p = _peticion()
    evento, es_error = check_rpc_reply(OP, p, encode_rpc_message(_respuesta(p)))
    assert not es_error and evento.data == {"descuentoCents": 500}
    evento, es_error = check_rpc_reply(OP, p, encode_rpc_message(_error(p, retryAfterMs=0)))
    assert es_error and evento.data["retryAfterMs"] == 0


@pytest.mark.parametrize(
    "cambios",
    [
        {"type": "com.flux.clientes.cliente.otra.reply.v1"},
        {"causationid": "otro"},
        {"correlationid": "otro"},
        {"tenantid": "otro"},
    ],
    ids=["type", "causationid", "correlationid", "tenantid"],
)
def test_lo_que_no_es_la_respuesta_de_esta_peticion(cambios):
    p = _peticion()
    with pytest.raises(RpcInvalidReplyError):
        check_rpc_reply(OP, p, _cambiada(_respuesta(p), **cambios))


def test_basura_y_error_mal_formado_son_respuesta_invalida():
    p = _peticion()
    with pytest.raises(RpcInvalidReplyError):
        check_rpc_reply(OP, p, b"no es json")
    with pytest.raises(RpcInvalidReplyError):
        check_rpc_reply(OP, p, _cambiada(_error(p), data={"class": "poison", "code": "A"}))


def test_el_acuse_de_un_stream_se_nombra():
    with pytest.raises(RpcInvalidReplyError) as e:
        check_rpc_reply(OP, _peticion(), b'{"stream":"TODO","seq":1}')
    assert "flux doctor" in str(e.value)


def test_el_error_de_una_peticion_ilegible_se_admite():
    p = _peticion()
    d = _cambiada(
        _error(p), tenantid="system", correlationid="01924f91-5d11-7a62-8f0d-4e5f6a7b8c91"
    )
    assert check_rpc_reply(OP, p, d)[1]


def test_un_timeout_ausente_vale_5000_y_un_none_explicito_no():
    assert resolve_rpc_timeout() == 5000
    with pytest.raises(InvalidRpcCallError):
        resolve_rpc_timeout(None)


def test_la_cache_de_operaciones_no_guarda_los_fallos():
    for _ in range(2):
        with pytest.raises(InvalidRpcCallError):
            parse_rpc_operation("Mal")
    assert parse_rpc_operation(OP) is parse_rpc_operation(OP)


@pytest.mark.parametrize(
    "instante", ["2026-02-30T10:00:00.000Z", "2026-08-20T24:00:00.000Z", "ayer"]
)
def test_un_time_con_la_forma_pero_imposible_no_pasa_por_el_atajo(instante):
    """La forma canónica se acepta sin reescribirla, pero tiene que ser un instante."""
    esperado = build_event  # la misma regla que la de los eventos
    try:
        a = esperado(
            subject="pedidos.pedido.v1.creado",
            data={},
            source="/t/a",
            id="x",
            time=instante,
            correlationid="x",
            tenantid="acme",
            producerversion="1.0.0",
            dataclassification="internal",
            dataschema="https://s/x/1.0.0.json",
        )
    except Exception:
        a = None
    if a is None:
        with pytest.raises(Exception):
            _peticion(time=instante)
    else:
        assert serialize(a)
        assert _peticion(time=instante).time == a.time
