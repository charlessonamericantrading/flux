"""Seguridad sin broker: qué se rechaza antes de abrir un socket y qué no se rechaza."""

from __future__ import annotations

import asyncio
import secrets
import socket
import ssl

import pytest

pytest.importorskip("nats", reason="necesita nats-py")
pytest.importorskip("cryptography", reason="necesita cryptography")

import nats.errors  # noqa: E402

from flux.client import connect  # noqa: E402
from flux.errors import InvalidCredentialsError, InvalidTlsOptionsError  # noqa: E402
from flux.protocol import InvalidServiceNameError  # noqa: E402
from flux.security import (  # noqa: E402
    Credentials,
    TlsOptions,
    _decode_seed,
    _encode,
    _redact,
    _rejection,
    build_auth,
    build_tls,
    encode_seed,
    public_key,
)
from secure import crear_pki, texto_creds  # noqa: E402

SEMILLA = encode_seed(bytes(range(32)))
JWT = "eyJ0eXAiOiJKV1QifQ.e30.fir-ma_"


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    return crear_pki(tmp_path_factory.mktemp("pki"))


# ── nkeys ────────────────────────────────────────────────────────────────────


def test_la_semilla_va_y_vuelve_y_la_publica_es_de_usuario():
    assert SEMILLA.startswith("SU") and len(SEMILLA) == 58
    assert _decode_seed(SEMILLA, "x") == bytes(range(32))
    assert public_key(SEMILLA).startswith("U") and len(public_key(SEMILLA)) == 56


# ── credenciales ─────────────────────────────────────────────────────────────

_ROTA = SEMILLA[:-1] + ("A" if SEMILLA[-1] != "A" else "B")
_DE_CUENTA = _encode(bytes([18 << 3, 0]) + bytes(32))
_SECRETO = "s3cr3t0-que-no-debe-salir"


@pytest.mark.parametrize(
    "credenciales",
    [
        Credentials(token=""),
        Credentials(token="   "),
        Credentials(creds=""),
        Credentials(creds_content=""),
        Credentials(nkey_seed=""),
        Credentials(user="", password=""),
        Credentials(token=42),  # type: ignore[arg-type]
        Credentials(user="ana"),
        Credentials(password=_SECRETO),
        Credentials(token=_SECRETO, nkey_seed=SEMILLA),
        Credentials(nkey_seed=SEMILLA, user="ana", password=_SECRETO),
        Credentials(nkey_seed=_SECRETO),
        Credentials(nkey_seed="SU" + _SECRETO),
        Credentials(nkey_seed=_ROTA),
        Credentials(nkey_seed=_DE_CUENTA),
        Credentials(creds="/no/existe.creds"),
        Credentials(creds="/"),
        Credentials(creds=texto_creds(JWT, SEMILLA)),
        Credentials(creds_content=_SECRETO),
        Credentials(creds_content=texto_creds(JWT, _ROTA)),
        Credentials(creds_content=texto_creds("no-es-un-jwt", SEMILLA)),
        {"token": _SECRETO},
    ],
)
def test_credenciales_mal_formadas(credenciales):
    with pytest.raises(InvalidCredentialsError) as e:
        build_auth(credenciales)
    assert e.value.code == "INVALID_CREDENTIALS"
    for valor in (_SECRETO, SEMILLA, _ROTA, _DE_CUENTA, JWT):
        assert valor not in str(e.value)
        assert e.value.__cause__ is None


def test_credenciales_bien_formadas(tmp_path):
    fichero = tmp_path / "s.creds"
    fichero.write_text(texto_creds(JWT, SEMILLA))
    for credenciales in (
        None,
        Credentials(),
        Credentials(token="t"),
        Credentials(user="ana", password="p"),
        Credentials(nkey_seed=SEMILLA),
        Credentials(creds=fichero),
        Credentials(creds=str(fichero)),
        Credentials(creds_content=texto_creds(JWT, SEMILLA)),
    ):
        build_auth(credenciales)


def test_el_creds_se_relee_y_la_firma_y_el_jwt_salen_de_la_misma_lectura(tmp_path):
    fichero = tmp_path / "s.creds"
    fichero.write_text(texto_creds(JWT, SEMILLA))
    opciones = build_auth(Credentials(creds=fichero)).options
    antes = opciones["signature_cb"]("nonce"), opciones["user_jwt_cb"]()
    otro = "eyJ9.e30.otra"
    fichero.write_text(texto_creds(otro, encode_seed(secrets.token_bytes(32))))
    despues = opciones["signature_cb"]("nonce"), opciones["user_jwt_cb"]()
    assert antes[1] == JWT.encode() and despues[1] == otro.encode() and antes[0] != despues[0]
    # A media rotación, `nats-py` solo sobrevive a sus propios errores.
    fichero.unlink()
    with pytest.raises(nats.errors.Error):
        opciones["signature_cb"]("nonce")


def test_el_repr_no_enseña_las_credenciales():
    texto = repr(Credentials(nkey_seed=SEMILLA, token=_SECRETO))
    assert SEMILLA not in texto and _SECRETO not in texto


# ── TLS ──────────────────────────────────────────────────────────────────────


def test_opciones_tls_mal_formadas(pki, tmp_path):
    basura = tmp_path / "no.pem"
    basura.write_text("esto no es PEM")
    vacio = tmp_path / "vacio.pem"
    vacio.write_text("")
    cert, key = pki.cliente
    for tls in (
        True,
        {},
        ssl.create_default_context(),
        TlsOptions(ca_file=""),
        TlsOptions(ca_file="/no/existe"),
        TlsOptions(ca_file=str(tmp_path)),
        TlsOptions(ca_file=basura),
        TlsOptions(ca_file=vacio),
        TlsOptions(ca_file=42),  # type: ignore[arg-type]
        TlsOptions(cert_file=cert),
        TlsOptions(key_file=key),
        TlsOptions(cert_file=cert, key_file=pki.cliente_ajeno[1]),
        TlsOptions(cert_file=basura, key_file=key),
    ):
        with pytest.raises(InvalidTlsOptionsError) as e:
            build_tls(tls)
        assert e.value.code == "INVALID_TLS_OPTIONS"


def test_tls_bien_formado_verifica_certificado_y_host(pki):
    assert build_tls(None) is None
    for tls in (TlsOptions(), TlsOptions(pki.ca), TlsOptions(pki.ca, *pki.cliente)):
        ctx = build_tls(tls)()
        assert ctx.verify_mode is ssl.CERT_REQUIRED and ctx.check_hostname
        assert ctx.minimum_version >= ssl.TLSVersion.TLSv1_2


# ── connect() ────────────────────────────────────────────────────────────────


def _conectar(url, service="facturacion-api", **kw):
    return connect(servers=url, service=service, environment="test", version="1.0.0", **kw)


@pytest.mark.parametrize(
    ("kwargs", "error"),
    [
        ({"credentials": Credentials(token="")}, InvalidCredentialsError),
        ({"tls": TlsOptions(ca_file="/no/existe")}, InvalidTlsOptionsError),
        ({"service": "Facturacion"}, InvalidServiceNameError),
        ({"service": "a.b"}, InvalidServiceNameError),
        ({"service": "a>"}, InvalidServiceNameError),
        ({"service": "a\n"}, InvalidServiceNameError),
        ({"service": ""}, InvalidServiceNameError),
    ],
)
def test_connect_falla_antes_de_abrir_ningun_socket(kwargs, error):
    async def caso():
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            s.listen()
            s.setblocking(False)
            with pytest.raises(error):
                await asyncio.wait_for(
                    _conectar(f"nats://127.0.0.1:{s.getsockname()[1]}", **kwargs), 3
                )
            with pytest.raises(BlockingIOError):
                s.accept()

    asyncio.run(caso())


def test_un_nombre_de_servicio_invalido_no_lleva_codigo_de_seguridad():
    assert not hasattr(InvalidServiceNameError("A"), "code")


# ── clasificación de la primera conexión ─────────────────────────────────────


@pytest.mark.parametrize(
    "error",
    [
        ConnectionRefusedError(111, "no"),
        ConnectionResetError(104, "no"),
        TimeoutError(),
        OSError("Name or service not known"),
        nats.errors.Error("nats: empty response from server when expecting INFO message"),
        nats.errors.Error("nats: 'Authentication Timeout'"),
        nats.errors.Error("nats: 'maximum connections exceeded'"),
    ],
)
def test_lo_transitorio_no_es_un_rechazo(error):
    assert _rejection(error, "x", requires_cert=False) is None


@pytest.mark.parametrize(
    ("error", "motivo"),
    [
        (nats.errors.Error("nats: 'Authorization Violation'"), "auth"),
        (nats.errors.Error("nats: 'User Authentication Expired'"), "auth"),
        (nats.errors.SecureConnWantedError(), "tls"),
        (ssl.SSLCertVerificationError(1, "no"), "tls"),
        (ssl.SSLError(1, "alerta"), "tls"),
    ],
)
def test_lo_que_no_cambia_por_esperar(error, motivo):
    rechazo = _rejection(error, "x", requires_cert=False)
    assert rechazo.code == "CONNECTION_REJECTED" and rechazo.reason == motivo


def test_el_mensaje_no_lleva_la_contraseña_de_la_url():
    assert _redact("nats://ana:secreto@h:4222") == "nats://h:4222"
    assert _redact(["tls://t0k3n@a:1", "b:2"]) == "tls://a:1, b:2"
