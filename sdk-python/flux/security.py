"""
Seguridad de la conexión: credenciales, TLS y primera conexión.
Contrato normativo: specification/06-security.md §2, 04-errors.md §5.3, 03-delivery.md §6.1

Medido con `nats-py` 2.12 y 2.17 contra nats-server 2.14.5; es la razón de `Client` y `first_connect`:

- Con `max_reconnect_attempts=-1`, `connect()` no falla nunca: ante credencial rechazada, CA ajena,
  host fuera de los SAN, TLS sin TLS en el broker o mTLS sin certificado reintenta sin fin.
  Con `allow_reconnect=False` son un error en milisegundos, y un broker caído se sigue esperando
  dentro de la librería.
- 2.12 con `tls=` contra un broker sin TLS CONECTA en texto plano (y manda ahí las credenciales).
- Sin certificado de cliente donde se exige, el corte llega como `BrokenPipeError`, `reset` o la
  alerta TLS, según la vez; el `INFO` del broker sí dice `tls_verify`.
- 2.12: cuando caduca el JWT del usuario, el broker avisa con `-ERR` y la conexión se CIERRA para
  siempre (2.17 reconecta en ese caso, pero no con los demás avisos de credencial).
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import os
import random
import ssl
from dataclasses import dataclass
from typing import Any, Callable, Final, Mapping, Sequence
from urllib.parse import urlsplit

import nats.errors
from nats.aio.client import Client as _NatsClient

from .errors import ConnectionRejectedError, InvalidCredentialsError, InvalidTlsOptionsError

__all__ = ["Credentials", "TlsOptions", "Auth", "build_auth", "build_tls", "first_connect"]


@dataclass(frozen=True)
class Credentials:
    """
    Credenciales NATS. NUNCA versionadas — 06-security.md §2. Se admite UN solo método:
    `creds` (ruta a un `.creds`, se relee en cada reconexión), `creds_content`, `nkey_seed`
    (semilla `SU…`), `token`, o `user` y `password`.
    """

    creds: str | os.PathLike[str] | None = None
    token: str | None = None
    user: str | None = None
    password: str | None = None
    creds_content: str | None = None
    nkey_seed: str | None = None

    def __repr__(self) -> str:
        # El repr por defecto acaba en logs y trazas con la semilla dentro.
        dados = ", ".join(k for k, v in vars(self).items() if v is not None)
        return f"Credentials(<{dados or 'vacías'}>)"


@dataclass(frozen=True)
class TlsOptions:
    """
    TLS con verificación del certificado y del host, sin forma de desactivarla. `TlsOptions()`
    exige TLS con las CA del sistema; `ca_file` fija una propia; `cert_file` y `key_file`, mTLS.
    Los ficheros se releen en cada (re)conexión.
    """

    ca_file: str | os.PathLike[str] | None = None
    cert_file: str | os.PathLike[str] | None = None
    key_file: str | os.PathLike[str] | None = None


# ─── nkeys ───────────────────────────────────────────────────────────────────
# Sin el paquete `nkeys`: base32 sin relleno, un prefijo de tipo y un CRC16/XMODEM al final.

_PREFIX_SEED: Final = 18 << 3
_PREFIX_USER: Final = 20 << 3


def _encode(data: bytes) -> str:
    crc = binascii.crc_hqx(data, 0).to_bytes(2, "little")
    return base64.b32encode(data + crc).decode().rstrip("=")


def encode_seed(raw: bytes) -> str:
    """La semilla de usuario (`SU…`) de 32 bytes de clave privada Ed25519."""
    return _encode(bytes([_PREFIX_SEED | (_PREFIX_USER >> 5), (_PREFIX_USER & 31) << 3]) + raw)


def encode_public(raw: bytes) -> str:
    return _encode(bytes([_PREFIX_USER]) + raw)


def _decode_seed(seed: str, campo: str) -> bytes:
    """Los 32 bytes de la semilla de USUARIO. Nunca cita el valor."""
    mal = f"{campo} no es la semilla de una nkey de usuario válida (empieza por «SU»)"
    if not seed.startswith("SU"):
        raise InvalidCredentialsError(mal)
    try:
        datos = base64.b32decode(seed + "=" * (-len(seed) % 8))
    except (binascii.Error, ValueError):
        raise InvalidCredentialsError(mal) from None
    cuerpo, crc = datos[:-2], datos[-2:]
    if len(cuerpo) != 34 or binascii.crc_hqx(cuerpo, 0).to_bytes(2, "little") != crc:
        raise InvalidCredentialsError(mal + ": la suma de control no encaja")
    return cuerpo[2:]


def _private_key(raw: bytes) -> Any:
    try:
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    except ImportError:
        raise InvalidCredentialsError(
            "las nkeys y los `.creds` necesitan `cryptography`: instala flux-sdk[signing]"
        ) from None
    return Ed25519PrivateKey.from_private_bytes(raw)


def public_key(seed: str) -> str:
    """La clave pública (`U…`) de una semilla de usuario."""
    from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

    clave = _private_key(_decode_seed(seed, "la semilla")).public_key()
    return encode_public(clave.public_bytes(Encoding.Raw, PublicFormat.Raw))


def _sign(raw: bytes, nonce: str) -> bytes:
    return base64.b64encode(_private_key(raw).sign(nonce.encode()))


def _block(lines: Sequence[str], titulo: str) -> str | None:
    for i, linea in enumerate(lines[:-1]):
        if "BEGIN" in linea and titulo in linea:
            return lines[i + 1].strip() or None
    return None


def _parse_creds(contenido: str, campo: str) -> tuple[str, bytes]:
    lineas = contenido.splitlines()
    jwt = _block(lineas, "NATS USER JWT")
    semilla = _block(lineas, "USER NKEY SEED")
    if jwt is None or semilla is None or jwt.count(".") != 2 or " " in jwt:
        raise InvalidCredentialsError(f"{campo} no trae un JWT de usuario y su semilla")
    return jwt, _decode_seed(semilla, f"la semilla de {campo}")


def _read_creds(path: str) -> tuple[str, bytes]:
    campo = f"el fichero de `credentials.creds` ({path!r})"
    try:
        with open(path, "rb") as f:
            contenido = f.read(65_536).decode()
    except OSError as e:
        raise InvalidCredentialsError(f"{campo} no se puede leer ({e.strerror})") from None
    except ValueError:
        raise InvalidCredentialsError(f"{campo} no es un `.creds` de texto") from None
    return _parse_creds(contenido, campo)


# ─── credenciales → opciones de nats-py ──────────────────────────────────────


@dataclass(frozen=True)
class Auth:
    #: Argumentos de `Client.connect`.
    options: dict[str, Any]
    #: Clave pública de una `nkey_seed`: `nats-py` no tiene opción para darla con un firmante propio.
    nkey: str | None = None


def _callbacks(load: Callable[[], tuple[str | None, bytes]]) -> dict[str, Any]:
    """
    Los firmantes. `load` se llama en cada (re)conexión; la firma y el JWT salen de la MISMA lectura.
    Solo lanzan `nats.errors.Error`: cualquier otra cosa mata la tarea de reconexión de `nats-py`.
    """
    ultimo: list[str] = [""]

    def firma(nonce: str) -> bytes:
        try:
            jwt, raw = load()
            ultimo[0] = jwt or ""
            return _sign(raw, nonce)
        except Exception as e:
            raise nats.errors.Error(f"nats: credenciales: {e}") from e

    return {"signature_cb": firma, "_jwt": lambda: ultimo[0].encode()}


def build_auth(credentials: object) -> Auth:
    """Valida `credentials` ANTES de abrir ningún socket. Los mensajes nunca citan un valor."""
    if credentials is None:
        return Auth({})
    if not isinstance(credentials, Credentials):
        raise InvalidCredentialsError(
            f"`credentials` debe ser un `Credentials`, y es {type(credentials).__name__}"
        )
    dados = {k: v for k, v in vars(credentials).items() if v is not None}
    for campo, valor in dados.items():
        if campo == "creds" and isinstance(valor, os.PathLike):
            valor = os.fspath(valor)
        if not isinstance(valor, str) or not valor.strip():
            raise InvalidCredentialsError(
                f"`credentials.{campo}` debe ser un texto no vacío (casi siempre es una variable "
                f"de entorno sin definir)"
            )
    if ("user" in dados) != ("password" in dados):
        raise InvalidCredentialsError("`user` y `password` van juntos")
    metodos = [k for k in dados if k != "password"]
    if len(metodos) > 1:
        raise InvalidCredentialsError(f"elige UN método y no {' + '.join(metodos)}")
    if not metodos:
        return Auth({})

    metodo = metodos[0]
    if metodo == "token":
        return Auth({"token": dados["token"]})
    if metodo == "user":
        return Auth({"user": dados["user"], "password": dados["password"]})
    if metodo == "nkey_seed":
        raw = _decode_seed(dados["nkey_seed"].strip(), "`credentials.nkey_seed`")
        nkey = public_key(dados["nkey_seed"].strip())
        opciones = _callbacks(lambda: (None, raw))
        del opciones["_jwt"]
        return Auth(opciones, nkey=nkey)

    if metodo == "creds":
        path = os.fspath(dados["creds"])
        if "\n" in path or "-----BEGIN" in path:
            raise InvalidCredentialsError(
                "`credentials.creds` es una RUTA y parece llevar el contenido: usa `creds_content`"
            )

        def load() -> tuple[str, bytes]:
            return _read_creds(path)

    else:
        fijo = _parse_creds(dados["creds_content"], "`credentials.creds_content`")

        def load() -> tuple[str, bytes]:
            return fijo

    _, raw = load()
    _private_key(raw)  # sin `cryptography`, que se sepa aquí y no en el handshake
    opciones = _callbacks(load)
    opciones["user_jwt_cb"] = opciones.pop("_jwt")
    return Auth(opciones)


# ─── TLS ─────────────────────────────────────────────────────────────────────


def build_tls(tls: object) -> Callable[[], ssl.SSLContext] | None:
    """Valida `tls` sin red y devuelve cómo construir el contexto, o `None` si no se pidió TLS."""
    if tls is None:
        return None
    if not isinstance(tls, TlsOptions):
        raise InvalidTlsOptionsError(
            f"`tls` debe ser un `TlsOptions` (`TlsOptions()` exige TLS con las CA del sistema), y "
            f"es {type(tls).__name__}"
        )
    rutas: dict[str, str] = {}
    for campo, valor in vars(tls).items():
        if valor is None:
            continue
        ruta = os.fspath(valor) if isinstance(valor, os.PathLike) else valor
        if not isinstance(ruta, str) or not ruta.strip():
            raise InvalidTlsOptionsError(f"`tls.{campo}` debe ser una ruta no vacía")
        try:
            with open(ruta, "rb") as f:
                f.read(1)
        except (OSError, ValueError) as e:
            motivo = getattr(e, "strerror", None) or "ruta no válida"
            raise InvalidTlsOptionsError(
                f"`tls.{campo}` apunta a {ruta!r}, que no se puede leer ({motivo})"
            ) from None
        rutas[campo] = ruta
    if ("cert_file" in rutas) != ("key_file" in rutas):
        raise InvalidTlsOptionsError("`cert_file` y `key_file` van juntos (certificado de cliente)")

    def contexto() -> ssl.SSLContext:
        try:
            ctx = ssl.create_default_context(cafile=rutas.get("ca_file"))
        except (OSError, ssl.SSLError):
            raise InvalidTlsOptionsError(
                f"`tls.ca_file` ({rutas.get('ca_file')!r}) no contiene un certificado PEM"
            ) from None
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        if "cert_file" in rutas:
            try:
                # `password`: con una clave cifrada, OpenSSL la pediría por la terminal.
                ctx.load_cert_chain(rutas["cert_file"], rutas["key_file"], password=lambda: b"")
            except (OSError, ssl.SSLError, ValueError):
                raise InvalidTlsOptionsError(
                    f"`tls.cert_file` ({rutas['cert_file']!r}) y `tls.key_file` "
                    f"({rutas['key_file']!r}) no son un par PEM utilizable (sin cifrar)"
                ) from None
        return ctx

    contexto()
    return contexto


# ─── el cliente y la primera conexión ────────────────────────────────────────

_REVOKED: Final = (
    "authorization violation",
    "user authentication expired",
    "user authentication revoked",
    "account authentication expired",
)


class Client(_NatsClient):
    """`nats-py` con los tres arreglos que necesita flux; no se expone."""

    def __init__(
        self, auth: Auth, tls: Callable[[], ssl.SSLContext] | None, require_tls: bool
    ) -> None:
        super().__init__()
        self._public_nkey = auth.nkey
        self._flux_tls = tls
        self._flux_require_tls = require_tls

    def _connect_command(self) -> bytes:
        # Aquí, y no después de conectar: el CONNECT lleva las credenciales.
        if self._flux_require_tls:
            escritor = getattr(self._transport, "_io_writer", None)
            if escritor is not None and escritor.get_extra_info("ssl_object") is None:
                raise nats.errors.SecureConnWantedError
        return super()._connect_command()

    @property
    def ssl_context(self) -> ssl.SSLContext:
        if self._flux_tls is None:
            return super().ssl_context
        try:
            return self._flux_tls()  # releído: un certificado rotado no exige reiniciar
        except InvalidTlsOptionsError as e:
            raise nats.errors.Error(f"nats: {e}") from e

    async def _process_err(self, err_msg: str) -> None:
        texto = err_msg.lower()
        if self.is_connected and self.options["allow_reconnect"]:
            if any(motivo in texto for motivo in _REVOKED):
                await self._error_cb(nats.errors.Error(f"nats: {texto.strip(chr(39))}"))
                await self._process_op_err(nats.errors.AuthorizationError())
                return
        await super()._process_err(err_msg)


def _redact(servers: str | Sequence[str]) -> str:
    """Las URLs sin `usuario:contraseña@`: el mensaje acaba en logs."""
    lista = [servers] if isinstance(servers, str) else list(servers)
    salida = []
    for url in lista:
        partes = urlsplit(url if "//" in url else f"//{url}")
        host = partes.netloc.rsplit("@", 1)[-1]
        salida.append(f"{partes.scheme}://{host}" if partes.scheme else host)
    return ", ".join(salida)


def _rejection(
    e: BaseException, servers: str, *, requires_cert: bool
) -> ConnectionRejectedError | None:
    """¿Un fallo de la primera conexión que esperar no arregla? — 03-delivery.md §6.1."""

    def rechazo(motivo: str, texto: str) -> ConnectionRejectedError:
        return ConnectionRejectedError(
            motivo,  # type: ignore[arg-type]
            f"el broker {servers!r} rechazó la conexión ({motivo}): {texto}. Reintentar no lo "
            f"arregla (06-security.md §2).",
            cause=e,
        )

    if isinstance(e, nats.errors.SecureConnWantedError):
        return rechazo(
            "tls",
            "se pidió TLS y el servidor no lo ofrece. El SDK no baja a texto plano: habilita TLS "
            "en el listener o quita `tls`",
        )
    if isinstance(e, ssl.SSLCertVerificationError):
        return rechazo(
            "tls",
            f"no se pudo verificar el certificado del servidor ({getattr(e, 'verify_message', None) or e}). Con una CA "
            f"propia, indícala en `tls.ca_file`; revisa que los SAN cubran el host",
        )
    if requires_cert:
        return rechazo(
            "tls",
            f"el broker exige certificado de cliente (mTLS) y cortó el handshake ({e!r}). Indica "
            f"`tls.cert_file` y `tls.key_file`, firmados por una CA que el broker reconozca",
        )
    if isinstance(e, ssl.SSLError):
        return rechazo(
            "tls",
            f"falló el handshake TLS ({getattr(e, 'reason', None) or e}). Si el broker exige certificado de cliente "
            f"(mTLS), indica `tls.cert_file` y `tls.key_file` firmados por una CA que reconozca",
        )
    texto = str(e).lower()
    if isinstance(e, nats.errors.Error) and any(motivo in texto for motivo in _REVOKED):
        return rechazo(
            "auth",
            f"{texto.removeprefix('nats: ')}. Revisa `credentials` y que el usuario exista en la "
            f"account del servicio",
        )
    return None


async def first_connect(
    *,
    servers: str | Sequence[str],
    auth: Auth,
    tls: Callable[[], ssl.SSLContext] | None,
    log: Callable[..., None],
    options: Mapping[str, Any],
    con_cert: bool = False,
) -> _NatsClient:
    """
    Espera al broker sin límite y falla en el acto ante lo que no cambia por esperar. Una vez
    conectado, la reconexión es la de `nats-py`, sin límite.
    """
    nombres = _redact(servers)
    kwargs: dict[str, Any] = {**options, **auth.options}
    contexto = tls() if tls is not None else None
    if contexto is not None:
        kwargs["tls"] = contexto
    urls = [servers] if isinstance(servers, str) else list(servers)
    exige_tls = tls is not None or any(u.startswith("tls://") for u in urls)
    intento = cortes = 0
    while True:
        nc = Client(auth, tls, exige_tls)
        try:
            # `allow_reconnect=False`: con un broker caído sigue esperando dentro de la librería,
            # y un rechazo sale como excepción en vez de reintentarse para siempre.
            await nc.connect(
                servers=list(servers) if not isinstance(servers, str) else servers,
                allow_reconnect=False,
                **kwargs,
            )
            if not nc.is_connected:  # cortado antes del PONG: `connect()` vuelve sin error
                raise ConnectionResetError("el broker cortó antes de contestar")
        except asyncio.CancelledError:
            _abort(nc)
            raise
        except (OSError, nats.errors.Error, asyncio.TimeoutError) as e:
            _abort(nc)
            # Con `verify` en el broker, un corte tras el handshake es su certificado; con uno
            # propio configurado, se le dan tres intentos por si fue un reinicio.
            cortes += 1
            exige_cert = (
                nc._server_info.get("tls_verify", False)
                and isinstance(e, (ssl.SSLError, ConnectionResetError, BrokenPipeError))
                and not isinstance(e, ssl.SSLCertVerificationError)
                and (cortes >= 3 or not con_cert)
            )
            rechazo = _rejection(e, nombres, requires_cert=exige_cert)
            if rechazo is not None:
                raise rechazo from e
            intento += 1
            if nc._server_info.get("tls_verify") and cortes < 3:
                continue  # otro intento inmediato suele traer la alerta que lo explica
            if intento == 1 or intento % 10 == 0:
                log("warning", "[flux] el broker %s aún no está (%r): se espera", nombres, e)
            await asyncio.sleep(min(2.0, 0.1 * 2 ** min(intento, 5)) * (0.5 + random.random()))
            continue
        nc.options["allow_reconnect"] = True
        return nc


def _abort(nc: _NatsClient) -> None:
    transporte = getattr(nc, "_transport", None)
    if transporte is not None:
        try:
            transporte.close()
        except Exception:
            pass
