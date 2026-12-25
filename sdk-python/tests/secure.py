"""
El entorno seguro: un `nats-server` real con TLS, los permisos que GENERA `scripts/gen-acl.mjs`,
una nkey por servicio y `flux provision` (la CLI de Node) con credenciales de operación.

    async with entorno() as env:                       # examples/services.json
        async with env.connect_as("pedidos-api") as bus:
            ...
        assert env.denegaciones() == []

- `manifiesto`: un dict con `services` (como examples/services.json); los esquemas, del repo.
- `variantes`: identidades estropeadas a propósito, con el nombre e inbox de su `base`:
  `{"sin-pull": Variante("facturacion-api", quitar=("$JS.API.CONSUMER.MSG.NEXT.…",))}` y luego
  `env.connect_as("sin-pull")`.
- `provisionar=False`: nada existe. `jwt=True`: modo operador, para los `.creds`.

Necesita `NATS_SERVER`, `node` y `(cd cli && npm install)`; sin ellos se salta, salvo con
`FLUX_REQUIRE_BROKER=1`. Puertos: `FLUX_TEST_PORTS`.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import datetime as dt
import ipaddress
import json
import os
import secrets
import shutil
import socket
import ssl
import subprocess
import tempfile
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncIterator, Mapping, Sequence

import nats
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from broker import binario
from flux.client import connect
from flux.security import Credentials, TlsOptions, _encode, encode_public, encode_seed

RAIZ = Path(__file__).resolve().parents[2]
_RAW = serialization.Encoding.Raw, serialization.PublicFormat.Raw


def _falta(que: str) -> None:
    if os.environ.get("FLUX_REQUIRE_BROKER") == "1":
        pytest.fail(f"FLUX_REQUIRE_BROKER=1 y {que}")
    pytest.skip(que)


def _requisitos() -> str:
    servidor = binario()
    if not shutil.which("node"):
        _falta("no hay `node`: gen-acl.mjs y `flux provision` son de Node")
    if not (RAIZ / "cli" / "node_modules" / "@nats-io").is_dir():
        _falta("faltan las dependencias de la CLI: `(cd cli && npm install)`")
    return servidor


def _puertos(n: int) -> list[int]:
    inicio, fin = (int(x) for x in os.environ.get("FLUX_TEST_PORTS", "9400-9499").split("-"))
    rango = list(range(inicio, fin + 1))
    primero = secrets.randbelow(len(rango))
    libres: list[int] = []
    for p in rango[primero:] + rango[:primero]:
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                s.bind(("127.0.0.1", p))
            except OSError:
                continue
        libres.append(p)
        if len(libres) == n:
            return libres
    raise RuntimeError("no quedan puertos libres en FLUX_TEST_PORTS")


# ─── identidades ─────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Clave:
    """Una nkey. `tipo` es el byte de prefijo: usuario, cuenta (0) u operador (14<<3)."""

    raw: bytes
    tipo: int = 20 << 3

    @classmethod
    def nueva(cls, tipo: int = 20 << 3) -> "Clave":
        return cls(secrets.token_bytes(32), tipo)

    @property
    def seed(self) -> str:
        return encode_seed(self.raw)  # solo se usa con las de usuario

    @property
    def publica(self) -> str:
        clave = Ed25519PrivateKey.from_private_bytes(self.raw).public_key()
        raw = clave.public_bytes(*_RAW)
        return encode_public(raw) if self.tipo == 20 << 3 else _encode(bytes([self.tipo]) + raw)

    def firma(self, datos: bytes) -> bytes:
        return Ed25519PrivateKey.from_private_bytes(self.raw).sign(datos)


def texto_creds(jwt: str, seed: str) -> str:
    return (
        f"-----BEGIN NATS USER JWT-----\n{jwt}\n------END NATS USER JWT------\n\n"
        f"-----BEGIN USER NKEY SEED-----\n{seed}\n------END USER NKEY SEED------\n"
    )


def _b64(datos: bytes) -> str:
    return base64.urlsafe_b64encode(datos).decode().rstrip("=")


def _jwt(
    emisor: Clave,
    sujeto: Clave,
    nombre: str,
    nats_claims: Mapping[str, Any],
    caduca_en: int | None = None,
) -> str:
    cuerpo = {
        "jti": secrets.token_hex(16),
        "iat": int(time.time()),
        "iss": emisor.publica,
        "name": nombre,
        "sub": sujeto.publica,
        "nats": {**nats_claims, "version": 2},
    }
    if caduca_en is not None:
        cuerpo["exp"] = int(time.time()) + caduca_en
    cabecera = {"typ": "JWT", "alg": "ed25519-nkey"}
    firmado = f"{_b64(json.dumps(cabecera).encode())}.{_b64(json.dumps(cuerpo).encode())}"
    return f"{firmado}.{_b64(emisor.firma(firmado.encode()))}"


# ─── PKI ─────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Pki:
    ca: str
    otra_ca: str
    servidor: tuple[str, str]
    #: Firmado por la CA, con un SAN que no es `localhost` ni `127.0.0.1`.
    otro_san: tuple[str, str]
    cliente: tuple[str, str]
    cliente_ajeno: tuple[str, str]


def crear_pki(carpeta: Path) -> Pki:
    ahora = dt.datetime.now(dt.timezone.utc)

    def emitir(cn: str, emisor: Any, extensiones: Sequence[tuple[Any, bool]]) -> Any:
        clave = ec.generate_private_key(ec.SECP256R1())
        sujeto = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])
        cert_emisor, clave_emisor = emisor or (None, clave)
        b = (
            x509.CertificateBuilder()
            .subject_name(sujeto)
            .issuer_name(cert_emisor.subject if cert_emisor else sujeto)
            .public_key(clave.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(ahora - dt.timedelta(hours=1))
            .not_valid_after(ahora + dt.timedelta(days=2))
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(clave.public_key()), False)
            .add_extension(
                x509.AuthorityKeyIdentifier.from_issuer_public_key(clave_emisor.public_key()), False
            )
        )
        for extension, critica in extensiones:
            b = b.add_extension(extension, critica)
        return b.sign(clave_emisor, hashes.SHA256()), clave

    def guardar(nombre: str, par: Any) -> tuple[str, str]:
        cert, clave = par
        c, k = carpeta / f"{nombre}.pem", carpeta / f"{nombre}.key"
        c.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
        k.write_bytes(
            clave.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
        )
        return str(c), str(k)

    def uso(**activos: bool) -> x509.KeyUsage:
        campos = (
            "digital_signature content_commitment key_encipherment data_encipherment "
            "key_agreement key_cert_sign crl_sign encipher_only decipher_only"
        ).split()
        return x509.KeyUsage(**{c: activos.get(c, False) for c in campos})

    de_ca = [
        (x509.BasicConstraints(ca=True, path_length=None), True),
        (uso(key_cert_sign=True, crl_sign=True), True),
    ]

    def hoja(proposito: Any, nombres: Sequence[Any] = ()) -> list[tuple[Any, bool]]:
        out = [(uso(digital_signature=True), True), (x509.ExtendedKeyUsage([proposito]), False)]
        if nombres:
            out.append((x509.SubjectAlternativeName(list(nombres)), False))
        return out

    ca, otra = emitir("flux-test-ca", None, de_ca), emitir("flux-otra-ca", None, de_ca)
    local = [x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
    servidor = ExtendedKeyUsageOID.SERVER_AUTH
    cliente = ExtendedKeyUsageOID.CLIENT_AUTH
    return Pki(
        ca=guardar("ca", ca)[0],
        otra_ca=guardar("otra-ca", otra)[0],
        servidor=guardar("servidor", emitir("localhost", ca, hoja(servidor, local))),
        otro_san=guardar(
            "otro-san", emitir("otro", ca, hoja(servidor, [x509.DNSName("otro.example")]))
        ),
        cliente=guardar("cliente", emitir("cliente", ca, hoja(cliente))),
        cliente_ajeno=guardar("cliente-ajeno", emitir("ajeno", otra, hoja(cliente))),
    )


# ─── permisos ────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Variante:
    """La identidad de `base` con su ACL generada, cambiada a propósito."""

    base: str
    quitar: Sequence[str] = ()
    anadir: Sequence[str] = ()
    #: Con `--dev`: `CONSUMER.CREATE` de sus durables.
    dev: bool = False
    sin_allow_responses: bool = False
    #: Reemplaza las suscripciones. Nunca vacío: `allow: []` es «sin restricción» (A-25).
    suscribe: Sequence[str] | None = None


def _node(*args: str, env: Mapping[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["node", *args],
        cwd=RAIZ,
        capture_output=True,
        text=True,
        timeout=90,
        env={**os.environ, **(env or {})},
    )


def _gen_acl(manifiesto: Path, *args: str) -> str:
    r = _node("scripts/gen-acl.mjs", str(manifiesto), *args)
    if r.returncode != 0:
        raise RuntimeError(f"gen-acl.mjs falló:\n{r.stderr}")
    return r.stdout


def _aplicar(base: Mapping[str, Any], v: Variante) -> dict[str, Any]:
    p = dict(base)
    for permiso in v.quitar:
        if permiso not in [*base["publish"], *base["subscribe"]]:
            raise ValueError(f"{v.base} no tiene el permiso {permiso!r}: no hay nada que quitar")
    p["publish"] = [x for x in base["publish"] if x not in v.quitar] + list(v.anadir)
    p["subscribe"] = [x for x in base["subscribe"] if x not in v.quitar]
    if v.suscribe is not None:
        p["subscribe"] = list(v.suscribe)
    if v.sin_allow_responses:
        p["allowResponses"] = None
    assert p["publish"] and p["subscribe"], "una lista vacía no deniega nada (A-25)"
    return p


def _usuario(publica: str, p: Mapping[str, Any]) -> str:
    texto = (
        f"      {{ nkey: {publica}\n        permissions: {{\n"
        f"          publish: {{ allow: {json.dumps(p['publish'])} }}\n"
        f"          subscribe: {{ allow: {json.dumps(p['subscribe'])} }}\n"
    )
    ar = p.get("allowResponses")
    if ar is True:
        texto += "          allow_responses: true\n"
    elif ar:
        texto += f'          allow_responses: {{ max: {ar["max"]}, expires: "{ar["expires"]}" }}\n'
    return texto + "        } },\n"


# ─── el entorno ──────────────────────────────────────────────────────────────


class Entorno:
    def __init__(
        self,
        manifiesto: Mapping[str, Any] | None = None,
        *,
        variantes: Mapping[str, Variante] | None = None,
        provisionar: bool = True,
        jwt: bool = False,
        mtls: bool = False,
        tls: bool = True,
        cert: str = "servidor",
    ) -> None:
        self._bin = _requisitos()
        self.dir = Path(tempfile.mkdtemp(prefix="flux-seguro-"))
        self.pki = crear_pki(self.dir)
        self.jwt, self.tls, self.mtls = jwt, tls, mtls
        self._cert: tuple[str, str] = getattr(self.pki, cert)
        self.manifiesto = self.dir / "services.json"
        if manifiesto is None:
            self.manifiesto.write_text((RAIZ / "examples" / "services.json").read_text())
        else:
            self.manifiesto.write_text(json.dumps(dict(manifiesto)))
        self.variantes = dict(variantes or {})
        self._provisionar = provisionar
        self.port, self.monitor = _puertos(2)
        self.url = f"{'tls' if tls else 'nats'}://127.0.0.1:{self.port}"
        self.log = self.dir / "server.log"
        self._p: subprocess.Popen[bytes] | None = None

        prod = {s["name"]: s for s in json.loads(_gen_acl(self.manifiesto, "--json"))}
        dev = prod
        if any(v.dev for v in self.variantes.values()):
            dev = {s["name"]: s for s in json.loads(_gen_acl(self.manifiesto, "--json", "--dev"))}
        #: Los permisos de cada identidad: los generados, o los de su variante.
        self.permisos: dict[str, dict[str, Any]] = dict(prod)
        self.base: dict[str, str] = {n: n for n in prod}
        for nombre, v in self.variantes.items():
            self.permisos[nombre] = _aplicar((dev if v.dev else prod)[v.base], v)
            self.base[nombre] = v.base
        self.claves: dict[str, Clave] = {n: Clave.nueva() for n in [*self.permisos, "ops"]}
        self._operador, self._cuenta = Clave.nueva(14 << 3), Clave.nueva(0)
        self.servicios = list(prod)
        self.aprovisionado = ""

    # ── configuración ────────────────────────────────────────────────────────

    def _conf_nkeys(self) -> str:
        mapa = self.dir / "nkeys.json"
        mapa.write_text(json.dumps({n: self.claves[n].publica for n in self.servicios}))
        acl = _gen_acl(self.manifiesto, "--nkeys", str(mapa))
        extra = f"      {{ nkey: {self.claves['ops'].publica} }},\n"
        extra += "".join(
            _usuario(self.claves[n].publica, self.permisos[n]) for n in self.variantes
        )
        antes, marca, despues = acl.partition("    users: [")
        assert marca, "la configuración generada no tiene `users: [`"
        (self.dir / "acl.conf").write_text(f"{antes}{marca}\n{extra}{despues}")
        return 'include "acl.conf"\n'

    def _conf_jwt(self) -> str:
        sin_limite = {
            "limits": {
                **{k: -1 for k in ("subs", "data", "payload", "conn", "leaf", "imports")},
                **{k: -1 for k in ("exports", "mem_storage", "disk_storage", "streams")},
                "consumer": -1,
                "wildcards": True,
            },
            "type": "account",
        }
        cuenta = _jwt(self._operador, self._cuenta, "PRUEBAS", sin_limite)
        operador = _jwt(self._operador, self._operador, "operador", {"type": "operator"})
        sistema = Clave.nueva(0)
        sys_jwt = _jwt(self._operador, sistema, "SYS", {"type": "account"})
        return (
            f"operator: {operador}\nsystem_account: {sistema.publica}\nresolver: MEMORY\n"
            f"resolver_preload: {{\n  {self._cuenta.publica}: {cuenta}\n"
            f"  {sistema.publica}: {sys_jwt}\n}}\n"
        )

    def jwt_de(
        self, nombre: str, clave: Clave | None = None, caduca_en: int | None = None
    ) -> str:
        """El contenido de un `.creds` con los permisos de `nombre`; `clave` para rotar."""
        clave = clave or self.claves[nombre]
        claims: dict[str, Any] = {"type": "user", "subs": -1, "data": -1, "payload": -1}
        p = self.permisos.get(nombre)
        if p is not None:
            claims["pub"] = {"allow": p["publish"]}
            claims["sub"] = {"allow": p["subscribe"]}
            if p.get("allowResponses"):
                claims["resp"] = {"max": 1, "ttl": 30_000_000_000}
        return texto_creds(_jwt(self._cuenta, clave, nombre, claims, caduca_en), clave.seed)

    def creds(self, nombre: str) -> str:
        """La ruta de un `.creds`. Sin `jwt`, el JWT es de relleno: solo sirve a la CLI."""
        ruta = self.dir / f"{nombre}.creds"
        if not ruta.exists():
            texto = (
                self.jwt_de(nombre)
                if self.jwt
                else texto_creds("eyJ0eXAiOiJKV1QifQ.e30.relleno", self.claves[nombre].seed)
            )
            ruta.write_text(texto)
            ruta.chmod(0o600)
        return str(ruta)

    # ── ciclo de vida ────────────────────────────────────────────────────────

    def start(self) -> "Entorno":
        conf = (
            f'listen: "127.0.0.1:{self.port}"\nhttp: "127.0.0.1:{self.monitor}"\n'
            f'jetstream {{ store_dir: "{self.dir / "js"}" }}\n'
        )
        if self.tls:
            conf += f'tls {{\n  cert_file: "{self._cert[0]}"\n  key_file: "{self._cert[1]}"\n'
            if self.mtls:
                conf += f'  ca_file: "{self.pki.ca}"\n  verify: true\n'
            conf += "  timeout: 2\n}\n"
        conf += self._conf_jwt() if self.jwt else self._conf_nkeys()
        (self.dir / "server.conf").write_text(conf)
        self.run()
        if self._provisionar:
            self.provision()
        return self

    def run(self) -> None:
        """Arranca (o rearranca, conservando lo almacenado) el servidor."""
        hasta = self.log.read_text().count("Server is ready") if self.log.exists() else 0
        self._p = subprocess.Popen(
            [self._bin, "-c", str(self.dir / "server.conf"), "-l", str(self.log)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        limite = time.monotonic() + 15
        while not (self.log.exists() and self.log.read_text().count("Server is ready") > hasta):
            if self._p.poll() is not None or time.monotonic() > limite:
                raise RuntimeError(f"nats-server no arrancó:\n{self.log.read_text()[-2000:]}")
            time.sleep(0.02)

    def kill(self) -> None:
        if self._p is not None:
            self._p.kill()
            self._p.wait()
            self._p = None

    def reload(self) -> None:
        assert self._p is not None
        subprocess.run([self._bin, "--signal", f"reload={self._p.pid}"], check=True, timeout=10)

    def stop(self) -> None:
        self.kill()
        shutil.rmtree(self.dir, ignore_errors=True)

    def provision(self) -> str:
        """`flux provision` con credenciales de operación. La CA, por NODE_EXTRA_CA_CERTS."""
        r = _node(
            "cli/src/index.mjs",
            "provision",
            str(self.manifiesto),
            "--server",
            self.url,
            "--creds",
            self.creds("ops"),
            env={"NO_COLOR": "1", **({"NODE_EXTRA_CA_CERTS": self.pki.ca} if self.tls else {})},
        )
        self.aprovisionado = r.stdout + r.stderr
        if r.returncode != 0:
            raise RuntimeError(f"`flux provision` falló:\n{self.aprovisionado}")
        return self.aprovisionado

    # ── uso ──────────────────────────────────────────────────────────────────

    def options(self, nombre: str) -> dict[str, Any]:
        """Los argumentos de `connect()` para conectar como `nombre`."""
        credenciales = (
            Credentials(creds=self.creds(nombre))
            if self.jwt
            else Credentials(nkey_seed=self.claves[nombre].seed)
        )
        return {
            "servers": self.url,
            "service": self.base[nombre],
            "environment": "produccion",
            "version": "1.0.0",
            "schema_base_url": "https://schemas.internal",
            "credentials": credenciales,
            "tls": TlsOptions(ca_file=self.pki.ca) if self.tls else None,
        }

    @contextlib.asynccontextmanager
    async def connect_as(self, nombre: str, **opciones: Any) -> AsyncIterator[Any]:
        bus = await asyncio.wait_for(connect(**{**self.options(nombre), **opciones}), 15)
        try:
            yield bus
        finally:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(bus.close(), 40)

    @contextlib.asynccontextmanager
    async def ops(self) -> AsyncIterator[Any]:
        """Una conexión `nats-py` de operación, para mirar streams. Sin permisos que la limiten."""
        contexto = ssl.create_default_context(cafile=self.pki.ca)
        if self.mtls:
            contexto.load_cert_chain(*self.pki.cliente)
        clave = self.claves["ops"]
        opciones: dict[str, Any] = {"tls": contexto} if self.tls else {}
        opciones["signature_cb"] = lambda n: base64.b64encode(clave.firma(n.encode()))
        nc = nats.NATS()
        if self.jwt:
            jwt = self.jwt_de("ops").splitlines()[1].encode()
            opciones["user_jwt_cb"] = lambda: jwt
        else:
            nc._public_nkey = clave.publica
        await nc.connect(self.url, inbox_prefix="_INBOX.ops", **opciones)
        try:
            yield nc
        finally:
            await nc.close()

    def connz(self) -> list[dict[str, Any]]:
        """Las conexiones que ve el broker, con sus suscripciones y su usuario autenticado."""
        url = f"http://127.0.0.1:{self.monitor}/connz?subs=1&auth=1"
        abrir = urllib.request.build_opener(urllib.request.ProxyHandler({})).open
        with abrir(url, timeout=5) as r:
            return json.load(r)["connections"]

    def denegaciones(self) -> list[str]:
        """Las violaciones de permisos anotadas por el broker."""
        anterior = -1
        for _ in range(20):  # el log llega por otro camino que la respuesta: que deje de crecer
            tam = self.log.stat().st_size
            if tam == anterior:
                break
            anterior = tam
            time.sleep(0.1)
        return [x for x in self.log.read_text().splitlines() if "Violation" in x]


@contextlib.asynccontextmanager
async def entorno(
    manifiesto: Mapping[str, Any] | None = None, **opciones: Any
) -> AsyncIterator[Entorno]:
    env = Entorno(manifiesto, **opciones)
    try:
        env.start()
        yield env
    finally:
        env.stop()
