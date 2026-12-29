"""
La capacidad `security` contra un broker con TLS y los permisos generados (ver secure.py). Cada código,
en los dos sentidos: sale en su situación y la conexión sana no lo ve.
"""

from __future__ import annotations

import asyncio
import contextlib
import time

import pytest

pytest.importorskip("nats", reason="necesita nats-py")
pytest.importorskip("cryptography", reason="necesita cryptography")

from broker import until  # noqa: E402
from flux.client import connect  # noqa: E402
from flux.errors import (  # noqa: E402
    ConnectionRejectedError,
    InvalidCredentialsError,
    NotProvisionedError,
    PermanentError,
    PermissionDeniedError,
)
from flux.security import Credentials, TlsOptions  # noqa: E402
from helpers import Registro, mensajes  # noqa: E402
from secure import Clave, Variante, entorno  # noqa: E402

CREADO = "pedidos.pedido.v1.creado"
CANCELADO = "pedidos.pedido.v1.cancelado"
STOCK = "inventario.stock.v1.ajustado"
FACT = "facturacion-api"
DURABLE = f"{FACT}__pedidos_pedido_v1_creado"
EVT = "EVT_PEDIDOS"
NEXT = f"$JS.API.CONSUMER.MSG.NEXT.{EVT}.{DURABLE}"
ACK = f"$JS.ACK.{EVT}.{DURABLE}.>"
INFO = f"$JS.API.CONSUMER.INFO.{EVT}.{DURABLE}"


def corre(caso) -> None:
    asyncio.run(asyncio.wait_for(caso(), 90))


async def _nada(event, ctx):
    pass


# ── el ciclo completo, sin una sola denegación ───────────────────────────────


@pytest.mark.parametrize("jwt", [False, True], ids=["nkey", "creds"])
def test_publicar_consumir_y_dlq_con_los_permisos_exactos(jwt):
    async def caso():
        registro = Registro()
        async with entorno(jwt=jwt) as env:
            vistos: list = []

            async def handler(event, ctx):
                if event.data["pedidoId"] == "malo":
                    raise PermanentError("no", code="NO")
                vistos.append(event)

            async with (
                env.connect_as(FACT, logger=registro.logger) as fact,
                env.connect_as("pedidos-api", logger=registro.logger) as pedidos,
            ):
                await fact.subscribe(CREADO, handler)
                await fact.subscribe(CANCELADO, _nada)
                await pedidos.publish(CREADO, {"pedidoId": "bueno"})
                await pedidos.publish(CREADO, {"pedidoId": "malo"}, classification="confidential")
                async with env.ops() as ops:
                    js = ops.jetstream()
                    limite = time.monotonic() + 15
                    while (
                        not vistos or (await js.stream_info("DLQ_PEDIDOS")).state.messages < 1
                    ):
                        assert time.monotonic() < limite, registro.lineas
                        await asyncio.sleep(0.05)
                    assert len(await mensajes(ops, "DLQ_PEDIDOS")) == 1
                    info = await js.consumer_info(EVT, DURABLE)
                    assert info.name == DURABLE
                    # Las respuestas viajan por el inbox de cada servicio, y por ningún otro.
                    for c in env.connz():
                        nombre = c.get("name", "").split("@")[0]
                        if nombre in (FACT, "pedidos-api"):
                            subs = c["subscriptions_list"]
                            assert subs and all(s.startswith(f"_INBOX.{nombre}.") for s in subs)
            assert env.denegaciones() == []
            assert not registro.dice("denegó")

    corre(caso)


# ── CONNECTION_REJECTED ──────────────────────────────────────────────────────


async def _rechazo(env, motivo: str, **opciones):
    inicio = time.monotonic()
    with pytest.raises(ConnectionRejectedError) as e:
        await asyncio.wait_for(connect(**{**env.options(FACT), **opciones}), 8)
    assert (e.value.code, e.value.reason) == ("CONNECTION_REJECTED", motivo), e.value
    assert time.monotonic() - inicio < 3
    credenciales = env.options(FACT)["credentials"]
    assert credenciales.nkey_seed is None or credenciales.nkey_seed not in str(e.value)
    return str(e.value)


async def _conecta(env, **opciones):
    async with env.connect_as(FACT, **opciones) as bus:
        assert bus.connected


def test_credenciales_rechazadas_son_auth():
    async def caso():
        async with entorno(provisionar=False) as env:
            await _rechazo(env, "auth", credentials=Credentials(nkey_seed=Clave.nueva().seed))
            await _rechazo(env, "auth", credentials=None)
            await _rechazo(env, "auth", credentials=Credentials(token="no"))
            await _conecta(env)

    corre(caso)


def test_un_creds_bien_formado_que_el_broker_no_reconoce_es_auth(tmp_path):
    async def caso():
        async with entorno(provisionar=False, jwt=True) as env, entorno(
            provisionar=False, jwt=True
        ) as otro:
            ajeno = Credentials(creds_content=otro.jwt_de(FACT))  # firmado por otro operador
            await _rechazo(env, "auth", credentials=ajeno)
            await _conecta(env, credentials=Credentials(creds_content=env.jwt_de(FACT)))
            ilegible = tmp_path / "no.creds"
            with pytest.raises(InvalidCredentialsError):
                await connect(**{**env.options(FACT), "credentials": Credentials(creds=ilegible)})

    corre(caso)


def test_tls_que_no_encaja_es_tls():
    async def caso():
        async with entorno(provisionar=False) as env:
            otra = TlsOptions(ca_file=env.pki.otra_ca)
            assert "CA propia" in await _rechazo(env, "tls", tls=otra)
            await _rechazo(env, "tls", tls=TlsOptions())  # las CA del sistema no la firmaron
            await _rechazo(env, "tls", tls=None, servers=f"nats://127.0.0.1:{env.port}")
            await _conecta(env)
        async with entorno(provisionar=False, cert="otro_san") as env:
            assert "127.0.0.1" in await _rechazo(env, "tls")

    corre(caso)


def test_un_broker_sin_tls_no_se_usa_en_claro():
    async def caso():
        async with entorno(provisionar=False, tls=False) as env:
            con_ca = TlsOptions(ca_file=env.pki.ca)
            await _rechazo(env, "tls", tls=con_ca)
            await _rechazo(env, "tls", tls=con_ca, servers=f"tls://127.0.0.1:{env.port}")
            await _rechazo(env, "tls", tls=None, servers=f"tls://127.0.0.1:{env.port}")
            await _conecta(env)
            # Y no llegó al broker ni un CONNECT con la clave por un canal en claro.
            assert "Authorization" not in env.log.read_text()

    corre(caso)


def test_mtls():
    async def caso():
        async with entorno(provisionar=False, mtls=True) as env:
            for _ in range(5):  # el corte llega de tres formas distintas
                assert "mTLS" in await _rechazo(env, "tls")
            ajeno = TlsOptions(env.pki.ca, *env.pki.cliente_ajeno)
            await _rechazo(env, "tls", tls=ajeno)
            await _conecta(env, tls=TlsOptions(env.pki.ca, *env.pki.cliente))

    corre(caso)


def test_un_broker_que_aun_no_esta_se_espera():
    async def caso():
        registro = Registro()
        async with entorno(provisionar=False) as env:
            env.kill()
            tarea = asyncio.create_task(connect(**env.options(FACT), logger=registro.logger))
            await asyncio.sleep(2.5)
            assert not tarea.done()
            env.run()
            bus = await asyncio.wait_for(tarea, 15)
            assert bus.connected
            await bus.close()
            assert len(registro.lineas) < 10  # ni un aviso por intento

    corre(caso)


# ── NOT_PROVISIONED ──────────────────────────────────────────────────────────


def test_sin_aprovisionar_publicar_y_suscribirse_son_not_provisioned():
    async def caso():
        async with entorno(provisionar=False) as env:
            async with env.connect_as("pedidos-api") as pedidos, env.connect_as(FACT) as fact:
                inicio = time.monotonic()
                with pytest.raises(NotProvisionedError) as e:
                    await pedidos.publish(CREADO, {"pedidoId": "1"})
                texto = str(e.value)
                assert e.value.code == "NOT_PROVISIONED"
                assert f'"{EVT}"' in texto and f"$JS.API.STREAM.CREATE.{EVT}" in texto
                assert "flux provision" in texto
                with pytest.raises(NotProvisionedError):
                    await fact.subscribe(CREADO, _nada)
                assert time.monotonic() - inicio < 3

    corre(caso)


def test_un_durable_que_falta_se_nombra_y_con_dev_se_crea():
    async def caso():
        variantes = {"desarrollo": Variante(FACT, dev=True)}
        async with entorno(variantes=variantes) as env:
            async with env.ops() as ops:
                await ops.jetstream().delete_consumer(EVT, DURABLE)
            async with env.connect_as(FACT) as fact:
                with pytest.raises(NotProvisionedError) as e:
                    await fact.subscribe(CREADO, _nada)
                texto = str(e.value)
                assert DURABLE in texto and EVT in texto
                assert f"$JS.API.CONSUMER.CREATE.{EVT}.{DURABLE}.{CREADO}" in texto
            antes = len(env.denegaciones())
            async with env.connect_as("desarrollo") as fact:
                await fact.subscribe(CREADO, _nada)
            assert len(env.denegaciones()) == antes

    corre(caso)


def test_el_durable_de_un_tenant_sin_declarar_lo_dice():
    async def caso():
        async with entorno() as env:
            async with env.connect_as(FACT) as fact:
                with pytest.raises((NotProvisionedError, PermissionDeniedError)) as e:
                    await fact.subscribe(CREADO, _nada, tenant_id="acme")
                assert "consumes[].tenants" in str(e.value) and "acme" in str(e.value)

    corre(caso)


# ── PERMISSION_DENIED ────────────────────────────────────────────────────────


async def _denegado(operacion, subject: str) -> PermissionDeniedError:
    inicio = time.monotonic()
    with pytest.raises(PermissionDeniedError) as e:
        await operacion
    assert e.value.code == "PERMISSION_DENIED" and e.value.subject == subject, e.value
    assert subject in str(e.value)
    assert time.monotonic() - inicio < 2, "se esperó al plazo en vez de a la denegación"
    return e.value


def test_publicar_fuera_de_su_dominio():
    async def caso():
        async with entorno() as env:
            async with env.connect_as(FACT) as fact:
                # No consume de logística: ni siquiera puede abrir el stream.
                await _denegado(
                    fact.publish("logistica.envio.v1.creado", {}),
                    "$JS.API.STREAM.INFO.EVT_LOGISTICA",
                )
                # De pedidos sí puede abrirlo, porque consume: se le deniega publicar.
                await _denegado(fact.publish(CREADO, {"pedidoId": "1"}), CREADO)

    corre(caso)


def test_sin_poder_consultar_no_se_sabe_si_falta():
    async def caso():
        quita = (f"$JS.API.STREAM.INFO.{EVT}",)
        variantes = {
            "sin-stream": Variante(FACT, quitar=quita),
            "sin-consumer": Variante(FACT, quitar=(INFO,)),
        }
        async with entorno(provisionar=False, variantes=variantes) as env:
            async with env.connect_as("sin-stream") as bus:
                await _denegado(bus.subscribe(CREADO, _nada), quita[0])
        async with entorno(variantes=variantes) as env:
            async with env.connect_as("sin-consumer") as bus:
                await _denegado(bus.subscribe(CREADO, _nada), INFO)

    corre(caso)


def test_un_pull_denegado_hace_fallar_subscribe_siempre():
    async def caso():
        registro = Registro()
        async with entorno(variantes={"sin-pull": Variante(FACT, quitar=(NEXT,))}) as env:
            async with env.connect_as("sin-pull", logger=registro.logger) as bus:
                for _ in range(30):  # sin temporizador: ni una vez puede volver sin fallar
                    await _denegado(bus.subscribe(CREADO, _nada), NEXT)
                assert not bus._loops
                assert registro.dice("el broker denegó publicar en")

    corre(caso)


def test_un_ack_denegado_se_ve_en_el_log_una_vez():
    async def caso():
        registro = Registro()
        async with entorno(variantes={"sin-ack": Variante(FACT, quitar=(ACK,))}) as env:
            vistos: list = []
            async with env.connect_as("sin-ack", logger=registro.logger) as bus:
                await bus.subscribe(CREADO, lambda e, c: vistos.append(e))
                async with env.connect_as("pedidos-api") as pedidos:
                    await pedidos.publish(CREADO, {"pedidoId": "1"})
                    await pedidos.publish(CREADO, {"pedidoId": "2"})
                await until(lambda: len(vistos) >= 2, 10, "los dos eventos")
                await until(lambda: registro.dice("REENTREGA"), 5, "el aviso")
                avisos = [x for x in registro.lineas if "REENTREGA" in x]
                assert len(avisos) == 1 and f"$js.ack.{EVT.lower()}" in avisos[0]

    corre(caso)


def test_sin_permiso_sobre_su_dlq_el_evento_no_se_termina():
    async def caso():
        registro = Registro()
        quitar = (f"dlq.{CREADO}",)
        async with entorno(variantes={"sin-dlq": Variante(FACT, quitar=quitar)}) as env:

            async def falla(event, ctx):
                raise PermanentError("no", code="NO")

            async with env.connect_as("sin-dlq", logger=registro.logger) as bus:
                await bus.subscribe(CREADO, falla)
                async with env.connect_as("pedidos-api") as pedidos:
                    await pedidos.publish(CREADO, {"pedidoId": "1"})
                await until(
                    lambda: registro.dice("no se pudo publicar en la DLQ"), 3, "el fallo de DLQ"
                )
                assert registro.dice(f'"dlq.{CREADO}"')
                async with env.ops() as ops:
                    info = await ops.jetstream().consumer_info(EVT, DURABLE)
                    assert info.num_ack_pending == 1

    corre(caso)


# ── el inbox es privado ──────────────────────────────────────────────────────


async def _escucha(bus, subject: str, recibido: list) -> None:
    async def cb(m):
        recibido.append(m.subject)

    with contextlib.suppress(Exception):
        await bus._nc.subscribe(subject, cb=cb)
        await bus._nc.flush()


def test_un_tercero_no_lee_el_inbox_de_otro():
    async def caso():
        async with entorno() as env:
            robado: list = []
            vistos: list = []
            async with env.connect_as("logistica-api") as tercero:
                await _escucha(tercero, f"_INBOX.{FACT}.>", robado)
                await _escucha(tercero, "_INBOX.>", robado)
                async with env.connect_as(FACT) as fact, env.connect_as("pedidos-api") as ped:
                    await fact.subscribe(CREADO, lambda e, c: vistos.append(e))
                    await ped.publish(CREADO, {"pedidoId": "1"})
                    await until(lambda: vistos, 10, "la entrega")
                await tercero._nc.flush()
            assert robado == []
            denegadas = [x for x in env.denegaciones() if "Subscription" in x]
            assert len(denegadas) == 2

    corre(caso)


def test_dos_servicios_con_prefijo_comun_en_el_nombre():
    manifiesto = {
        "environment": "produccion",
        "services": [
            {"name": "pedidos", "owns": ["inventario"]},
            {"name": "pedidos-api", "owns": ["pedidos"]},
        ],
    }

    async def caso():
        async with entorno(manifiesto) as env:
            propio: list = []
            ajeno: list = []
            async with env.connect_as("pedidos") as corto:
                await _escucha(corto, "_INBOX.pedidos.>", propio)
                await _escucha(corto, "_INBOX.pedidos-api.>", ajeno)
                async with env.connect_as("pedidos-api") as largo:
                    await largo.publish(CREADO, {"pedidoId": "1"})
                await corto._nc.flush()
            assert propio == [] and ajeno == []
            assert [x for x in env.denegaciones() if "_INBOX.pedidos-api.>" in x]

    corre(caso)


# ── rotación y reconexión ────────────────────────────────────────────────────


def _usuario_de(env, servicio: str) -> str | None:
    for c in env.connz():
        if c.get("name", "").startswith(f"{servicio}@"):
            return c.get("authorized_user")
    return None


def test_el_creds_rotado_se_usa_al_reconectar():
    async def caso():
        registro = Registro()
        async with entorno(jwt=True) as env:
            vistos: list = []
            nueva = Clave.nueva()
            async with env.connect_as(FACT, logger=registro.logger) as fact:
                await fact.subscribe(CREADO, lambda e, c: vistos.append(e))
                assert _usuario_de(env, FACT) == env.claves[FACT].publica
                ruta = env.options(FACT)["credentials"].creds
                # A media rotación el fichero no está: la reconexión insiste y no muere.
                open(ruta, "w").close()
                env.kill()
                env.run()
                await until(lambda: registro.dice("credenciales"), 15, "el aviso")
                assert not fact.connected and not fact._nc.is_closed
                with open(ruta, "w") as f:
                    f.write(env.jwt_de(FACT, nueva))
                await until(lambda: fact.connected, 20, "la reconexión")
                assert _usuario_de(env, FACT) == nueva.publica
                async with env.connect_as("pedidos-api") as pedidos:
                    await pedidos.publish(CREADO, {"pedidoId": "1"})
                await until(lambda: vistos, 20, "la entrega tras rotar")
            assert env.denegaciones() == []

    corre(caso)


def test_una_credencial_que_caduca_se_releva_sin_reiniciar():
    """Con `nats-py` 2.12 a secas, la caducidad CIERRA la conexión para siempre."""

    async def caso():
        async with entorno(jwt=True) as env:
            ruta = env.dir / "corta.creds"
            ruta.write_text(env.jwt_de(FACT, caduca_en=3))
            nueva = Clave.nueva()
            async with env.connect_as(FACT, credentials=Credentials(creds=ruta)) as fact:
                ruta.write_text(env.jwt_de(FACT, nueva))
                await until(lambda: _usuario_de(env, FACT) == nueva.publica, 20, "el relevo")
                await until(lambda: fact.connected, 5, "la reconexión")

    corre(caso)


def test_retirar_una_clave_en_caliente_no_cierra_la_conexion():
    async def caso():
        async with entorno() as env:
            acl = env.dir / "acl.conf"
            buena = acl.read_text()
            async with env.connect_as(FACT) as fact:
                acl.write_text(buena.replace(env.claves[FACT].publica, Clave.nueva().publica))
                env.reload()
                await until(lambda: not fact.connected, 10, "la expulsión")
                await asyncio.sleep(1.5)
                assert not fact._nc.is_closed
                acl.write_text(buena)
                env.reload()
                await until(lambda: fact.connected, 20, "la vuelta")

    corre(caso)
