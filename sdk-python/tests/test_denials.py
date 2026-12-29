"""Las denegaciones del broker llegan a la operación que las provocó — 06-security.md §3.7."""

from __future__ import annotations

import asyncio
import time

import pytest

pytest.importorskip("nats")

import nats  # noqa: E402

from broker import Broker  # noqa: E402

from flux.denials import Denial, DenialHub  # noqa: E402
from flux.errors import PermissionDeniedError  # noqa: E402

ACL = """
authorization { users: [ { user: "a", password: "a", permissions: {
  publish: ["permitido", "PING.>"], subscribe: ["_INBOX.>", "permitido"] } } ] }
"""


def test_se_interpreta_el_texto_del_broker_y_nada_mas():
    d = Denial.parse('nats: permissions violation for subscription to "a.b" using queue "q"')
    assert (d.operation, d.subject, d.queue) == ("subscribe", "a.b", "q")
    d = Denial.parse("nats: 'Permissions Violation for Publish to \"$JS.API.INFO\"'")
    assert (d.operation, d.subject, d.queue) == ("publish", "$js.api.info", None)
    assert Denial.parse("nats: maximum payload violation") is None


def test_un_ack_denegado_se_avisa_una_vez_por_consumidor():
    lineas = []
    hub = DenialHub("pedidos-api", lambda nivel, texto, *a: lineas.append((nivel, texto % a)))
    for i in range(3):
        assert hub.handle(f'permissions violation for publish to "$js.ack.pedidos.d1.1.{i}.{i}.9.0"')
    assert len(lineas) == 1
    assert lineas[0][0] == "error" and "$js.ack.pedidos.d1.>" in lineas[0][1]
    assert hub.handle("otra cosa") is False


def test_una_denegacion_vieja_no_acusa_a_una_operacion_nueva():
    hub = DenialHub("s", lambda *_: None)
    hub.handle('permissions violation for publish to "a.b"')
    hub.check("publish", "A.B", time.monotonic())  # posterior al aviso: no lanza
    with pytest.raises(PermissionDeniedError) as e:
        hub.check("publish", "A.B", 0)
    assert (e.value.code, e.value.subject) == ("PERMISSION_DENIED", "A.B")


def test_contra_un_broker_real():
    async def caso():
        b = Broker(extra=ACL)
        b.start()
        hub = DenialHub("svc", lambda *_: None)

        async def error_cb(e):
            hub.handle(e)

        nc = await nats.connect(b.url, user="a", password="a", error_cb=error_cb)
        try:
            # Una petición denegada falla en cuanto llega el aviso, no al agotar su plazo.
            t = time.monotonic()
            with pytest.raises(PermissionDeniedError) as e:
                await hub.guard_publish(nc.request("PROHIBIDO.X", b"", timeout=5), "PROHIBIDO.X")
            assert time.monotonic() - t < 1
            assert e.value.subject == "PROHIBIDO.X" and e.value.operation == "publish"

            # Una suscripción denegada no da error: se sabe tras el PING/PONG. Y en ninguna otra.
            for subject, permitida in (("permitido", True), ("PROHIBIDO.Y", False)):
                antes = time.monotonic()
                await nc.subscribe(subject)
                await nc.flush()  # saca el SUB: el PING de este puede ir por delante
                await nc.flush()  # la barrera
                if permitida:
                    hub.check("subscribe", subject, antes)
                else:
                    with pytest.raises(PermissionDeniedError):
                        hub.check("subscribe", subject, antes)

            # Lo que falla por otra cosa conserva su error, y el resultado bueno llega.
            with pytest.raises(nats.errors.NoRespondersError):
                await hub.guard_publish(nc.request("PING.X", b"", timeout=5), "PING.X")
            assert await hub.guard_publish(asyncio.sleep(0, "hecho"), "PING.X") == "hecho"

            # Cancelar a quien espera cancela la operación.
            dentro = asyncio.Event()

            async def larga():
                try:
                    await asyncio.sleep(60)
                except asyncio.CancelledError:
                    dentro.set()
                    raise

            tarea = asyncio.create_task(hub.guard_publish(larga(), "PING.X"))
            await asyncio.sleep(0.01)
            tarea.cancel()
            with pytest.raises(asyncio.CancelledError):
                await tarea
            assert dentro.is_set()
        finally:
            await nc.close()
            b.remove()

    asyncio.run(caso())
