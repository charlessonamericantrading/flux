"""
Un `nats-server` real por prueba (A-279: borrar y recrear un stream sin pausa trae los mensajes viejos).

`NATS_SERVER` apunta al binario y `FLUX_TEST_PORTS` (`9400-9499`) al rango de puertos. Sin binario las
pruebas se saltan, salvo con `FLUX_REQUIRE_BROKER=1`, que lo convierte en un fallo: un salto en CI es un verde
que no ha probado nada.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import time
from pathlib import Path

import pytest

_RANGO = os.environ.get("FLUX_TEST_PORTS", "9400-9499")


def binario() -> str:
    ruta = os.environ.get("NATS_SERVER") or shutil.which("nats-server")
    if ruta and Path(ruta).is_file():
        return ruta
    if os.environ.get("FLUX_REQUIRE_BROKER") == "1":
        pytest.fail("FLUX_REQUIRE_BROKER=1 y no hay nats-server: define NATS_SERVER")
    pytest.skip("sin nats-server: define NATS_SERVER")


def _puerto_libre() -> int:
    inicio, fin = (int(x) for x in _RANGO.split("-"))
    primero = inicio + os.getpid() % (fin - inicio + 1)
    for p in [*range(primero, fin + 1), *range(inicio, primero)]:
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                s.bind(("127.0.0.1", p))
            except OSError:
                continue
            return p
    raise RuntimeError(f"no queda ningún puerto libre en {_RANGO}")


class Broker:
    def __init__(self, max_payload: int | None = None, extra: str = "") -> None:
        self._bin = binario()
        self._dir = tempfile.mkdtemp(prefix="flux-nats-")
        self.port = _puerto_libre()
        self.url = f"nats://127.0.0.1:{self.port}"
        conf = f'listen: "127.0.0.1:{self.port}"\njetstream {{ store_dir: "{self._dir}" }}\n'
        if max_payload is not None:
            conf += f"max_payload: {max_payload}\n"
        self._conf = Path(self._dir) / "nats.conf"
        self._conf.write_text(conf + extra)
        self._p: subprocess.Popen | None = None

    def start(self) -> None:
        self._p = subprocess.Popen(
            [self._bin, "-c", str(self._conf)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        limite = time.monotonic() + 10
        while time.monotonic() < limite:
            try:
                socket.create_connection(("127.0.0.1", self.port), 0.2).close()
                return
            except OSError:
                time.sleep(0.02)
        raise RuntimeError("nats-server no arrancó")

    def stop(self) -> None:
        if self._p is not None:
            self._p.kill()
            self._p.wait()
            self._p = None

    def freeze(self) -> None:
        assert self._p is not None
        self._p.send_signal(signal.SIGSTOP)

    def thaw(self) -> None:
        assert self._p is not None
        self._p.send_signal(signal.SIGCONT)

    def remove(self) -> None:
        self.stop()
        shutil.rmtree(self._dir, ignore_errors=True)


async def until(condicion, timeout: float = 10.0, que: str = "la condición") -> None:
    limite = time.monotonic() + timeout
    while not condicion():
        if time.monotonic() > limite:
            raise AssertionError(f"no llegó a cumplirse {que} en {timeout} s")
        await asyncio.sleep(0.02)
