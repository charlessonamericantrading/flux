#!/usr/bin/env python3
"""
El participante del SDK de PYTHON en los escenarios de petición/respuesta con SDKs reales
(`conformance/interop-rpc.mjs`, casos de `conformance/cases/interop-rpc.json`).

Un proceso que un orquestador gobierna por stdin con UNA línea JSON por orden y que contesta por
stdout con UNA línea `{"id":n,…}` por orden. Mismo protocolo que `sdk-go/cmd/rpc-participant` y
`sdk-rust/examples/rpc_participant.rs`. Habla con el broker solo por la API pública del SDK.

Entorno: FLUX_P_URL, FLUX_P_CA, FLUX_P_SERVICE, FLUX_P_SEED, FLUX_P_TENANT (`acme`), FLUX_P_LABEL
(el nombre de la instancia en las respuestas) y FLUX_P_SIGNING, JSON opcional `{ keyId, privateKey,
publicKeys, verify }`.

`watch` y `state_put` no están: son de la capacidad `state`.
"""

from __future__ import annotations

import asyncio
import errno
import json
import logging
import os
import sys
import time
from typing import Any

from flux import (
    Credentials,
    FluxError,
    PermanentError,
    RetryableError,
    SigningOptions,
    TlsOptions,
    connect,
)


def salir(objeto: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(objeto, ensure_ascii=False, separators=(",", ":")) + "\n")
    sys.stdout.flush()


class Registro(logging.Handler):
    """Lo que el SDK cuenta de sí mismo: sus avisos y errores."""

    def __init__(self) -> None:
        super().__init__(logging.WARNING)
        self.lineas: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        nivel = "ERROR" if record.levelno >= logging.ERROR else "WARN"
        self.lineas.append(f"{nivel} {record.getMessage()}")


def describir_error(e: BaseException, ms: float | None = None) -> dict[str, Any]:
    flux = isinstance(e, FluxError)
    salida: dict[str, Any] = {
        "name": type(e).__name__,
        "code": e.code if flux else None,
        "class": e.flux_class.value.lower() if flux else "desconocida",
        "message": str(e),
    }
    retry = getattr(e, "retry_after_ms", None)
    if retry:
        salida["retryAfterMs"] = retry
    if ms is not None:
        salida["ms"] = ms
    return salida


class ErrorHttp(Exception):
    """Lo que el clasificador reconoce: el status de una dependencia, con texto de por medio."""

    def __init__(self, status: int, texto: str) -> None:
        super().__init__(texto)
        self.status = status


class Participante:
    def __init__(self, bus: Any, etiqueta: str, logs: Registro) -> None:
        self.bus = bus
        self.etiqueta = etiqueta
        self.logs = logs
        self.comportamientos: dict[str, dict[str, Any]] = {}
        self.ids_vistos: dict[str, list[str]] = {}
        self.responders: dict[str, Any] = {}
        self.consumidos = 0

    def manejador(self, operacion: str) -> Any:
        async def handler(data: dict[str, Any], ctx: Any) -> Any:
            self.ids_vistos.setdefault(operacion, []).append(ctx.id)
            b = self.comportamientos.get(operacion) or {"kind": "echo"}
            if b.get("afterMs"):
                await asyncio.sleep(b["afterMs"] / 1000)
            clase = b.get("kind") or "echo"
            if clase == "echo":
                r = {
                    "instancia": self.etiqueta,
                    "tenant": ctx.tenant_id,
                    "correlationId": ctx.correlation_id,
                    "correlacionEsElId": ctx.correlation_id == ctx.id,
                    "peticionId": ctx.id,
                    "eco": data,
                }
                if ctx.aggregate_id:
                    r["aggregateId"] = ctx.aggregate_id
                return r
            if clase == "error":
                if b.get("class") == "retryable":
                    raise RetryableError(
                        b.get("message") or "el servicio de tarifas no responde",
                        code=b.get("code"),
                        retry_after_ms=b.get("retryAfterMs"),
                    )
                raise PermanentError(b.get("message") or "pedido ya cancelado", code=b.get("code"))
            if clase == "unknown":
                raise RuntimeError(b.get("text") or "SECRETO-DE-LA-EXCEPCION")
            if clase == "http":
                raise ErrorHttp(b.get("status") or 503, b.get("text") or "SECRETO-DEL-PROVEEDOR")
            if clase == "econnreset":
                raise ConnectionResetError(
                    errno.ECONNRESET, b.get("text") or "SECRETO-DEL-PROVEEDOR"
                )
            if clase == "big":
                return {"instancia": self.etiqueta, "relleno": "x" * (b.get("bytes") or 1_100_000)}
            if clase == "no-object":
                return "esto no es un objeto"
            raise RuntimeError(f"comportamiento desconocido «{clase}»")

        return handler

    async def llamar(self, operacion: str, data: Any, opciones: dict[str, Any]) -> dict[str, Any]:
        nombres = {
            "timeoutMs": "timeout_ms",
            "tenantId": "tenant_id",
            "aggregateId": "aggregate_id",
            "classification": "classification",
            "retries": "retries",
        }
        kwargs = {nombres[k]: v for k, v in opciones.items() if k in nombres}
        inicio = time.perf_counter()
        try:
            r = await self.bus.request(operacion, {} if data is None else data, **kwargs)
        except Exception as e:
            ms = (time.perf_counter() - inicio) * 1000
            error = describir_error(e, ms)
            return {"ok": False, "error": error, "ms": ms, "codigo": error["code"] or error["name"]}
        return {"ok": True, "data": r, "ms": (time.perf_counter() - inicio) * 1000, "codigo": "OK"}

    async def ejecutar(self, o: dict[str, Any]) -> dict[str, Any]:
        cmd = o.get("cmd")
        operacion = o.get("operation")
        opciones = o.get("options") or {}

        if cmd == "respond":
            self.comportamientos[operacion] = o.get("behavior") or {"kind": "echo"}
            try:
                r = await self.bus.respond(operacion, self.manejador(operacion))
            except Exception as e:
                return {"ok": False, "error": describir_error(e)}
            self.responders[operacion] = r
            return {"ok": True, "subject": r.subject}

        if cmd == "behavior":
            if o.get("behavior"):
                self.comportamientos[operacion] = o["behavior"]
            return {"ok": True}

        if cmd == "stop":
            r = self.responders.pop(operacion, None)
            if r is None:
                error = {"name": "Error", "message": f"no se atiende {operacion}"}
                return {"ok": False, "error": error}
            inicio = time.perf_counter()
            await r.stop()
            return {"ok": True, "ms": (time.perf_counter() - inicio) * 1000}

        if cmd == "call":
            r = await self.llamar(operacion, o.get("data"), opciones)
            del r["codigo"]
            return r

        if cmd == "call_repeat":
            hechas = []
            for _ in range(o.get("repeat") or 5):
                hechas.append(await self.llamar(operacion, o.get("data"), opciones))
            tiempos = sorted(r["ms"] for r in hechas)
            codigos: dict[str, int] = {}
            for r in hechas:
                codigos[r["codigo"]] = codigos.get(r["codigo"], 0) + 1
            ultima = dict(hechas[-1])
            del ultima["codigo"]
            return {
                "ok": True,
                "calls": len(hechas),
                "p50Ms": tiempos[len(tiempos) // 2],
                "maxMs": tiempos[-1],
                "minMs": tiempos[0],
                "codes": codigos,
                "last": ultima,
            }

        if cmd == "call_many":
            n = o.get("n") or 100
            turnos = iter(range(n))
            por_instancia: dict[str, int] = {}
            errores: dict[str, int] = {}

            async def obrero() -> None:
                for i in turnos:
                    r = await self.llamar(operacion, {**(o.get("data") or {}), "n": i}, opciones)
                    if r["ok"]:
                        quien = r["data"].get("instancia") or "?"
                        por_instancia[quien] = por_instancia.get(quien, 0) + 1
                    else:
                        errores[r["codigo"]] = errores.get(r["codigo"], 0) + 1

            await asyncio.gather(*(obrero() for _ in range(o.get("concurrency") or 20)))
            contestadas = sum(por_instancia.values())
            return {
                "ok": True,
                "answered": contestadas,
                "failed": n - contestadas,
                "byInstance": por_instancia,
                "minShare": min(por_instancia.values(), default=0),
                "errors": errores,
            }

        if cmd == "consume":

            async def contar(*_: Any) -> None:
                self.consumidos += 1

            try:
                s = await self.bus.subscribe(o["subject"], contar)
            except Exception as e:
                return {"ok": False, "error": describir_error(e)}
            return {"ok": True, "durable": s.durable}

        if cmd == "publish":
            n = max(o.get("n") or 1, 1)
            primero = None
            for i in range(n):
                d = dict(o.get("data") or {})
                agregado = opciones.get("aggregateId")
                if (o.get("n") or 0) > 1:
                    d["pedidoId"] = f"ped-{i}"
                    agregado = agregado or f"ped-{i}"
                try:
                    e = await self.bus.publish(o["subject"], d, aggregate_id=agregado)
                except Exception as error:
                    return {"ok": False, "error": describir_error(error)}
                primero = primero or e.id
            return {"ok": True, "eventId": primero, "published": n}

        if cmd == "stats":
            manejadas = {k: len(v) for k, v in self.ids_vistos.items()}
            unicos = {i for v in self.ids_vistos.values() for i in v}
            return {
                "ok": True,
                "handled": manejadas,
                "total": sum(manejadas.values()),
                "requestIds": self.ids_vistos,
                "uniqueRequestIds": len(unicos),
                "consumed": self.consumidos,
                "watched": 0,
                "logs": list(self.logs.lineas),
                "logCount": len(self.logs.lineas),
            }

        if cmd == "close":
            inicio = time.perf_counter()
            await self.bus.close()
            return {"ok": True, "ms": (time.perf_counter() - inicio) * 1000}

        return {"ok": False, "error": {"name": "Error", "message": f"orden desconocida «{cmd}»"}}


def _entorno(nombre: str, por_defecto: str = "") -> str:
    valor = os.environ.get(nombre) or por_defecto
    if not valor:
        sys.stderr.write(f"falta la variable de entorno {nombre}\n")
        sys.exit(2)
    return valor


async def main() -> None:
    servicio = _entorno("FLUX_P_SERVICE")
    etiqueta = _entorno("FLUX_P_LABEL", servicio)
    logs = Registro()
    logger = logging.getLogger("participante")
    logger.addHandler(logs)
    logger.propagate = False

    firma = None
    if os.environ.get("FLUX_P_SIGNING"):
        f = json.loads(os.environ["FLUX_P_SIGNING"])
        firma = SigningOptions(
            private_key_pem=f.get("privateKey"),
            key_id=f.get("keyId"),
            public_keys=f.get("publicKeys") or {},
            verify=f.get("verify") or "off",
        )
    listo = {"id": 0, "ready": True, "sdk": "python", "service": servicio, "label": etiqueta}
    try:
        bus = await connect(
            servers=_entorno("FLUX_P_URL"),
            service=servicio,
            environment="test",
            version="1.0.0",
            tenant_id=_entorno("FLUX_P_TENANT", "acme"),
            schema_base_url="https://schemas.internal",
            credentials=Credentials(nkey_seed=_entorno("FLUX_P_SEED")),
            tls=TlsOptions(ca_file=_entorno("FLUX_P_CA")),
            signing=firma,
            logger=logger,
        )
    except Exception as e:
        salir({**listo, "ok": False, "error": describir_error(e)})
        return
    salir(listo)

    p = Participante(bus, etiqueta, logs)
    pendientes: set[asyncio.Task[None]] = set()

    async def atender(o: dict[str, Any]) -> None:
        try:
            salida = await p.ejecutar(o)
        except Exception as e:
            salida = {"ok": False, "error": describir_error(e)}
        salir({**salida, "id": o.get("id")})

    loop = asyncio.get_running_loop()
    # Las órdenes van en paralelo (un `call_many` no bloquea un `stats`), salvo `close`, que espera.
    while linea := await loop.run_in_executor(None, sys.stdin.readline):
        try:
            o = json.loads(linea)
        except ValueError:
            error = {"name": "Error", "message": "línea que no es JSON: " + linea[:80]}
            salir({"id": -1, "ok": False, "error": error})
            continue
        if o.get("cmd") == "close":
            await asyncio.gather(*pendientes)
            await atender(o)
            return
        tarea = asyncio.create_task(atender(o))
        pendientes.add(tarea)
        tarea.add_done_callback(pendientes.discard)
    await asyncio.gather(*pendientes)
    await bus.close()


if __name__ == "__main__":
    asyncio.run(main())
