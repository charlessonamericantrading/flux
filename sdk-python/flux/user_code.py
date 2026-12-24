"""
El código del usuario que el SDK llama mientras resuelve un evento —métricas, avisos y reglas del
clasificador— no decide qué pasa con ese evento: si lanza, se dice en el log y se sigue
(04-errors.md §3.2). Este es el único sitio donde se aísla; se aplica al conectar.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from dataclasses import replace
from typing import Any, Callable, Final, TypeVar

from .classify import ClassifierOptions

#: Una métrica rota lanza en cada evento: basta el primer aviso, y uno de cada mil recuerda que sigue.
_EVERY: Final = 1000

_O = TypeVar("_O")


class _Isolated:
    def __init__(self, name: str, f: Callable[..., Any], logger: logging.Logger | None) -> None:
        self._name = name
        self._f = f
        self._logger = logger or logging.getLogger("flux")
        self._failures = 0
        #: Los avisos `async` en marcha: sin una referencia, asyncio puede perder la tarea.
        self._running: set[asyncio.Future[Any]] = set()

    def _failed(self, e: BaseException) -> None:
        if self._failures % _EVERY == 0:
            try:
                self._logger.error(
                    "[flux] %s lanzó y se ignora (el evento sigue su curso): %s", self._name, e
                )
            except Exception:
                pass  # tampoco un logger roto decide nada
        self._failures += 1

    def _done(self, task: asyncio.Future[Any]) -> None:
        self._running.discard(task)
        if not task.cancelled() and task.exception() is not None:
            self._failed(task.exception())

    def __call__(self, *args: Any) -> Any:
        try:
            result = self._f(*args)
            # Un aviso o una métrica `async` se ejecutan; su resultado no se espera.
            if inspect.isawaitable(result):
                task = asyncio.ensure_future(result)
                self._running.add(task)
                task.add_done_callback(self._done)
                return None
            return result
        except Exception as e:
            self._failed(e)
            return None  # para una regla del clasificador, esto es ceder


class _IsolatedSink:
    def __init__(self, sink: Any, logger: logging.Logger | None) -> None:
        self._sink = sink
        self._logger = logger
        self._wrapped: dict[str, _Isolated] = {}

    def __getattr__(self, name: str) -> _Isolated:
        if name not in self._wrapped:
            self._wrapped[name] = _Isolated(
                f"metrics.{name}",
                lambda *args: getattr(self._sink, name)(*args),
                self._logger,
            )
        return self._wrapped[name]


def unwrapped_sink(sink: Any) -> Any:
    """El sumidero que dio el usuario."""
    return sink._sink if isinstance(sink, _IsolatedSink) else sink


def isolate(options: _O) -> _O:
    """Las mismas opciones con todo ese código aislado. Aplicarlo dos veces no envuelve dos veces."""
    logger = options.logger  # type: ignore[attr-defined]

    def one(name: str, f: Any) -> Any:
        return f if f is None or isinstance(f, _Isolated) else _Isolated(name, f, logger)

    classifier: ClassifierOptions | None = options.classifier  # type: ignore[attr-defined]
    if classifier is not None and classifier.rules:
        for i, rule in enumerate(classifier.rules):
            # Una regla decide en el acto: una corrutina no puede, y nadie la esperaría.
            if inspect.iscoroutinefunction(rule):
                raise TypeError(f"la regla {i} del clasificador es `async`: debe ser síncrona")
        classifier = replace(
            classifier,
            rules=tuple(one(f"la regla {i} del clasificador", r) for i, r in enumerate(classifier.rules)),
        )
    sink = options.metrics  # type: ignore[attr-defined]
    return replace(
        options,  # type: ignore[type-var]
        on_poison=one("on_poison", options.on_poison),  # type: ignore[attr-defined]
        on_dlq=one("on_dlq", options.on_dlq),  # type: ignore[attr-defined]
        classifier=classifier,
        metrics=sink if isinstance(sink, _IsolatedSink) else _IsolatedSink(sink, logger),
    )
