"""Decorator for request handlers that change the configuration."""
from __future__ import annotations

from functools import wraps
from typing import Any, Callable

from shelly_analyzer.io.config import CONFIG_LOCK


def config_write(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Run *fn* under the config lock, from reading ``state.cfg`` to saving it.

    The server answers requests in parallel. Without the lock two saves both
    start from the same config and the second one drops what the first changed.
    A handler that waits for the network first takes ``CONFIG_LOCK`` itself,
    after the wait."""
    @wraps(fn)
    def locked(*args: Any, **kwargs: Any) -> Any:
        with CONFIG_LOCK:
            return fn(*args, **kwargs)
    return locked
