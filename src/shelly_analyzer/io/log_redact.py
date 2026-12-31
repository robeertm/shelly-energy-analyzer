"""No secret in the log.

Tokens and keys rarely get into a log because somebody printed them. They get
there inside something else: an HTTP client puts the whole address, key
included, into its error message, and the access log prints the request line
(``GET /?t=<token>``). So the finished text of every record, traceback
included, passes through ``redact`` once.

Two nets: the values of the running configuration (``remember``, called by
every load and save of the config file; an old value stays known until the
restart), and the places in an address or header where secrets are handed over,
for values that are not in the configuration (yet).
"""
from __future__ import annotations

import json
import logging
import re
import sys
import threading
from typing import Any, Iterator, Optional
from urllib.parse import quote, quote_plus, urlsplit

from shelly_analyzer.io.secret_mask import MASK, is_secret_key

#: Shorter values are not looked for: they would blank out ordinary text.
_MIN_LEN = 4
#: The same for the path of a secret address ("/api" is in half of all lines).
_MIN_PATH = 12

_LOCK = threading.Lock()
_known: set[str] = set()
_known_re: Optional[re.Pattern[str]] = None

_USERINFO = re.compile(r"(://)[^/\s@?#\"']+@")
_BOT_PATH = re.compile(r"(/bot)\d+(?::|%3A)[\w-]+", re.I)
_QUERY = re.compile(r"([?&]([\w.\-]+)=)([^&\s\"'<>)]+)")
_HEADER = re.compile(r"(authorization[\"']?\s*[:=]\s*[\"']?)(?:(?:bearer|basic|token)\s+)?[^\s\"',}]+", re.I)
_QUERY_SECRETS = frozenset({"t", "appid", "auth"})


def _strings(data: Any, secret: bool = False) -> Iterator[str]:
    """Every set secret in nested config data."""
    if isinstance(data, dict):
        for k, v in data.items():
            yield from _strings(v, secret or is_secret_key(k))
    elif isinstance(data, (list, tuple)):
        for v in data:
            yield from _strings(v, secret)
    elif secret and isinstance(data, str) and data.strip():
        yield data.strip()


def _spellings(value: str) -> Iterator[str]:
    """*value* and the parts of it that may turn up alone in a message."""
    yield value
    if value.startswith("{"):  # custom headers: a JSON object in a text field
        try:
            inner = json.loads(value)
        except ValueError:
            inner = None
        if isinstance(inner, dict):
            for v in inner.values():
                yield str(v)
                yield str(v).rpartition(" ")[2]  # "Bearer <token>"
    if "://" in value:  # a secret address: error messages show the path alone
        try:
            parts = urlsplit(value)
        except ValueError:
            return
        if len(parts.path) >= _MIN_PATH:
            yield parts.path


def remember(config: Any) -> None:
    """Keep the secrets of *config* (the content of ``config.json``) out of the log."""
    global _known_re
    found = set()
    for value in _strings(config):
        for s in _spellings(value):
            found.update((s, quote(s, safe=""), quote(s), quote_plus(s)))
    found = {s for s in found if len(s) >= _MIN_LEN and s != MASK}
    with _LOCK:
        if found <= _known:
            return
        _known.update(found)
        _known_re = re.compile("|".join(re.escape(s) for s in sorted(_known, key=len, reverse=True)))


def _query(m: re.Match[str]) -> str:
    name = m.group(2).lower()
    return m.group(1) + MASK if name in _QUERY_SECRETS or is_secret_key(name) else m.group(0)


def redact(text: Any) -> str:
    """*text* with every known or recognisable secret as ``***``."""
    s = str(text)
    known = _known_re
    if known is not None:
        s = known.sub(MASK, s)
    s = _USERINFO.sub(r"\1" + MASK + "@", s)
    s = _BOT_PATH.sub(r"\1" + MASK, s)
    s = _QUERY.sub(_query, s)
    return _HEADER.sub(r"\1" + MASK, s)


class RedactingFormatter(logging.Formatter):
    """Any formatter, with the secrets taken out of its result."""

    def __init__(self, inner: Optional[logging.Formatter] = None) -> None:
        super().__init__()
        self.inner = inner or logging.Formatter()

    def format(self, record: logging.LogRecord) -> str:
        return redact(self.inner.format(record))


def install() -> None:
    """Put the redaction in front of every handler of the root logger, and send
    uncaught exceptions through the log instead of straight to stderr."""
    for h in logging.getLogger().handlers:
        if not isinstance(h.formatter, RedactingFormatter):
            h.setFormatter(RedactingFormatter(h.formatter))

    log = logging.getLogger("unhandled")

    def _main(exc_type, exc, tb) -> None:
        if issubclass(exc_type, KeyboardInterrupt):
            sys.__excepthook__(exc_type, exc, tb)
        else:
            log.critical("Unhandled exception", exc_info=(exc_type, exc, tb))

    def _thread(args) -> None:
        if args.exc_type is not SystemExit:
            log.error("Unhandled exception in thread %s", getattr(args.thread, "name", "?"),
                      exc_info=(args.exc_type, args.exc_value, args.exc_traceback))

    sys.excepthook = _main
    threading.excepthook = _thread
