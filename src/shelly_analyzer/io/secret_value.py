"""Comparing secrets and keeping the app's own one."""
from __future__ import annotations

import logging
import os
import secrets
import stat
import unicodedata
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

#: Overrides the stored session secret (at least 16 characters).
SESSION_SECRET_ENV = "SEA_SESSION_SECRET"
_MIN_LEN = 16


def _bytes(value: Any) -> bytes:
    return unicodedata.normalize("NFC", str(value or "")).encode("utf-8", "surrogatepass")


def same_secret(want: Any, got: Any) -> bool:
    """Is *got* the secret *want*? Constant time, any characters.

    An empty *want* matches nothing: "no secret set" must never be opened by a
    request that sends none. Bytes are compared because ``compare_digest``
    refuses text with characters outside ASCII. A request header arrives as the
    raw bytes read as Latin-1, so that reading is tried as well."""
    w = _bytes(want)
    if not w or not got:
        return False
    ok = secrets.compare_digest(w, _bytes(got))
    try:
        ok |= secrets.compare_digest(w, _bytes(str(got).encode("latin-1").decode("utf-8")))
    except UnicodeError:
        pass
    return ok


def _read(path: Path) -> str:
    try:
        value = path.read_text(encoding="ascii").strip()
    except (OSError, UnicodeError):
        return ""
    return value if len(value) >= _MIN_LEN else ""


_warned: set[str] = set()


def owner_only(path: Path) -> None:
    """Take the access of everybody but the owner away from *path*.

    Checked on the finished file: some network shares ignore the permissions a
    file is created with and only accept them afterwards. Stricter permissions
    stay. When it cannot be done the app goes on and says so once."""
    if os.name != "posix":
        return
    try:
        mode = stat.S_IMODE(path.stat().st_mode)
        if not mode & 0o177:
            return
        os.chmod(path, (mode & 0o600) or 0o600)
        if not stat.S_IMODE(path.stat().st_mode) & 0o077:
            return
        why = "the file system ignores permissions"
    except OSError as e:
        why = str(e)
    if str(path) not in _warned:
        _warned.add(str(path))
        logger.warning("%s holds secrets and may be readable by other users of this machine (%s)", path, why)


def session_secret(path: Path) -> str:
    """The key that signs this installation's login cookies.

    Random, made once and kept in *path* (readable by the owner only), so a
    restart signs nobody out and no two installations share a key."""
    env = os.environ.get(SESSION_SECRET_ENV, "").strip()
    if len(env) >= _MIN_LEN:
        return env
    if env:
        logger.warning("%s is shorter than %d characters and is ignored", SESSION_SECRET_ENV, _MIN_LEN)
    found = _read(path)
    if found:
        owner_only(path)
        return found
    value = secrets.token_hex(32)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{secrets.token_hex(4)}")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="ascii") as fh:
            fh.write(value + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        owner_only(path)
    except OSError as e:
        logger.warning("Session secret cannot be stored (%s): logins end with the next restart", e)
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass
    return value
