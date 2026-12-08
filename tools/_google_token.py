"""Shared, cross-process-safe Google OAuth token handling."""
import os
import tempfile
import threading

from filelock import FileLock
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials

import config


_TOKEN_LOCKS = {}
_TOKEN_LOCKS_GUARD = threading.Lock()


def _canonical_token_path(token_path):
    return os.path.normcase(
        os.path.realpath(
            os.path.abspath(token_path)
        )
    )


def _lock_path(token_path):
    return _canonical_token_path(token_path) + ".lock"


def _token_lock(token_path):
    canonical = _canonical_token_path(token_path)
    with _TOKEN_LOCKS_GUARD:
        return _TOKEN_LOCKS.setdefault(canonical, threading.Lock())


def _atomic_write_token(token_path, content):
    """Replace a token only after a complete write in the same directory."""
    folder = os.path.dirname(token_path) or "."
    fd, temp_path = tempfile.mkstemp(
        prefix=f".{os.path.basename(token_path)}.",
        suffix=".tmp",
        dir=folder,
        text=True,
    )
    try:
        with os.fdopen(fd, "w") as token_file:
            token_file.write(content)
            token_file.flush()
            os.fsync(token_file.fileno())
        os.replace(temp_path, token_path)
    except Exception:
        try:
            os.unlink(temp_path)
        except FileNotFoundError:
            pass
        raise


def load_google_credentials(token_path, scopes):
    """Read, optionally refresh, and atomically persist Google credentials."""
    canonical = _canonical_token_path(token_path)
    cross_process_lock = FileLock(
        canonical + ".lock",
        timeout=config.GOOGLE_TOKEN_LOCK_TIMEOUT_SECONDS,
        preserve_lock_file=True,
        fallback_to_soft=False,
    )
    with cross_process_lock:
        with _token_lock(canonical):
            credentials = Credentials.from_authorized_user_file(
                canonical, scopes)
            if (not credentials.valid and credentials.expired
                    and credentials.refresh_token):
                credentials.refresh(Request())
                _atomic_write_token(canonical, credentials.to_json())
    return credentials
