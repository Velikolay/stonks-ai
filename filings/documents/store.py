"""A content-addressed blob store for document bytes.

A document is stored once under the SHA-256 of its bytes, at
``<root>/<first two hex digits>/<sha256>``, so two machines that fetched the
same document hold the same file and a copy between them (rsync) needs no
mapping. ``DOCUMENT_STORE`` moves the root; the default sits beside
edgartools' own caches.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import Optional

DEFAULT_ROOT = Path.home() / ".edgar" / "_documents"


def default_root() -> Path:
    """``DOCUMENT_STORE`` when set, else ``~/.edgar/_documents``."""
    configured = os.getenv("DOCUMENT_STORE")
    return Path(configured).expanduser() if configured else DEFAULT_ROOT


def sha256_of(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class BlobStore:
    """Bytes by their SHA-256."""

    def __init__(self, root: Optional[Path] = None) -> None:
        self.root = root or default_root()

    def path(self, sha256: str) -> Path:
        return self.root / sha256[:2] / sha256

    def put(self, data: bytes) -> str:
        """Store ``data`` and return its SHA-256; storing twice is a no-op."""
        digest = sha256_of(data)
        target = self.path(digest)
        if not target.exists():
            target.parent.mkdir(parents=True, exist_ok=True)
            partial = target.with_suffix(".partial")
            partial.write_bytes(data)
            partial.replace(target)
        return digest

    def get(self, sha256: str) -> Optional[bytes]:
        target = self.path(sha256)
        return target.read_bytes() if target.exists() else None

    def __contains__(self, sha256: str) -> bool:
        return self.path(sha256).exists()
