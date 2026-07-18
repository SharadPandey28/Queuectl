"""Configuration helpers — read/write the ``config`` table.

All tunable parameters (``max_retries``, ``backoff_base``) live in the
database so they survive restarts and can be changed at runtime via
``queuectl config set <key> <value>``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from queuectl.storage import JobStore

# ── Defaults (used only when seeding on first run) ────────────────────

DEFAULTS: dict[str, str] = {
    "max_retries": "3",
    "backoff_base": "2",
}

# Valid config keys (for validation)
VALID_KEYS: set[str] = {"max_retries", "backoff_base"}

# CLI-friendly key mapping (hyphenated → underscored)
_KEY_MAP: dict[str, str] = {
    "max-retries": "max_retries",
    "backoff-base": "backoff_base",
}


def _normalize_key(key: str) -> str:
    """Convert CLI-style hyphenated keys to DB-style underscored keys."""
    return _KEY_MAP.get(key, key)


def get_config(store: JobStore, key: str) -> str | None:
    """Read a single config value.  Returns ``None`` if not set."""
    key = _normalize_key(key)
    cur = store.conn.execute(
        "SELECT value FROM config WHERE key = ?", (key,)
    )
    row = cur.fetchone()
    return row["value"] if row else None


def set_config(store: JobStore, key: str, value: str) -> None:
    """Upsert a config value."""
    key = _normalize_key(key)
    store.conn.execute(
        "INSERT OR REPLACE INTO config (key, value) VALUES (?, ?)",
        (key, value),
    )
    store.conn.commit()


def get_max_retries(store: JobStore) -> int:
    """Convenience: return ``max_retries`` as an int (default 3)."""
    val = get_config(store, "max_retries")
    return int(val) if val else int(DEFAULTS["max_retries"])


def get_backoff_base(store: JobStore) -> int:
    """Convenience: return ``backoff_base`` as an int (default 2)."""
    val = get_config(store, "backoff_base")
    return int(val) if val else int(DEFAULTS["backoff_base"])
