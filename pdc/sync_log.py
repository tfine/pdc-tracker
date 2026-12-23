"""Run one sync step and record how it went in sync_log."""

import sys
from datetime import datetime, timezone


def _now() -> str:
    return datetime.now(timezone.utc).replace(tzinfo=None).isoformat(timespec="seconds")


def run_step(conn, name: str, step) -> bool:
    """Run `step`, committing its work, and log the outcome.

    A step fails if it raises or returns a non-empty "problems" list; in the
    second case whatever it did manage to do is kept.
    """
    log_id = conn.execute(
        "INSERT INTO sync_log (source, started_at) VALUES (?, ?)", (name, _now())
    ).lastrowid
    conn.commit()

    try:
        result = step() or {}
        conn.commit()
        error = "; ".join(result.get("problems") or [])
        print(f"{name}: {result}")
    except Exception as exc:
        # PostgreSQL refuses all further statements until the rollback.
        conn.rollback()
        error = f"{type(exc).__name__}: {exc}"

    conn.execute(
        "UPDATE sync_log SET completed_at = ?, status = ?, error_message = ? WHERE id = ?",
        (_now(), "failed" if error else "completed", error[:2000] or None, log_id),
    )
    conn.commit()
    if error:
        print(f"{name} FAILED: {error}", file=sys.stderr)
    return not error
