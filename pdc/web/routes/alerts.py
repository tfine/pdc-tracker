"""Unsubscribe links in emails already sent keep working. Signups were removed
in December 2026 after bots used the form to send mail to strangers."""

from flask import Blueprint, redirect, url_for, flash

from pdc.db import get_db

bp = Blueprint("alerts", __name__, url_prefix="/alerts")


@bp.route("/unsubscribe/<token>")
def unsubscribe(token):
    with get_db() as conn:
        sub = conn.execute(
            "SELECT id, email FROM subscribers WHERE unsubscribe_token = ?", (token,)
        ).fetchone()
        if not sub:
            flash("Invalid unsubscribe link.", "error")
            return redirect(url_for("home.index"))
        conn.execute("DELETE FROM subscriptions WHERE subscriber_id = ?", (sub["id"],))
        conn.execute("DELETE FROM subscribers WHERE id = ?", (sub["id"],))
    flash("You've been unsubscribed.", "success")
    return redirect(url_for("home.index"))
