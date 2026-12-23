from datetime import date, timedelta

import httpx
import pytest

from pdc import agenda_check, db, email_alerts
from pdc.config import CURRENT_MEETINGS_URL, PAST_AGENDAS_URL
from pdc.ingest import agenda_parser, agenda_scraper, socrata

SOON = date.today() + timedelta(days=5)
AGENDA = f"https://www.nyc.gov/a/agenda-{SOON.month}-{SOON.day}-{SOON.year}.pdf"

ONE = "30001: Construction of a park, Manhattan. (Preliminary) (CC 1, CB 1) DPR"
TWO = "30002: Installation of a sign, Queens. (Final) (CC 2, CB 2) DOT"


@pytest.fixture
def city(monkeypatch):
    """A fake nyc.gov: {url: body or status code}."""
    site = {PAST_AGENDAS_URL: "", CURRENT_MEETINGS_URL: f'<a href="{AGENDA}">x</a>'}

    def get(url, **_):
        body = site.get(url, 404)
        req = httpx.Request("GET", url)
        if isinstance(body, int):
            return httpx.Response(body, request=req)
        return httpx.Response(200, content=body.encode(), request=req)

    monkeypatch.setattr(agenda_scraper.httpx, "get", get)
    # Fake PDFs are plain text behind a %PDF marker.
    monkeypatch.setattr(
        agenda_parser, "extract_text", lambda p: p.read_text().removeprefix("%PDF\n")
    )
    return site


def events(conn):
    return {
        r["certificate_number"]: (r["level_of_review"], r["action"])
        for r in conn.execute(
            "SELECT certificate_number, level_of_review, action FROM review_events"
        ).fetchall()
    }


def sync(conn):
    result = agenda_scraper.sync_agendas(conn)
    return result, agenda_parser.sync_parse_agendas(conn)


def test_revised_agenda_updates_items_and_keeps_removed_ones(conn, city):
    city[AGENDA] = f"%PDF\n{ONE}\n{TWO}"
    assert sync(conn)[0]["downloaded"] == 1
    assert events(conn) == {"30001": ("Preliminary", None), "30002": ("Final", None)}
    assert sync(conn)[0]["revised"] == 0

    city[AGENDA] = "%PDF\n" + ONE.replace("Preliminary", "Conceptual")
    assert sync(conn)[0]["revised"] == 1
    assert events(conn) == {
        "30001": ("Conceptual", None), "30002": ("Final", agenda_parser.REMOVED)
    }

    city[AGENDA] = f"%PDF\n{ONE}\n{TWO}"
    sync(conn)
    assert events(conn)["30002"] == ("Final", None)


def test_unparsed_agenda_is_retried_in_a_fresh_container(conn, city, monkeypatch, tmp_path):
    city[AGENDA] = f"%PDF\n{ONE}"
    with monkeypatch.context() as m:
        m.setattr(agenda_parser, "extract_text", lambda p: 1 / 0)
        assert sync(conn)[1]["problems"]
    for f in (tmp_path / "agendas").iterdir():
        f.unlink()
    assert sync(conn)[1]["pdfs_parsed"] == 1


def test_blocked_city_site_is_reported(conn, city):
    city[PAST_AGENDAS_URL] = city[CURRENT_MEETINGS_URL] = 403
    assert len(agenda_scraper.sync_agendas(conn)["problems"]) == 2


def test_block_page_is_not_saved_as_a_pdf(conn, city):
    city[AGENDA] = "<html>Access denied</html>"
    result = agenda_scraper.sync_agendas(conn)
    assert result["downloaded"] == 0 and result["problems"]


def test_agenda_check_logs_failures(conn, city):
    city[AGENDA] = f"%PDF\n{ONE}"
    conn.commit()
    # No minutes are linked on the fake site, which counts as a problem.
    assert agenda_check.check_for_new_agendas() == ["minutes"]
    log = {
        r["source"]: r["status"]
        for r in conn.execute("SELECT source, status FROM sync_log").fetchall()
    }
    assert log == {"agendas": "completed", "agenda_parser": "completed",
                   "matcher": "completed", "minutes": "failed"}


def test_open_data_sync_updates_existing_projects(conn, monkeypatch):
    rec = {"project_id": "1", "title": "T", "level_of_review": "Final"}

    def feed(day):
        rows = [{**rec, "date": day, "meeting_date": day}]
        monkeypatch.setattr(socrata, "fetch_all", lambda *a, **k: rows)
        socrata.sync_monthly_review(conn)
        socrata.sync_annual_report(conn)
        return conn.execute("SELECT last_seen_date FROM projects").fetchone()[0]

    assert feed("2026-06-22") == "2026-06-22"
    assert feed("2026-09-21") == "2026-09-21"
    assert feed("2026-01-20") == "2026-09-21"


def test_alerts_stay_off_until_enabled(conn, monkeypatch):
    sent = []
    monkeypatch.setattr(email_alerts, "send_alert_email", lambda *a: sent.append(a))
    conn.execute(
        "INSERT INTO subscribers (email, verified, unsubscribe_token) VALUES (?, ?, ?)",
        ("a@example.com", True, "t"),
    )
    sid = conn.execute("SELECT id FROM subscribers").fetchone()[0]
    conn.execute(
        "INSERT INTO subscriptions (subscriber_id, subscription_type) VALUES (?, ?)",
        (sid, "all_meetings"),
    )
    new = {"trigger_type": "new_agenda", "title": "x", "meeting_date": SOON.isoformat()}
    old = {**new, "meeting_date": "2026-01-20"}

    assert email_alerts.fan_out_alerts(conn, [new]) == 0
    monkeypatch.setattr(email_alerts, "SEND_ALERTS", True)
    assert email_alerts.fan_out_alerts(conn, [old]) == 0
    assert email_alerts.fan_out_alerts(conn, [new]) == 1
    assert len(sent) == 1


def test_railway_without_database_refuses_to_run(monkeypatch):
    monkeypatch.setattr(db, "DATABASE_URL", "")
    monkeypatch.setenv("RAILWAY_PROJECT_ID", "x")
    with pytest.raises(RuntimeError, match="DATABASE_URL"):
        db.init_db()


def test_pages_link_to_the_city_when_not_archived(conn, city):
    from pdc.web import create_app
    city[AGENDA] = f"%PDF\n{ONE}"
    sync(conn)
    conn.execute(
        "UPDATE meetings SET minutes_pdf_url = 'https://www.nyc.gov/m.pdf', minutes_archived = 0"
    )
    conn.commit()
    client = create_app().test_client()
    for page in ("/", "/meetings/", f"/meetings/{SOON}", "/projects/", "/projects/agenda_30001"):
        assert client.get(page).status_code == 200
    html = client.get("/meetings/").text
    assert AGENDA in html and "digitaloceanspaces" not in html
    assert "https://www.nyc.gov/m.pdf" in client.get("/projects/agenda_30001").text


@pytest.mark.parametrize("filename, expected", [
    ("9-22-26-PDC-Public- Agenda-Rev.pdf", "2026-09-22"),
    ("07-20-26-meeting-minutes-certificates.pdf", "2026-07-20"),
    ("5-18-2026-meeting-minutes-certificates.pdf", "2026-05-18"),
    ("Minutes_3_2_15.PDF", "2015-03-02"),
    ("minutes-20150323.PDF", "2015-03-23"),
    ("4-16-8-public-agenda-.pdf", None),
])
def test_meeting_date_from_filename(filename, expected):
    assert agenda_scraper._parse_meeting_date(filename) == expected


def test_item_without_period_before_level_is_parsed():
    text = "30579: A mural (Flying Over), 227 Madison Street, Manhattan (Preliminary)\n(CC 1, CB 3) HHC"
    (item,) = agenda_parser.parse_agenda_text(text, "2026-10-20")
    assert item["level_of_review"] == "Preliminary"
    assert item["title"] == "A mural (Flying Over), 227 Madison Street, Manhattan"
    assert (item["cc_district"], item["community_board"], item["agency"]) == ("1", "3", "HHC")


def test_signups_are_gone_but_unsubscribe_works(conn, city):
    from pdc.web import create_app
    city[AGENDA] = f"%PDF\n{ONE}"
    sync(conn)
    conn.execute("INSERT INTO subscribers (email, unsubscribe_token) VALUES ('a@example.com', 't')")
    conn.commit()
    client = create_app().test_client()
    assert client.post("/alerts/subscribe", data={"email": "b@example.com"}).status_code == 404
    assert client.get("/alerts/verify/x").status_code == 404
    for page in ("/", "/projects/agenda_30001"):
        assert "alerts/subscribe" not in client.get(page).text
    assert client.get("/alerts/unsubscribe/t").status_code == 302
    assert conn.execute("SELECT COUNT(*) FROM subscribers").fetchone()[0] == 0
