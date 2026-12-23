"""Runs on SQLite by default. Set TEST_DATABASE_URL to a throwaway PostgreSQL
database (its tables are DROPPED) to test what production uses."""

import os

import pytest

PG = os.getenv("TEST_DATABASE_URL", "")
os.environ["DATABASE_URL"] = PG

from pdc import db  # noqa: E402
from pdc.ingest import agenda_parser, agenda_scraper  # noqa: E402


@pytest.fixture
def conn(tmp_path, monkeypatch):
    for mod in (agenda_scraper, agenda_parser):
        monkeypatch.setattr(mod, "PDF_DIR", tmp_path / "agendas")
    monkeypatch.setattr(agenda_scraper, "MINUTES_PDF_DIR", tmp_path / "minutes")
    monkeypatch.setattr("pdc.storage.DO_SPACES_KEY", "")
    monkeypatch.setattr(db, "DB_PATH", tmp_path / "t.db")
    if PG:
        from sqlalchemy import text
        with db._get_engine().connect() as raw:
            raw.execute(text("DROP SCHEMA public CASCADE"))
            raw.execute(text("CREATE SCHEMA public"))
            raw.commit()
        db._schema_ready = False
    with db.get_db() as c:
        yield c
