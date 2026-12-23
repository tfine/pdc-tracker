import os
import re
import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path

from pdc.config import DB_PATH, DATA_DIR, DATABASE_URL

# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------

_TABLES_SQLITE = """
-- Projects: one row per unique project
CREATE TABLE IF NOT EXISTS projects (
    project_id          TEXT PRIMARY KEY,
    title               TEXT NOT NULL,
    borough             TEXT,
    project_type        TEXT,
    construction_type   TEXT,
    public_private      TEXT,
    lead_agency         TEXT,
    secondary_agency    TEXT,
    location_name       TEXT,
    address             TEXT,
    latitude            REAL,
    longitude           REAL,
    block               TEXT,
    lot                 TEXT,
    cc_district         TEXT,
    community_board     TEXT,
    first_seen_date     TEXT,
    last_seen_date      TEXT,
    current_stage       TEXT,
    final_result        TEXT,
    total_review_cycles INTEGER,
    created_at          TEXT DEFAULT (datetime('now')),
    updated_at          TEXT DEFAULT (datetime('now'))
);

-- Review events: one row per project appearance at a meeting
CREATE TABLE IF NOT EXISTS review_events (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id          TEXT NOT NULL REFERENCES projects(project_id),
    certificate_number  TEXT,
    meeting_date        TEXT NOT NULL,
    level_of_review     TEXT,
    action              TEXT,
    result              TEXT,
    agenda_section      TEXT,
    scheduled_time      TEXT,
    presentation_url    TEXT,
    data_source         TEXT NOT NULL,
    raw_data            TEXT,
    created_at          TEXT DEFAULT (datetime('now')),
    UNIQUE(project_id, meeting_date, level_of_review, data_source)
);

-- Meetings
CREATE TABLE IF NOT EXISTS meetings (
    meeting_date        TEXT PRIMARY KEY,
    agenda_pdf_url      TEXT,
    minutes_pdf_url     TEXT,
    agenda_fetched_at   TEXT,
    minutes_fetched_at  TEXT,
    location            TEXT,
    youtube_url         TEXT,
    notes               TEXT,
    agenda_sha256        TEXT,     -- hash of the agenda PDF last downloaded
    agenda_parsed_sha256 TEXT,     -- hash of the agenda PDF last parsed
    agenda_archived      INTEGER,  -- 0 = not in our archive, link to the city
    minutes_archived     INTEGER
);

-- Public art inventory
CREATE TABLE IF NOT EXISTS public_art (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    title               TEXT NOT NULL,
    alternate_title     TEXT,
    primary_artist      TEXT,
    secondary_artist    TEXT,
    primary_architect   TEXT,
    architecture_firm   TEXT,
    foundry             TEXT,
    fabricator          TEXT,
    date_created        TEXT,
    date_dedicated      TEXT,
    artwork_type1       TEXT,
    artwork_type2       TEXT,
    material            TEXT,
    location_name       TEXT,
    address             TEXT,
    borough             TEXT,
    latitude            REAL,
    longitude           REAL,
    block               TEXT,
    lot                 TEXT,
    subject_keyword     TEXT,
    inscription         TEXT,
    managing_agency     TEXT,
    acquisition         TEXT,
    pdc_records         TEXT,
    project_id          TEXT REFERENCES projects(project_id),
    created_at          TEXT DEFAULT (datetime('now'))
);

-- Announcements
CREATE TABLE IF NOT EXISTS announcements (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    source              TEXT NOT NULL,
    source_url          TEXT,
    title               TEXT,
    date_published      TEXT,
    content_summary     TEXT,
    matched_project_id  TEXT REFERENCES projects(project_id),
    matched_certificate TEXT,
    match_confidence    REAL,
    created_at          TEXT DEFAULT (datetime('now'))
);

-- YouTube meeting videos and transcripts
CREATE TABLE IF NOT EXISTS youtube_videos (
    video_id            TEXT PRIMARY KEY,
    title               TEXT,
    upload_date         TEXT,
    meeting_date        TEXT,
    url                 TEXT,
    duration_seconds    INTEGER,
    view_count          INTEGER,
    description         TEXT,
    has_transcript      BOOLEAN DEFAULT 0,
    transcript_text     TEXT,
    transcript_json     TEXT,
    fetched_at          TEXT DEFAULT (datetime('now'))
);

-- Sync log
CREATE TABLE IF NOT EXISTS sync_log (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    source              TEXT NOT NULL,
    started_at          TEXT NOT NULL,
    completed_at        TEXT,
    records_fetched     INTEGER,
    records_inserted    INTEGER,
    records_updated     INTEGER,
    status              TEXT DEFAULT 'running',
    error_message       TEXT
);

-- Email alert subscribers
CREATE TABLE IF NOT EXISTS subscribers (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    email               TEXT NOT NULL UNIQUE,
    verified            BOOLEAN DEFAULT 0,
    verify_token        TEXT,
    unsubscribe_token   TEXT NOT NULL,
    created_at          TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS subscriptions (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    subscriber_id       INTEGER REFERENCES subscribers(id),
    subscription_type   TEXT NOT NULL,
    filter_value        TEXT,
    created_at          TEXT DEFAULT (datetime('now')),
    UNIQUE(subscriber_id, subscription_type, filter_value)
);

CREATE TABLE IF NOT EXISTS alert_log (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    subscriber_id       INTEGER REFERENCES subscribers(id),
    subject             TEXT,
    trigger_type        TEXT,
    sent_at             TEXT DEFAULT (datetime('now'))
);

-- Project links: relationships between projects
CREATE TABLE IF NOT EXISTS project_links (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id_a        TEXT NOT NULL REFERENCES projects(project_id),
    project_id_b        TEXT NOT NULL REFERENCES projects(project_id),
    link_type           TEXT NOT NULL,  -- 'same_project', 'same_site', 'modification'
    confidence          REAL DEFAULT 1.0,
    created_at          TEXT DEFAULT (datetime('now')),
    UNIQUE(project_id_a, project_id_b, link_type)
);

-- Indexes
CREATE INDEX IF NOT EXISTS idx_review_events_project ON review_events(project_id);
CREATE INDEX IF NOT EXISTS idx_review_events_date ON review_events(meeting_date);
CREATE INDEX IF NOT EXISTS idx_review_events_cert ON review_events(certificate_number);
CREATE INDEX IF NOT EXISTS idx_projects_borough ON projects(borough);
CREATE INDEX IF NOT EXISTS idx_projects_type ON projects(project_type);
CREATE INDEX IF NOT EXISTS idx_projects_stage ON projects(current_stage);
CREATE INDEX IF NOT EXISTS idx_public_art_pdc ON public_art(pdc_records);
CREATE INDEX IF NOT EXISTS idx_announcements_project ON announcements(matched_project_id);
CREATE INDEX IF NOT EXISTS idx_youtube_meeting ON youtube_videos(meeting_date);
CREATE INDEX IF NOT EXISTS idx_project_links_a ON project_links(project_id_a);
CREATE INDEX IF NOT EXISTS idx_project_links_b ON project_links(project_id_b);

-- Stage progression view
CREATE VIEW IF NOT EXISTS project_stage_timeline AS
SELECT
    p.project_id,
    p.title,
    p.borough,
    p.project_type,
    p.lead_agency,
    MIN(CASE WHEN re.level_of_review LIKE '%Conceptual%'
              AND re.level_of_review NOT LIKE '%Preliminary%'
         THEN re.meeting_date END) AS conceptual_date,
    MIN(CASE WHEN re.level_of_review LIKE '%Preliminary%'
              AND re.level_of_review NOT LIKE '%Conceptual%'
              AND re.level_of_review NOT LIKE '%Final%'
         THEN re.meeting_date END) AS preliminary_date,
    MIN(CASE WHEN re.level_of_review LIKE '%Final%'
              AND re.level_of_review NOT LIKE '%Preliminary%'
         THEN re.meeting_date END) AS final_date,
    MIN(CASE WHEN re.level_of_review = 'Preliminary and Final'
         THEN re.meeting_date END) AS preliminary_and_final_date,
    p.final_result,
    CAST(julianday(
        MIN(CASE WHEN re.level_of_review LIKE '%Preliminary%'
                  AND re.level_of_review NOT LIKE '%Conceptual%'
                  AND re.level_of_review NOT LIKE '%Final%'
             THEN re.meeting_date END)
    ) - julianday(
        MIN(CASE WHEN re.level_of_review LIKE '%Conceptual%'
                  AND re.level_of_review NOT LIKE '%Preliminary%'
             THEN re.meeting_date END)
    ) AS INTEGER) AS days_conceptual_to_preliminary,
    CAST(julianday(
        MIN(CASE WHEN re.level_of_review LIKE '%Final%'
                  AND re.level_of_review NOT LIKE '%Preliminary%'
             THEN re.meeting_date END)
    ) - julianday(
        MIN(CASE WHEN re.level_of_review LIKE '%Preliminary%'
                  AND re.level_of_review NOT LIKE '%Conceptual%'
                  AND re.level_of_review NOT LIKE '%Final%'
             THEN re.meeting_date END)
    ) AS INTEGER) AS days_preliminary_to_final,
    COUNT(DISTINCT re.meeting_date) AS total_meetings,
    p.total_review_cycles
FROM projects p
LEFT JOIN review_events re ON p.project_id = re.project_id
    AND COALESCE(re.action, '') <> 'Removed from revised agenda'
GROUP BY p.project_id;
"""

_TABLES_PG = """
CREATE TABLE IF NOT EXISTS projects (
    project_id          TEXT PRIMARY KEY,
    title               TEXT NOT NULL,
    borough             TEXT,
    project_type        TEXT,
    construction_type   TEXT,
    public_private      TEXT,
    lead_agency         TEXT,
    secondary_agency    TEXT,
    location_name       TEXT,
    address             TEXT,
    latitude            DOUBLE PRECISION,
    longitude           DOUBLE PRECISION,
    block               TEXT,
    lot                 TEXT,
    cc_district         TEXT,
    community_board     TEXT,
    first_seen_date     TEXT,
    last_seen_date      TEXT,
    current_stage       TEXT,
    final_result        TEXT,
    total_review_cycles INTEGER,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS review_events (
    id                  SERIAL PRIMARY KEY,
    project_id          TEXT NOT NULL REFERENCES projects(project_id),
    certificate_number  TEXT,
    meeting_date        TEXT NOT NULL,
    level_of_review     TEXT,
    action              TEXT,
    result              TEXT,
    agenda_section      TEXT,
    scheduled_time      TEXT,
    presentation_url    TEXT,
    data_source         TEXT NOT NULL,
    raw_data            TEXT,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(project_id, meeting_date, level_of_review, data_source)
);

CREATE TABLE IF NOT EXISTS meetings (
    meeting_date        TEXT PRIMARY KEY,
    agenda_pdf_url      TEXT,
    minutes_pdf_url     TEXT,
    agenda_fetched_at   TEXT,
    minutes_fetched_at  TEXT,
    location            TEXT,
    youtube_url         TEXT,
    notes               TEXT,
    agenda_sha256        TEXT,     -- hash of the agenda PDF last downloaded
    agenda_parsed_sha256 TEXT,     -- hash of the agenda PDF last parsed
    agenda_archived      INTEGER,  -- 0 = not in our archive, link to the city
    minutes_archived     INTEGER
);

CREATE TABLE IF NOT EXISTS public_art (
    id                  SERIAL PRIMARY KEY,
    title               TEXT NOT NULL,
    alternate_title     TEXT,
    primary_artist      TEXT,
    secondary_artist    TEXT,
    primary_architect   TEXT,
    architecture_firm   TEXT,
    foundry             TEXT,
    fabricator          TEXT,
    date_created        TEXT,
    date_dedicated      TEXT,
    artwork_type1       TEXT,
    artwork_type2       TEXT,
    material            TEXT,
    location_name       TEXT,
    address             TEXT,
    borough             TEXT,
    latitude            DOUBLE PRECISION,
    longitude           DOUBLE PRECISION,
    block               TEXT,
    lot                 TEXT,
    subject_keyword     TEXT,
    inscription         TEXT,
    managing_agency     TEXT,
    acquisition         TEXT,
    pdc_records         TEXT,
    project_id          TEXT REFERENCES projects(project_id),
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS announcements (
    id                  SERIAL PRIMARY KEY,
    source              TEXT NOT NULL,
    source_url          TEXT,
    title               TEXT,
    date_published      TEXT,
    content_summary     TEXT,
    matched_project_id  TEXT REFERENCES projects(project_id),
    matched_certificate TEXT,
    match_confidence    DOUBLE PRECISION,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS youtube_videos (
    video_id            TEXT PRIMARY KEY,
    title               TEXT,
    upload_date         TEXT,
    meeting_date        TEXT,
    url                 TEXT,
    duration_seconds    INTEGER,
    view_count          INTEGER,
    description         TEXT,
    has_transcript      BOOLEAN DEFAULT FALSE,
    transcript_text     TEXT,
    transcript_json     TEXT,
    fetched_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS sync_log (
    id                  SERIAL PRIMARY KEY,
    source              TEXT NOT NULL,
    started_at          TIMESTAMP NOT NULL,
    completed_at        TIMESTAMP,
    records_fetched     INTEGER,
    records_inserted    INTEGER,
    records_updated     INTEGER,
    status              TEXT DEFAULT 'running',
    error_message       TEXT
);

CREATE TABLE IF NOT EXISTS subscribers (
    id                  SERIAL PRIMARY KEY,
    email               TEXT NOT NULL UNIQUE,
    verified            BOOLEAN DEFAULT FALSE,
    verify_token        TEXT,
    unsubscribe_token   TEXT NOT NULL,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS subscriptions (
    id                  SERIAL PRIMARY KEY,
    subscriber_id       INTEGER REFERENCES subscribers(id),
    subscription_type   TEXT NOT NULL,
    filter_value        TEXT,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(subscriber_id, subscription_type, filter_value)
);

CREATE TABLE IF NOT EXISTS alert_log (
    id                  SERIAL PRIMARY KEY,
    subscriber_id       INTEGER REFERENCES subscribers(id),
    subject             TEXT,
    trigger_type        TEXT,
    sent_at             TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS project_links (
    id                  SERIAL PRIMARY KEY,
    project_id_a        TEXT NOT NULL REFERENCES projects(project_id),
    project_id_b        TEXT NOT NULL REFERENCES projects(project_id),
    link_type           TEXT NOT NULL,
    confidence          DOUBLE PRECISION DEFAULT 1.0,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(project_id_a, project_id_b, link_type)
);

CREATE INDEX IF NOT EXISTS idx_review_events_project ON review_events(project_id);
CREATE INDEX IF NOT EXISTS idx_review_events_date ON review_events(meeting_date);
CREATE INDEX IF NOT EXISTS idx_review_events_cert ON review_events(certificate_number);
CREATE INDEX IF NOT EXISTS idx_projects_borough ON projects(borough);
CREATE INDEX IF NOT EXISTS idx_projects_type ON projects(project_type);
CREATE INDEX IF NOT EXISTS idx_projects_stage ON projects(current_stage);
CREATE INDEX IF NOT EXISTS idx_public_art_pdc ON public_art(pdc_records);
CREATE INDEX IF NOT EXISTS idx_announcements_project ON announcements(matched_project_id);
CREATE INDEX IF NOT EXISTS idx_youtube_meeting ON youtube_videos(meeting_date);
CREATE INDEX IF NOT EXISTS idx_project_links_a ON project_links(project_id_a);
CREATE INDEX IF NOT EXISTS idx_project_links_b ON project_links(project_id_b);
"""

_VIEW_PG = """
CREATE OR REPLACE VIEW project_stage_timeline AS
SELECT
    p.project_id,
    p.title,
    p.borough,
    p.project_type,
    p.lead_agency,
    MIN(CASE WHEN re.level_of_review LIKE '%Conceptual%'
              AND re.level_of_review NOT LIKE '%Preliminary%'
         THEN re.meeting_date END) AS conceptual_date,
    MIN(CASE WHEN re.level_of_review LIKE '%Preliminary%'
              AND re.level_of_review NOT LIKE '%Conceptual%'
              AND re.level_of_review NOT LIKE '%Final%'
         THEN re.meeting_date END) AS preliminary_date,
    MIN(CASE WHEN re.level_of_review LIKE '%Final%'
              AND re.level_of_review NOT LIKE '%Preliminary%'
         THEN re.meeting_date END) AS final_date,
    MIN(CASE WHEN re.level_of_review = 'Preliminary and Final'
         THEN re.meeting_date END) AS preliminary_and_final_date,
    p.final_result,
    (MIN(CASE WHEN re.level_of_review LIKE '%Preliminary%'
              AND re.level_of_review NOT LIKE '%Conceptual%'
              AND re.level_of_review NOT LIKE '%Final%'
         THEN re.meeting_date END)::date
    - MIN(CASE WHEN re.level_of_review LIKE '%Conceptual%'
              AND re.level_of_review NOT LIKE '%Preliminary%'
         THEN re.meeting_date END)::date
    ) AS days_conceptual_to_preliminary,
    (MIN(CASE WHEN re.level_of_review LIKE '%Final%'
              AND re.level_of_review NOT LIKE '%Preliminary%'
         THEN re.meeting_date END)::date
    - MIN(CASE WHEN re.level_of_review LIKE '%Preliminary%'
              AND re.level_of_review NOT LIKE '%Conceptual%'
              AND re.level_of_review NOT LIKE '%Final%'
         THEN re.meeting_date END)::date
    ) AS days_preliminary_to_final,
    COUNT(DISTINCT re.meeting_date) AS total_meetings,
    p.total_review_cycles
FROM projects p
LEFT JOIN review_events re ON p.project_id = re.project_id
    AND COALESCE(re.action, '') <> 'Removed from revised agenda'
GROUP BY p.project_id, p.title, p.borough, p.project_type, p.lead_agency,
         p.final_result, p.total_review_cycles;
"""

# Columns added to `meetings` after the first release. CREATE TABLE IF NOT
# EXISTS never alters an existing table, so add them explicitly.
_MEETINGS_ADDED_COLUMNS = {
    "agenda_sha256": "TEXT",
    "agenda_parsed_sha256": "TEXT",
    "agenda_archived": "INTEGER",
    "minutes_archived": "INTEGER",
}

_FTS_INDEX_PG = """
CREATE INDEX IF NOT EXISTS idx_transcript_fts ON youtube_videos
    USING GIN(to_tsvector('english', COALESCE(transcript_text, '')));
"""

# ---------------------------------------------------------------------------
# SQL dialect translation (SQLite → PostgreSQL)
# ---------------------------------------------------------------------------

def _replace_julianday(sql):
    """Replace julianday(expr) with (expr)::date, handling nested parens."""
    result = []
    i = 0
    lower = sql.lower()
    while i < len(sql):
        pos = lower.find("julianday(", i)
        if pos == -1:
            result.append(sql[i:])
            break
        result.append(sql[i:pos])
        # Find matching closing paren
        paren_start = pos + len("julianday(")
        depth = 1
        j = paren_start
        while j < len(sql) and depth > 0:
            if sql[j] == "(":
                depth += 1
            elif sql[j] == ")":
                depth -= 1
            j += 1
        inner = sql[paren_start : j - 1]
        result.append(f"({inner})::date")
        i = j
    return "".join(result)


def _translate_sql(sql):
    """Translate SQLite SQL to PostgreSQL dialect."""
    # datetime('now') → CURRENT_TIMESTAMP
    sql = sql.replace("datetime('now')", "CURRENT_TIMESTAMP")

    # date('now') → CURRENT_DATE
    sql = sql.replace("date('now')", "CURRENT_DATE")

    # Boolean: has_transcript = 1 → has_transcript = true, = 0 → = false
    sql = re.sub(r"\b(verified|has_transcript)\s*=\s*1\b", r"\1 = true", sql)
    sql = re.sub(r"\b(verified|has_transcript)\s*=\s*0\b", r"\1 = false", sql)

    # INSERT OR IGNORE INTO → INSERT INTO … ON CONFLICT DO NOTHING
    is_insert_or_ignore = bool(
        re.search(r"INSERT\s+OR\s+IGNORE\s+INTO", sql, re.IGNORECASE)
    )
    if is_insert_or_ignore:
        sql = re.sub(
            r"INSERT\s+OR\s+IGNORE\s+INTO", "INSERT INTO", sql, flags=re.IGNORECASE
        )

    # julianday(expr) → (expr)::date
    if "julianday" in sql.lower():
        sql = _replace_julianday(sql)

    # a IS b  (NULL-safe equality, not IS NULL / IS NOT NULL) →
    # a IS NOT DISTINCT FROM b
    sql = re.sub(
        r"\bIS\s+(?!NULL\b|NOT\b|TRUE\b|FALSE\b|DISTINCT\b)(\w+(?:\.\w+)?)",
        r"IS NOT DISTINCT FROM \1",
        sql,
        flags=re.IGNORECASE,
    )

    # ILIKE → LIKE (SQLite LIKE is already case-insensitive for ASCII)
    # This is a no-op for PostgreSQL; for SQLite we reverse it in the else branch
    # (handled below)

    # PRAGMA statements → no-op
    if sql.strip().upper().startswith("PRAGMA"):
        return "SELECT 1"

    # Append ON CONFLICT DO NOTHING (after VALUES / end of statement)
    if is_insert_or_ignore:
        sql = sql.rstrip().rstrip(";") + " ON CONFLICT DO NOTHING"

    return sql


def _positional_to_named(sql, params):
    """Convert ? placeholders + tuple params → :p0 named params + dict."""
    if params is None:
        return sql, {}
    param_dict = {}
    counter = [0]

    def _replacer(_match):
        name = f"p{counter[0]}"
        counter[0] += 1
        return f":{name}"

    new_sql = re.sub(r"\?", _replacer, sql)
    for idx, val in enumerate(params):
        param_dict[f"p{idx}"] = val
    return new_sql, param_dict


# ---------------------------------------------------------------------------
# Row / Result wrappers for PostgreSQL (so row["col"] works everywhere)
# ---------------------------------------------------------------------------

class _DictRow:
    """Row that supports row["col"], row[0], dict(row), keys()."""

    __slots__ = ("_data", "_keys")

    def __init__(self, mapping):
        self._data = dict(mapping)
        self._keys = list(self._data.keys())

    def __getitem__(self, key):
        if isinstance(key, int):
            return self._data[self._keys[key]]
        return self._data[key]

    def __contains__(self, key):
        return key in self._data

    def keys(self):
        return self._keys

    def __iter__(self):
        return iter(self._data.values())

    def __len__(self):
        return len(self._data)

    def __repr__(self):
        return f"_DictRow({self._data})"


class _PgCursorResult:
    """Wraps a SQLAlchemy CursorResult to expose fetchone/fetchall/_DictRow."""

    def __init__(self, sa_result, sa_conn, wants_lastrowid=False):
        self._result = sa_result
        self._lastrowid = None
        # Retrieve lastrowid via lastval(), but only for INSERTs and inside
        # a SAVEPOINT: lastval() raises if no sequence has been used on this
        # session yet, and a bare error would abort the whole transaction
        # (silently rolling back the caller's writes on commit).
        if wants_lastrowid and sa_result.returns_rows is False:
            from sqlalchemy import text as _t
            nested = None
            try:
                nested = sa_conn.begin_nested()
                row = sa_conn.execute(_t("SELECT lastval()")).fetchone()
                nested.commit()
                if row:
                    self._lastrowid = row[0]
            except Exception:
                if nested is not None:
                    try:
                        nested.rollback()
                    except Exception:
                        pass

    @property
    def lastrowid(self):
        return self._lastrowid

    @property
    def rowcount(self):
        return self._result.rowcount

    def fetchone(self):
        row = self._result.fetchone()
        if row is None:
            return None
        return _DictRow(row._mapping)

    def fetchall(self):
        return [_DictRow(r._mapping) for r in self._result.fetchall()]


class _PgConnection:
    """Wraps a SQLAlchemy connection to match the sqlite3.Connection interface."""

    def __init__(self, sa_conn):
        self._conn = sa_conn

    def execute(self, sql, params=None):
        from sqlalchemy import text
        sql = _translate_sql(sql)
        sql, param_dict = _positional_to_named(sql, params)
        wants_lastrowid = sql.lstrip()[:6].upper() == "INSERT"
        result = self._conn.execute(text(sql), param_dict or {})
        return _PgCursorResult(result, self._conn, wants_lastrowid)

    def executescript(self, sql):
        from sqlalchemy import text
        for stmt in sql.split(";"):
            stmt = stmt.strip()
            if stmt:
                self._conn.execute(text(stmt))

    def commit(self):
        self._conn.commit()

    def rollback(self):
        self._conn.rollback()

    def close(self):
        self._conn.close()


# ---------------------------------------------------------------------------
# Engine / init / get_db  (public API — unchanged interface)
# ---------------------------------------------------------------------------

class _SqliteConnection:
    """Thin wrapper around sqlite3.Connection to handle ILIKE → LIKE."""

    def __init__(self, conn):
        self._conn = conn

    def execute(self, sql, params=None):
        sql = re.sub(r'\bILIKE\b', 'LIKE', sql)
        if params:
            return self._conn.execute(sql, params)
        return self._conn.execute(sql)

    def executescript(self, sql):
        return self._conn.executescript(sql)

    def commit(self):
        self._conn.commit()

    def rollback(self):
        self._conn.rollback()

    def close(self):
        self._conn.close()


_engine = None
_schema_ready = False
_schema_lock = threading.Lock()

# Arbitrary app-wide key for pg_advisory_xact_lock, so concurrent processes
# (gunicorn workers, cron jobs) serialize schema DDL instead of fighting
# over the exclusive lock CREATE OR REPLACE VIEW takes.
_SCHEMA_LOCK_KEY = 743_929_101


def engine_url(url: str) -> str:
    """Name the driver explicitly.

    SQLAlchemy 2.1 changed what a bare postgresql:// means from psycopg2 to
    psycopg 3, which this project doesn't install.
    """
    return re.sub(r"^postgresql://", "postgresql+psycopg2://", url)


def _get_engine():
    global _engine
    if _engine is None:
        from sqlalchemy import create_engine
        connect_args = {"connect_timeout": 10}
        # Kill any single statement that runs away, so a stuck query can't
        # wedge a web worker indefinitely. Override via env if a migration
        # legitimately needs longer.
        stmt_timeout_ms = int(os.getenv("PG_STATEMENT_TIMEOUT_MS", "30000"))
        if stmt_timeout_ms > 0:
            connect_args["options"] = f"-c statement_timeout={stmt_timeout_ms}"
        _engine = create_engine(
            engine_url(DATABASE_URL),
            pool_pre_ping=True,
            pool_recycle=300,
            pool_size=int(os.getenv("PG_POOL_SIZE", "5")),
            max_overflow=int(os.getenv("PG_MAX_OVERFLOW", "5")),
            pool_timeout=10,
            connect_args=connect_args,
        )
    return _engine


def _use_pg():
    return DATABASE_URL.startswith("postgresql")


def ensure_data_dir():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    (DATA_DIR / "pdfs" / "agendas").mkdir(parents=True, exist_ok=True)


def ensure_schema():
    """Create tables/view/indexes exactly once per process (PostgreSQL).

    Safe to call repeatedly and from multiple threads; on failure the flag
    stays unset so the next call retries.
    """
    global _schema_ready
    if _schema_ready or not _use_pg():
        return
    with _schema_lock:
        if _schema_ready:
            return
        from sqlalchemy import text
        engine = _get_engine()
        with engine.connect() as raw:
            # Serialize DDL across processes; released at commit.
            raw.execute(text(f"SELECT pg_advisory_xact_lock({_SCHEMA_LOCK_KEY})"))
            for stmt in _TABLES_PG.split(";"):
                stmt = stmt.strip()
                if stmt:
                    raw.execute(text(stmt))
            for col, coltype in _MEETINGS_ADDED_COLUMNS.items():
                raw.execute(text(
                    f"ALTER TABLE meetings ADD COLUMN IF NOT EXISTS {col} {coltype}"
                ))
            raw.execute(text(_VIEW_PG))
            raw.commit()
            # FTS index in its own transaction so a failure here can't
            # roll back the tables/view above.
            try:
                raw.execute(text(_FTS_INDEX_PG))
                raw.commit()
            except Exception:
                raw.rollback()
        _schema_ready = True


def init_db(db_path: Path | None = None):
    """Initialise database and return a connection (sqlite3 or PG wrapper).

    For PostgreSQL the *db_path* argument is ignored. Schema DDL runs once
    per process, not per connection — CREATE OR REPLACE VIEW takes an
    ACCESS EXCLUSIVE lock, and running it on every request serializes all
    traffic behind it.
    """
    if _use_pg():
        ensure_schema()
        return _PgConnection(_get_engine().connect())

    # On Railway a missing DATABASE_URL would otherwise mean writing to a
    # throwaway SQLite file and reporting success.
    if os.getenv("RAILWAY_ENVIRONMENT_NAME") or os.getenv("RAILWAY_PROJECT_ID"):
        raise RuntimeError(
            "DATABASE_URL is not set to a PostgreSQL URL on this Railway service. "
            "Add it under Variables as a reference to the Postgres service."
        )

    # SQLite path (local dev)
    path = db_path or DB_PATH
    ensure_data_dir()
    raw = sqlite3.connect(str(path))
    raw.row_factory = sqlite3.Row
    raw.execute("PRAGMA journal_mode=WAL")
    raw.execute("PRAGMA foreign_keys=ON")
    raw.executescript(_TABLES_SQLITE)
    have = {r["name"] for r in raw.execute("PRAGMA table_info(meetings)")}
    for col, coltype in _MEETINGS_ADDED_COLUMNS.items():
        if col not in have:
            raw.execute(f"ALTER TABLE meetings ADD COLUMN {col} {coltype}")
    return _SqliteConnection(raw)


@contextmanager
def get_db(db_path: Path | None = None):
    """Context manager yielding a connection (sqlite3 or PG wrapper)."""
    conn = init_db(db_path)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# Keep old SCHEMA constant for backward compat (tests etc.)
SCHEMA = _TABLES_SQLITE
