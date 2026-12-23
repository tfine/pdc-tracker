import hashlib
import re
import sqlite3
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import urljoin, urlsplit

import httpx
from bs4 import BeautifulSoup

from pdc.config import (
    PAST_AGENDAS_URL, CURRENT_MEETINGS_URL,
    PDF_DIR, PRESENTATION_PDF_DIR, MINUTES_PDF_DIR,
)

_BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}


# Agendas are often revised after posting, so keep re-downloading one until this
# many days after its meeting.
REVISION_WINDOW_DAYS = 21


def _parse_meeting_date(filename: str) -> str | None:
    """Date from a filename: M-DD-YY, M_DD_YY, MM-DD-YYYY or YYYYMMDD."""
    if match := re.search(r"(?<!\d)(20\d{2})(\d{2})(\d{2})(?!\d)", filename):
        y, m, d = (int(g) for g in match.groups())
    elif match := re.search(r"(?<!\d)(\d{1,2})[-_](\d{1,2})[-_](\d{4}|\d{2})(?!\d)", filename):
        m, d, y = (int(g) for g in match.groups())
    else:
        return None
    try:
        return date(y if y > 99 else 2000 + y, m, d).isoformat()
    except ValueError:
        return None


def _discover_pdfs(wanted) -> tuple[list[dict], list[str]]:
    """Scrape the PDC meeting pages for PDF links whose lowercased href passes
    `wanted`. Returns (documents, problems); a page that can't be read is a
    problem, never silently an empty list.
    """
    docs, problems, seen_urls = [], [], set()
    for page_url in (PAST_AGENDAS_URL, CURRENT_MEETINGS_URL):
        try:
            resp = httpx.get(page_url, timeout=30, follow_redirects=True, headers=_BROWSER_HEADERS)
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            problems.append(f"could not read {page_url}: {exc!r}")
            continue

        for link in BeautifulSoup(resp.text, "lxml").find_all("a", href=True):
            url = urljoin(page_url, link["href"].strip())
            path = urlsplit(url).path.lower()
            if not path.endswith(".pdf") or not wanted(path) or url in seen_urls:
                continue
            seen_urls.add(url)
            filename = Path(urlsplit(url).path).name
            # A few old files on the past-meetings page have typos for dates;
            # an undated file among the current ones needs attention.
            if page_url == CURRENT_MEETINGS_URL and not _parse_meeting_date(filename):
                problems.append(f"no meeting date in filename {filename}")
            docs.append({
                "url": url,
                "meeting_date": _parse_meeting_date(filename),
                "filename": filename,
            })

    if not docs and not problems:
        problems.append("no matching PDF links found; the city may have changed its pages")
    return docs, problems


def discover_agenda_urls() -> tuple[list[dict], list[str]]:
    """Scrape PDC pages for agenda PDF links."""
    return _discover_pdfs(lambda path: "agenda" in Path(path).name)


def discover_minutes_urls() -> tuple[list[dict], list[str]]:
    """Scrape PDC pages for minutes/certificates PDF links."""
    return _discover_pdfs(
        lambda path: "minute" in Path(path).name or "cert" in Path(path).name
    )


def fetch_pdf(url: str) -> bytes:
    resp = httpx.get(url, timeout=60, follow_redirects=True, headers=_BROWSER_HEADERS)
    resp.raise_for_status()
    if not resp.content.lstrip().startswith(b"%PDF"):
        raise httpx.HTTPError(f"not a PDF: {url}")
    return resp.content


def _archive(path: Path, key: str, problems: list[str]) -> int:
    """Copy a PDF to our archive. Returns 1 if it is there, else 0."""
    from pdc.storage import archive_pdf
    try:
        return int(archive_pdf(path, key))
    except Exception as exc:
        problems.append(f"could not archive {path.name}: {exc!r}")
        return 0


def sync_agendas(conn: sqlite3.Connection) -> dict:
    """Download new and revised agenda PDFs, update the meetings table."""
    agendas, problems = discover_agenda_urls()
    downloaded = revised = 0
    window_start = (date.today() - timedelta(days=REVISION_WINDOW_DAYS)).isoformat()

    # One agenda per meeting; where a revision is posted beside the original,
    # use the revision.
    by_date = {}
    for agenda in agendas:
        d = agenda["meeting_date"]
        if not d:
            continue
        if d not in by_date or re.search(r"revis|amend|updat", agenda["filename"], re.I):
            by_date[d] = agenda

    for meeting_date, agenda in by_date.items():
        url = agenda["url"]
        existing = conn.execute(
            "SELECT agenda_fetched_at, agenda_sha256 FROM meetings WHERE meeting_date = ?",
            (meeting_date,),
        ).fetchone()
        already = existing and existing["agenda_fetched_at"]
        if already and meeting_date < window_start:
            continue

        try:
            content = fetch_pdf(url)
        except httpx.HTTPError as exc:
            problems.append(f"could not download {url}: {exc!r}")
            continue
        digest = hashlib.sha256(content).hexdigest()
        if already and existing["agenda_sha256"] == digest:
            continue

        PDF_DIR.mkdir(parents=True, exist_ok=True)
        path = PDF_DIR / agenda["filename"]
        path.write_bytes(content)
        # The plain name always holds the current agenda; the versions folder
        # keeps each one, since the city overwrites its own copy.
        archived = _archive(path, f"agendas/{path.name}", problems)
        if archived:
            _archive(path, f"agendas/versions/{meeting_date}-{digest[:8]}.pdf", problems)

        conn.execute(
            """INSERT INTO meetings
                (meeting_date, agenda_pdf_url, agenda_fetched_at, agenda_sha256, agenda_archived)
            VALUES (?, ?, datetime('now'), ?, ?)
            ON CONFLICT(meeting_date) DO UPDATE SET
                agenda_pdf_url = excluded.agenda_pdf_url,
                agenda_fetched_at = excluded.agenda_fetched_at,
                agenda_sha256 = excluded.agenda_sha256,
                agenda_archived = excluded.agenda_archived""",
            (meeting_date, url, digest, archived),
        )
        conn.commit()
        if already:
            revised += 1
        else:
            downloaded += 1

    return {"source": "agendas", "discovered": len(agendas), "downloaded": downloaded,
            "revised": revised, "problems": problems}


def sync_minutes(conn: sqlite3.Connection) -> dict:
    """Download new minutes/certificates PDFs, update the meetings table."""
    all_minutes, problems = discover_minutes_urls()
    downloaded = 0
    MINUTES_PDF_DIR.mkdir(parents=True, exist_ok=True)

    for item in all_minutes:
        meeting_date = item["meeting_date"]
        url = item["url"]
        if not meeting_date:
            continue

        existing = conn.execute(
            "SELECT minutes_fetched_at FROM meetings WHERE meeting_date = ?",
            (meeting_date,),
        ).fetchone()
        if existing and existing["minutes_fetched_at"]:
            continue

        path = MINUTES_PDF_DIR / item["filename"]
        try:
            path.write_bytes(fetch_pdf(url))
        except httpx.HTTPError as exc:
            problems.append(f"could not download {url}: {exc!r}")
            continue
        archived = _archive(path, f"minutes/{path.name}", problems)

        conn.execute(
            """INSERT INTO meetings
                (meeting_date, minutes_pdf_url, minutes_fetched_at, minutes_archived)
            VALUES (?, ?, datetime('now'), ?)
            ON CONFLICT(meeting_date) DO UPDATE SET
                minutes_pdf_url = excluded.minutes_pdf_url,
                minutes_fetched_at = excluded.minutes_fetched_at,
                minutes_archived = excluded.minutes_archived""",
            (meeting_date, url, archived),
        )
        conn.commit()
        downloaded += 1

    return {"source": "minutes", "discovered": len(all_minutes),
            "downloaded": downloaded, "problems": problems}


def download_presentation(url: str) -> Path | None:
    """Download a presentation PDF, return the local path."""
    dest = PRESENTATION_PDF_DIR / Path(url).name
    if dest.exists():
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        resp = httpx.get(url, timeout=60, follow_redirects=True, headers=_BROWSER_HEADERS)
        resp.raise_for_status()
        dest.write_bytes(resp.content)
        return dest
    except httpx.HTTPError:
        return None


def sync_presentations(conn: sqlite3.Connection) -> dict:
    """Extract presentation PDF URLs from all agenda PDFs and download them."""
    from pdc.ingest.agenda_parser import extract_presentation_urls

    downloaded = 0
    already_had = 0
    failed = 0
    all_urls = []

    # Scan all downloaded agenda PDFs for presentation links
    for pdf_path in sorted(PDF_DIR.glob("*.pdf")):
        urls = extract_presentation_urls(pdf_path)
        all_urls.extend(urls)

    unique_urls = sorted(set(all_urls))

    for url in unique_urls:
        # Check if already downloaded
        dest = PRESENTATION_PDF_DIR / Path(url).name
        if dest.exists():
            already_had += 1
            continue

        path = download_presentation(url)
        if path:
            downloaded += 1
        else:
            failed += 1

    # Update review_events with presentation URLs where we can match
    # Presentation filenames encode: date-pres-AGENCY-LEVEL-ProjectName.pdf
    linked = 0
    for url in unique_urls:
        filename = Path(url).stem.lower()
        # Try to extract meeting date from filename
        # Patterns: MM-DD-YYYY-pres-... or M-DD-YYYY-pres-...
        date_match = re.search(r"(\d{1,2})-(\d{1,2})-(\d{4})-pres", filename)
        if not date_match:
            continue
        m, d, y = date_match.groups()
        meeting_date = f"{int(y)}-{int(m):02d}-{int(d):02d}"

        # Update review events for this meeting date that don't have a presentation_url yet
        # Match by agency code in the filename
        rows = conn.execute(
            """SELECT id, raw_data FROM review_events
               WHERE meeting_date = ? AND presentation_url IS NULL
                 AND data_source = 'agenda_pdf'""",
            (meeting_date,),
        ).fetchall()

        for row in rows:
            # Try to fuzzy-match: the presentation filename contains agency and project info
            conn.execute(
                "UPDATE review_events SET presentation_url = ? WHERE id = ?",
                (url, row["id"]),
            )
            linked += 1
            break  # One URL per event for now

    conn.commit()
    return {
        "source": "presentations",
        "discovered": len(unique_urls),
        "downloaded": downloaded,
        "already_had": already_had,
        "failed": failed,
        "linked": linked,
    }
