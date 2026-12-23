# Railway setup

Three services run from this repository, plus the Postgres database.

| Service | Start command | Cron schedule (UTC) | Restart policy |
|---|---|---|---|
| web | `railway.toml`, or `Procfile` once that is retired | none | Always |
| agenda-check | `python -m pdc.agenda_check` | `0 13-23/2 * * 1-5` | Never |
| weekly-sync | `python -m pdc.sync_runner` | `0 14 * * 3` | Never |

Railway stops reading `railway.toml` on 2027-01-01, and services created now
can't use such files at all
([Railway docs](https://docs.railway.com/config-as-code)). So set the two cron
services up in the dashboard, and copy the web service's healthcheck path
(`/healthz`, timeout 120) and restart policy (Always) into its settings.

## Before the first scheduled run

Take a manual backup: Postgres service, Backups tab.

## Creating a cron service

1. In the project, create a service from the GitHub repo `tfine/pdc-tracker`,
   and name it `agenda-check`.
2. In its Settings, set the start command, cron schedule and restart policy
   from the table. Don't give it a public domain or a healthcheck.
3. In its Variables, add `DATABASE_URL` as a reference to the Postgres
   service's `DATABASE_URL`. The job refuses to run without it.
4. Repeat for `weekly-sync`.

Optional variables for both cron services:

- `DO_SPACES_KEY`, `DO_SPACES_SECRET`: archive each new PDF, including every
  version of a revised agenda. Without them the site links to the city's copy.
- `PDC_SEND_ALERTS=1` and `RESEND_API_KEY`: email subscribers. Off by default;
  switch it on only after the first runs have caught up.

## Checking it works

A run that hits a problem exits with an error, so Railway marks it failed; the
reason is in its log and in the `sync_log` table. The home page shows the date
the city's agendas were last checked successfully.

## Tests

    pip install -e '.[dev]' && pytest

Set `TEST_DATABASE_URL` to a throwaway PostgreSQL database to test against what
production uses. Its tables are dropped.
