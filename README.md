# Task Scheduler

> **Wiki rule:** any task added/changed/removed here must also update the
> stocks wiki — `stocks/docs/wiki/04-automation.md` (served at `/v3/wiki`).
> The wiki lives in the stocks repo; make the edit as a small stocks PR.

A standalone, config-driven task scheduler that runs scheduled jobs using cron expressions. Runs as its own Docker Compose service.

## Tasks

| Task | Schedule | Days | What it does |
|------|----------|------|-------------|
| `clear_il_watchlist` | 12:10 AM | Mon–Fri | Clears the **IL named** watchlist + tracker via tradingview-service API (`?list=il`). Was `clear_blue_watchlist` until 2026-08-24 — IL mentions moved off the blue *color* list because TradingView keeps one color per symbol, so a ticker appended to red/green/orange was silently evicted from blue. Kept at 12:10 (not 12:01) to avoid colliding with `backup_stocks`, which straddles midnight |
| `clear_ah_watchlist` | 12:55 PM | Mon–Fri | Clears the **AH named** watchlist (after hours) + tracker via tradingview-service API (`?list=ah`). Moved off the orange *color* list 2026-08-25 |
| `clear_pm_watchlist` | 11:00 PM | Sun–Thu | Clears the **PRE named** watchlist (pre-market) + tracker via tradingview-service API (`?list=pre`). Moved off the green *color* list 2026-08-25 |
| `clear_il_pl_watchlist` | 11:00 PM | Sun–Thu | Clears the **IL-PL named** watchlist (InvestorsLive key levels) + tracker via tradingview-service API (`?list=il-pl`). Was `clear_red_watchlist` until 2026-08-24 — moved off the red *color* list because TradingView keeps one color per symbol, so red and green/orange kept evicting each other |
| `rotate_today_watchlist` | 11:59 PM | Mon–Fri | Rotates Today's top 15 tickers to day-of-week watchlist |
| `refresh_exchange_map` | 4:30 AM | Mon–Fri | Refreshes `us_stock_exchanges.json` from NASDAQ FTP so newly listed tickers aren't silently dropped |
| `backup_teslamate` | 2:00 AM | Daily | pg_dump TeslaMate PostgreSQL → Google Drive |
| `backup_stocks` | 11:59 PM | Daily | mysqldump stocks MySQL → Google Drive |
| `tandem_authors` | 7:40 AM, 6:40 PM (+ up to 5 min random delay) | Daily | Posts anything new GodFather or ChrisL published on Tandem Trader to their own Slack channels (#godfather, #chrisl). Runs `stocks/backendv2/scripts/watchlists/tandem_authors.py` from the `/app/watchlists` mount; reads Tandem through the signed-in `tandem` profile in `~/scraper` (`host.docker.internal:8795`) and posts through slack-notifier (`host.docker.internal:4073`). Deliberately sparse so the account isn't flagged: two runs a day, at most 3 posts opened per person. Writes its own log to `watchlists/tandem_authors.log`, because this scheduler keeps only stderr when a run fails |
| `nate_alert_expiry` | 5:20 AM | Daily | Retires the TradingView alerts made from Nate's nightly scan once they are 3 months old (`POST host.docker.internal:3900/nate-scan/expire`). TradingView refuses a fixed expiry past ~2 months, so those alerts are open-ended and the 3-month date lives in `mcp-chat-server/trackers/nate_scan_registry.json`. Deletes only still-armed ones; fired ones are just marked. The same sweep runs at the start of every scan, so this is the backstop for weeks with no scan |
| `nate_triggered_check` | Every minute, 1:00 AM–4:59 PM | Mon–Fri | `POST host.docker.internal:3900/nate-scan/triggered/check`. Reads TradingView's alert list. When one of Nate's scan alerts has fired, it stops that ticker's other armed Nate alerts (one alert per ticker, the user's pick) and adds the ticker to the **Nate Triggered** watchlist. It is `quiet` (logged only on failure) because it runs about 960 times a day. `-m 25` stops a hung TradingView call from holding the scheduler into the next minute |
| `nate_triggered_check_5min` | Every 5 min | Daily | The same check around the clock, for the overnight session and weekends: 4 of the first 5 Nate alerts fired overnight. On weekdays it overlaps the every-minute check, and a second check in the same minute finds nothing new |
| `nate_triggered_clear` | 12:55 AM | Mon–Fri | Starts the **Nate Triggered** list over for the coming trading day, just before pre-market (the user's pick). Tickers that fired after 5 PM the trading day before stay on, because overnight hits are for the coming day. The service skips market holidays, so Friday's list stays up through the weekend. It is listed after the checks so the 12:55 check runs first |

All times are Pacific (America/Los_Angeles).

Tasks run **one at a time**: while one runs, a task due in that minute is skipped, not queued. Keep a long
task's timeout short of the next task's slot (for example, `tandem_authors` at 6:40 PM has a 900s timeout so it
always ends before Nate's 7:00 PM scan check).

`"quiet": true` on a command task logs it only when it fails. Use it for
every-minute polls: otherwise each run adds three lines to a log that is never rotated.

Watchlist tasks use `curl -f` so an HTTP error exits non-zero and is recorded as a
failure — without it a 500 from tradingview-service was logged as success.

## Quick Start

```bash
docker compose up -d --build
docker logs -f task-scheduler
```

## Configuration

Tasks are defined in `tasks.json`. Two scheduling formats supported:

**Cron (preferred):**
```json
{
    "name": "my_task",
    "description": "What this task does",
    "schedule": "*/10 6-13 * * 1-5",
    "type": "command",
    "command": ["python3", "script.py"],
    "timeout": 120
}
```

**Legacy (backward compatible):**
```json
{
    "name": "my_task",
    "hour": 1,
    "minute": 0,
    "days": "daily",
    "command": ["python3", "script.py"],
    "timeout": 120
}
```

### Task Types

- **`command`** — runs a subprocess (default)
- **`http`** — makes an HTTP request to a URL

### HTTP Task Example

```json
{
    "name": "trigger_api",
    "schedule": "0 5 * * 1-5",
    "type": "http",
    "http": {
        "method": "POST",
        "url": "http://service:8500/endpoint",
        "body": {"key": "value"},
        "headers": {"Content-Type": "application/json"},
        "expected_status": [200]
    },
    "timeout": 120
}
```

## Architecture

```
task-scheduler
├── scheduler.py          # Main scheduler loop (polls every 30s, Pacific timezone)
├── backup.py             # Database backup script (pg_dump/mysqldump → Google Drive)
├── tasks.json            # Task definitions (mounted as volume for hot config)
├── docker-compose.yml    # Standalone Docker Compose service
├── Dockerfile            # Python 3.11 + curl + pg_dump + mysqldump
├── requirements.txt      # croniter, pytz, requests, google-api-python-client
└── test_scheduler.py     # 73 tests
```

## Dependencies

The container includes:
- **curl** — for TradingView API calls (watchlist scripts)
- **postgresql-client** — pg_dump for TeslaMate backups
- **default-mysql-client** — mysqldump for stocks backups
- **Google API Python client** — Google Drive uploads

## Volumes

| Mount | Purpose |
|-------|---------|
| `tasks.json` | Task config (read-only, edit without rebuild) |
| `/app/scripts` | mcp-chat-server scripts |
| `/app/watchlists` | `stocks/backendv2/scripts/watchlists` (tandem_authors.py, its seen-posts state and log) |
| `/var/log` | Scheduler logs |
| `credentials.json` | Google Drive OAuth credentials |
| `teslamate_token.json` | TeslaMate Google Drive token |
| `stocks_token.json` | Stocks Google Drive token |

## Environment

Loaded from `/home/sarvesh/backups/.env`:

| Variable | Purpose |
|----------|---------|
| `PG_HOST`, `PG_PORT`, `PG_USER`, `PG_PASSWORD`, `PG_DATABASE` | TeslaMate PostgreSQL |
| `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER`, `MYSQL_PASSWORD`, `MYSQL_DATABASE` | Stocks MySQL |
| `TESLAMATE_DRIVE_FOLDER_ID` | Google Drive folder for TeslaMate backups |
| `STOCKS_DRIVE_FOLDER_ID` | Google Drive folder for stocks backups |

## Tests

```bash
python3 -m pytest test_scheduler.py -v
```

## Adding a New Task

1. Edit `tasks.json` — add a new task entry
2. Restart: `docker compose restart task-scheduler`

No rebuild needed since `tasks.json` is mounted as a volume. A new **volume** in `docker-compose.yml` needs
`docker compose up -d` instead, because a restart keeps the old mounts.

## Backup Script

`backup.py` supports running individual jobs:

```bash
# Run specific backup
python3 backup.py --job stocks
python3 backup.py --job teslamate

# Run all backups
python3 backup.py
```
