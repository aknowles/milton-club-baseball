# MDB Knights Baseball - iCal Subscriptions

Automated calendar subscriptions for MDB Knights Perfect Game baseball schedules, with push notifications and practice management.

## How It Works

1. **GitHub Actions** runs on a seasonal schedule: four times daily March–June (6 AM, 11 AM, 4 PM, 10 PM ET), once daily in July–August, and Mon/Wed/Fri mornings September–February. Approved issues and pushes to `config.json` trigger a run immediately
2. **Scraper** fetches team schedules from [Perfect Game](https://www.perfectgame.org)
3. **Calendar files** (per-team `.ics` in `calendars/`) are generated and committed
4. **GitHub Pages** serves the calendar for subscription
5. **ntfy.sh** sends push notifications when schedule changes are detected
6. **Practices** from `config.json` are merged into team calendars

## Subscribe

Visit the [calendar page](https://aknowles.github.io/milton-club-baseball) for per-team subscription links.

### Setup by Platform

- **Google Calendar:** On calendar.google.com: Other calendars (+) → From URL → paste URL
- **Android:** Subscribe through Google Calendar on the web (the app can't add a calendar by URL); it then syncs to the phone
- **Apple Calendar (Mac):** File → New Calendar Subscription → paste URL
- **iPhone/iPad:** Tap "Subscribe" button on the calendar page
- **Outlook:** Add calendar → Subscribe from web

### How Quickly Changes Reach a Calendar App

The page is rebuilt on every run, but each calendar app re-downloads the feed on its own timetable, which this project can't control:

| App | Refresh | Force a refresh |
|-----|---------|-----------------|
| iPhone/iPad Calendar | Per Settings → Apps → Calendar → Calendar Accounts → Fetch New Data | Calendar → Calendars → pull down |
| Mac Calendar | Per-calendar Auto-refresh (Get Info), down to 5 minutes | View → Refresh Calendars |
| Google Calendar | Roughly every 12–24 hours, sometimes longer | Not possible |
| Outlook.com / new Outlook / mobile | Server-side, hours to more than a day | Not possible |
| Classic Outlook (Windows) | On Send/Receive | F9 |

"Download .ics" is a one-time import that never updates. For same-day changes, families should rely on push notifications and the page itself. The page's FAQ (generated in `scraper.py`) explains this for families.

## Push Notifications (ntfy.sh)

Each team has an `ntfy_topic` in `config.json`. When the scraper detects schedule changes (new games, removed games, time/location changes), it sends a notification to `https://ntfy.sh/{topic}`.

To receive notifications:
1. Install the [ntfy app](https://ntfy.sh/) on your phone
2. Subscribe to your team's topic (e.g. `mdb-knights-11u-gold`)

## Teams

The current teams, their calendar links and ntfy topics are listed on the [calendar page](https://aknowles.github.io/milton-club-baseball). Each season's teams are separate entries, so families subscribe again each season.

Teams are configured in `config.json`. To add a team, add an entry with the Perfect Game team page URL, team name, year, and ntfy topic.

## Practices

Practices are managed via the `practices` block in `config.json`. Each team supports:

- **`adhoc`**: One-off practice entries with date, time, duration, location, and optional title
- **`modifications`**: Cancel or reschedule a specific practice date
- **`blackout_dates`**: Dates where no practices occur

### Importing Practices from a Google Sheet

`practice_sheets` in `config.json` pulls a weekly practice grid from a Google Sheet published with **File → Share → Publish to web** (the `pubhtml` link). The sheet is re-read on every run, so edits to it flow into the calendars automatically.

```json
"practice_sheets": [
  {
    "url": "https://docs.google.com/spreadsheets/d/e/<id>/pubhtml",
    "title": "Winter Workout",
    "duration_minutes": 60,
    "location": "Matt Duffy Baseball Academy, ...",
    "teams": {
      "mdb-knights-12u-blue-2027": ["12U Blue", "12U"]
    }
  }
]
```

- The sheet is a repeating block per week: a `Week N (November 30 – December 6, 2026)` banner, a header row of `Time | Monday | … | Weekend Time | Saturday | Sunday`, then one row per time slot.
- `teams` maps each team id to the cell labels that mean "this team practises" — its own label plus any shared age-group label. Labels not mapped to any team are listed in the run log.
- `modifications` and `blackout_dates` in the `practices` block apply to sheet practices too, so the Cancel/Modify Practice issue templates work on them.
- If the sheet can't be read, the last successfully parsed copy (published as `calendars/practice_sheet_cache.json`) is reused.

### Adding/Modifying Practices via GitHub Issues

Use the issue templates to request practice changes without editing `config.json` directly:

1. Go to **Issues → New Issue**
2. Choose a template: **Add Practice**, **Cancel Practice**, or **Modify Practice**
3. Fill in the form and submit
4. A repo admin comments `/approve` on the issue
5. The workflow validates the request, updates `config.json` and closes the issue

Only the repo owner and collaborators can approve; `/approve` from anyone else is ignored. Dates, times and names are validated before anything is written, and a request that can't be applied gets a comment explaining where to look.

### Practice Config Example

```json
{
  "practices": {
    "mdb-knights-11u-gold": {
      "adhoc": [
        {
          "date": "2026-04-15",
          "time": "5:30 PM",
          "duration_minutes": 90,
          "location": "Cunningham Park Field 2",
          "title": "Hitting Session"
        }
      ],
      "modifications": [
        {
          "date": "2026-04-15",
          "action": "cancel"
        }
      ],
      "blackout_dates": ["2026-07-04"]
    }
  }
}
```

## Notices

Add notices to `config.json` to append messages to calendar event descriptions within a date range:

```json
{
  "notices": [
    {
      "message": "⚠️ Field may be wet — check GroupMe before leaving.",
      "applies_from": "2026-04-01",
      "applies_to": "2026-04-15"
    }
  ]
}
```

Active notices are appended to the DESCRIPTION field of any calendar event falling within the date range.

## Snacks Signup

Track which families are bringing snacks to game days via the `snacks` block in `config.json`. Each team has an array of date/family entries:

```json
{
  "snacks": {
    "mdb-knights-11u-gold": [
      {
        "date": "2026-04-12",
        "families": ["Smith", "Johnson"]
      }
    ]
  }
}
```

When families are signed up for a game date:
- The calendar event description includes a `Snacks: Smith, Johnson` line
- The index page shows a snack tag next to the game (first game of the day for doubleheaders)

## Workflow Failure Notifications

The workflow automatically creates a GitHub issue with the `workflow-failure` label when it fails.

## Configuration

Edit `config.json` to add or modify teams, practices, notices, and snacks:

```json
{
  "teams": [
    {
      "id": "mdb-knights-12u-gold-2027",
      "team_name": "MDB Knights 12U Gold",
      "coach": "Maguire",
      "year": 2027,
      "url": "https://www.perfectgame.org/PGBA/Team/default.aspx?...",
      "ntfy_topic": "mdb-knights-12u-gold-2027"
    }
  ],
  "base_url": "https://aknowles.github.io/milton-club-baseball",
  "timezone": "US/Eastern",
  "practices": { ... },
  "notices": [ ... ],
  "snacks": { ... }
}
```

### Teams, Names and Seasons

Each team has three separate things:

- **`id`** — the stable key. It names the calendar file (`calendars/<id>.ics`) and keys every per-team block in `config.json` (`practices`, `snacks`, `game_overrides`, `game_results`, `practice_sheets[].teams`). Don't change it once families have subscribed.
- **`team_name`** — the display name. Change it whenever you like (e.g. from a coach's name to the official Gold/Blue name); nothing else needs to move.
- **`coach`** — optional coach surname(s), shown beside the name on the page, in the calendar name and in issue forms (`MDB Knights 12U Gold – Coach Maguire`). A team whose official name isn't known yet can be just `MDB Knights 11U` plus a coach.
- **`year`** — the season. A new season's teams are new entries with new ids, so they never write onto last year's feeds, and two seasons can share a `team_name`.

`url` is optional: a team without one is practices-only until Perfect Game lists it. `ntfy_topic` is what families subscribe to, so treat it like the id.

Issue forms show teams as `Name – Coach X (year)`; the processors resolve that (or an id, or a bare name, which picks the newest season) back to the id. After adding, renaming or removing a team, run `python sync_issue_templates.py` to regenerate the Team dropdowns.

## Local Development

```bash
pip install -r requirements-dev.txt
python scraper.py   # scrape and build index.html + calendars/
pytest              # run the tests
ruff check .        # lint
```

Dependencies are pinned to exact versions; Dependabot opens a weekly PR for new releases of the Python packages and the GitHub Actions (which are pinned to commit SHAs). CI runs the linter, the tests and `pip-audit` on every pull request.

## File Structure

```
.github/workflows/update-calendar.yml       # Main scraper + deploy workflow
.github/workflows/process-*.yml             # Apply approved issues to config.json
.github/workflows/ci.yml                    # Lint, tests and dependency audit
.github/dependabot.yml                      # Weekly dependency update PRs
.github/ISSUE_TEMPLATE/                      # Issue templates for practice changes
scraper.py                                   # Schedule scraper + calendar generator
process_practice_issue.py                    # Applies practice add/cancel/modify issues
process_game_status_issue.py                 # Applies postponed/cancelled issues
process_snacks_issue.py                      # Applies snack signup and swap issues
issue_utils.py                               # Issue-form parsing and input validation
ntfy.py                                      # ntfy.sh push notifications
teams.py                                     # Team id / label helpers shared by all scripts
sync_issue_templates.py                      # Regenerates issue-form Team dropdowns from config
config.json                                  # Team, practice, notice, and snacks configuration
calendars/                                   # Generated per-team .ics files
calendars/snapshot.json                      # Change detection snapshot (auto-managed)
index.html                                   # Generated GitHub Pages site
requirements.txt                             # Python dependencies (pinned)
requirements-dev.txt                         # Test and lint tools
tests/                                       # pytest suite
```
