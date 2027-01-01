# Changelog

## [Unreleased]

### Added

- **Using spare solar power** (Solar tab, needs a meter at the grid connection): the typical surplus by month and hour from your own measurements, the best three hours of each month, and an estimate of how much more you would use yourself and save if the consumers you mark ran in the surplus of the same day. No forecast, weather or price service. The marks are kept in the data folder (`shiftable.json`).

## 17.22.0

### Security

- **No tokens, keys or passwords in the log.** Error messages of failed requests contained the full address and with it the key (notification bot, weather, ENTSO-E, EIA, webhook); a failed request to a page opened with `?t=<token>` put the access token into the access log. They now read `***` in the console, the log file and the log tab, and in the error text of the test buttons in the settings.
- **Home Assistant add-on:** the start log listed the options and the finished configuration and hid only fields named `password`; tokens and API keys were readable. It now states only which of them are set. Old add-on logs still contain them: renew the keys if anybody else could read those logs.
- **`config.json` is readable by its owner only.** Existing files are corrected at the start and on every save; stricter permissions and the owner of the file stay as they are. A program that reads the file under another user name no longer can.
- The key file of the login session gets its permissions again after it is in place: some network shares ignore them when a file is created.

### Fixed

- **A finished period no longer contains the first hour of the next one.** "Last month" on the Costs tab (grid purchase, feed-in, battery), every month of the year in review, the comparison with the previous month and year, and tenant bills counted the hour after midnight of the following day as well. The difference was one hour per period; the savings were not affected.
- **CO₂ of "last month" in January, and of a week that began in the old year:** the devices' share on the Costs tab was charged as if everything had come from the grid, ignoring solar and battery.
- Shortly after midnight on the first of a month, the month comparison treated the hour just begun as a finished one.

## 17.21.0

### Security

- **The access token now protects the app from the moment it is saved.** Setting, changing or removing it in Settings > Web server took effect only after a restart. It now applies at once to every session and every key: whoever changes the token stays signed in, everyone else has to sign in again. Affects 16.2.0 to 17.20.1. If you set or changed the token and have not restarted since, update or restart.
- **Login cookie.** It is signed with a random key made once per installation (`data/runtime/session_secret`, readable by the owner only; `SEA_SESSION_SECRET` overrides it) and no longer contains the token. `HttpOnly`, `SameSite=Lax`, and `Secure` when the page is opened over HTTPS, also behind a proxy. Everyone has to sign in once after this update.
- Every address asks for the login unless it is on a short, tested list; the charge-log key opens `/api/v1/ev/` only; the page after the login is always one of the app's own.

### Added

- The API accepts the access token as `Authorization: Bearer ...`, as the README and the OpenAPI description already said.

### Changed

- The login page follows the app language (all nine) and has larger fields. An open page goes to the login when the token was changed elsewhere, instead of standing still.
- An access token made of blanks only is refused with a message.
- README and settings now say that the widget (`/w`, `/widget.js`, `/api/widget`) and `/metrics` can be read without a login.
- The container health check uses an address that needs no login, so a container with an access token no longer counts as unhealthy.

### Fixed

- **Settings saved at the same moment no longer overwrite each other**, and the config file is replaced in one step, so an interrupted save cannot leave half a file. Content that cannot be loaded is rejected before it is written.
- Reading the settings no longer writes a temporary copy of the configuration to the system's temp folder.
- **Advisor in the app language.** Titles, texts, numbers and the summary of the optional language model follow the language of the app (all nine) instead of being English.
- **Advisor: the standby tip appears.** Its call failed unseen, so the tip never came. It counts each meter once, never the grid or PV meter, and calculates with the price incl. VAT.
- **Goals: no goal from a half-recorded week or month.** The automatic goal is made only of periods measured in full, by the rule of the month card. Without one the page says so instead of showing an invented 100 or 300 kWh.
- **Goals: "on track" instead of "goal reached".** A running week or month is compared with the part of the goal that is due by now; the saved kWh and euros follow the same rule. On a Monday morning the whole week used to count as saved.
- **Goals count each meter once.** With a grid meter its reading was added to the circuits behind it. The first hour of the next period is no longer counted.
- **Goals, 30-day chart:** the name of the target line was cut off after two letters; it now stands on the chart with its kWh.
- **Badges:** "10 % less than last week" compares the same stretch of both weeks; the quiet-night and peak badges need measured data.

## 17.20.1

### Fixed

- **PDF reports and advisor: no comparison against a half-recorded period.** The daily and monthly report (PDF, text and e-mail) and the advisor's "consumption rising/falling" tip now use the same rule as the month card: an earlier period, and any amount derived from it, is only shown when both periods hold at least 90 % of each other's measured hours, per meter as well as for the house. The PDF names the periods it cannot compare with; the advisor stays silent. The advisor now counts the same consumers as the Costs tab, so sub-meters are no longer counted twice. The 7-day chart leaves out days without any measurement instead of drawing 0 kWh.
- **Reports counted one hour too many.** A day or month also included the first hour of the following one.
- **Monthly report, "Day by day" chart** drew the day numbers instead of the kWh of each day.
- **Month card:** without an earlier figure a cell shows one dash, not two.
- **E-mail report layout:** headings, labels and chart captions follow the app language (all nine), and long values fit their boxes.

## 17.20.0

### Added

- **Device sheet.** Tap a device in the base-load list (Standby tab) to open one page with its consumption today, over the last 7 days and for the year so far, each with its cost at the set tariff and the change against the same stretch of the previous year (only when both stretches are measured to a comparable extent), a month-by-month table that adds up to the year, and its standby share (hours below 10 W and the energy of exactly those hours). Built from the stored hourly figures the Costs tab uses; a period without measurements shows a dash, never a made-up zero. Links back to the base-load list and the year in review. New endpoint `/api/device_sheet?key=`. All nine languages.

### Fixed

- **Month card and year review: no comparison against a half-recorded period.** Where the recording began partway through the previous month or year, its partial sum was set against the full current one and produced large false increases. An earlier period and its change are now shown only when both periods hold at least 90 % of each other's measured hours; otherwise a dash, and the year review says there is not enough data.

## 17.19.2

### Fixed

- Phone layout follow-ups: short words in scheduler sentences stay with the next word, the billing-mode select shows a short label with the explanation below it, device action buttons in settings have equal height, and long paragraphs wrap at a readable width. The billing-mode explanation starts with a capital letter, the CO2 average label keeps "g/kWh" together, and the closing default value of the EV settle-time hint no longer stands alone on a line.
- **Phone layout pass (WebKit 390):** the Plots header buttons and the raw-data switch reach 44 px tap size, the battery cycle table fits the card without a cut-off column, long select texts (calibration, billing mode) are cut with an ellipsis instead of overflowing, and the CO2 stat labels no longer leave a three-character last line.

## 17.19.1

### Changed

- Example addresses in placeholders, hints and the widget script now use the reserved documentation range `192.0.2.50` instead of a private-network address. No behaviour change.

## 17.19.0

### Added

- **Costs tab: take the year with you.** The year review card has two buttons, "Download CSV" and "Download Excel", for the chosen year: consumption (kWh) and cost per month and meter, a whole-house row per month taken from the same figures as the card, and a year total per meter. The app stores interval energy, not the meter's own counter, so the start and end columns are running sums since 1 January, not meter readings. A month or meter without measurements is left out, never filled with zero. Spreadsheet-safe (names cannot run as formulas); CSV with byte-order mark, semicolon and decimal comma in the Latin-script languages other than English and in Russian. New endpoint `/api/year_export?year=&fmt=csv|xlsx`. All nine languages.

## 17.18.0

### Added

- **Standby tab: base-load finder.** A card at the top shows the typical night base load (median of the hourly average power between 02:00 and 05:00 local time over the last 30 days), the change against the previous month, the yearly energy and cost at that level, the course over the last twelve months and the devices that keep drawing more than 5 W at night. Nights with a missing hour are skipped, never counted as zero; the house figure uses the same consumers as the Costs tab. Reads stored hourly aggregates only. New endpoint `/api/baseload`, cached for ten minutes. All nine languages.

## 17.17.0

### Added

- **Costs tab: year in review.** A calm card below the month comparison shows the year's consumption, cost, generation, self-sufficiency and CO2, the highest day and hour, a month-by-month list, the five biggest consumers and the comparison with the previous year. The year can be picked (current and the three before); a running year ends at the current hour and is compared with the previous year over the same stretch. The months are summed from the same figures as the month card, so they always add up; a year or month without measurements shows a dash, never a made-up zero. New endpoint `/api/year_review?year=`, cached for ten minutes. All nine languages.

## 17.16.0

### Added

- **Costs tab: this month against the previous month and the same month last year.** One card compares consumption, generation, cost, self-sufficiency and CO2, with arrows and percent (points for self-sufficiency). Every month is cut at the same day and hour, so a half month is never set against a whole one. A figure the installation cannot measure is left out, and a month without a base shows a dash instead of a percent. All nine languages.

## 17.15.2

### Fixed

- **Metric card rows no longer end on a lone half row on wide screens.** Card groups with 7 or 11 cards (for example the records and economics card of the solar view) now end on a double-width card, 10 cards use five columns, and 1 or 2 cards share the full width.

## 17.15.1

### Fixed

- **The charge link no longer reports a charge whose start is not yet in the stored data.** With a long auto-sync interval and a short live memory, the stored samples can end hours before the live memory begins. A charge that started inside that hole was seen only from the first live point on and was reported as a finished, shorter and smaller charge. `ev_sessions` now detects the hole (wider than the maximum gap setting) and flags sessions and groups that start at its far edge with `head_unknown`, plus a `coverage_gap` field (`from_ts`, `to_ts`); the EV log may ignore both. `/api/v1/ev/charges` holds such a charge back, counts it in `pending_settle` and in the new `pending_head_unknown`, and offers it once the next sync has filled the hole.
- **A held-back charge is never hidden for good.** If the hole does not fill (sync failing or switched off, device really offline), the charge is handed out one day after it ended, marked `incomplete: true` (its duration and energy are then a minimum). The limit is reported as `head_hold_max_s`.

## 17.15.0

### Added

- **Wallbox charges as a CSV file (for the accountant).** The EV log tab has an "Export as CSV" row with two buttons, "Per charge" and "Per day", for the period selected in the filter bar (month, previous month, 3/6 months, week or a custom range). Columns: date, start, end, charges, kWh, cost, solar kWh, solar share, battery kWh, grid kWh, and a sum row. The file is built from the same charges the tab lists (one definition of a charge, its price and its source split), so the sum row equals the figures in the overview; charges whose energy source was not measured are priced at the flat tariff and leave the solar cells empty. A charge counts on the day it began. UTF-8 with byte-order mark for spreadsheet programs; semicolon and decimal comma in the Latin-script and Russian languages other than English, comma and point in English; date format follows the language. New endpoint `/api/ev_export.csv?per=session|day` (same period parameters as `/api/ev_sessions`). Texts in all nine languages.

### Fixed

- The CSV download sent its character set twice in the content type header; it is now sent once. The API tour of the end-to-end checks treats the CSV download like the PDF one (a file, not JSON).

## 17.14.1

### Fixed

- **A figure and its unit never part at a line break.** On narrow cards (Costs tab, "Dyn. tariff" forecast such as `148,49 €`) the unit could wrap alone into a second line and make one card taller than its neighbour. The space between number and unit is now a narrow no-break space everywhere it is built in the page scripts (cards, sub-lines, the energy-flow labels, the "grid-free days" hint), and a metric value that would still be wider than its card shrinks, together with all values of the same row of cards, down to a readable minimum, so the cards of a row keep one height. Works for long numbers (`1.148,49 €`) and wide unit names (Russian `кВт·ч`).
- **Spot market heading shows one symbol.** The title carried the bolt twice (once from the text, once from the heading); all nine languages now show exactly one.
- **The fixed-price label in the spot price chart is readable.** It sat on top of the bars; it is now drawn after the bars on a small filled pill with a border, in light and dark mode.
- **English Solar cards no longer show a raw escape.** The labels "CO₂ embodied / grid / saved" on the Solar tab were stored with a doubled backslash and appeared as `CO\U2082` in English.

### Tests

- New checks for the no-break unit joint, the row-wide fitting of values, the single heading symbol and the label pill.

## 17.14.0

### Added

- **Install as an app (iPhone, iPad, Android, desktop Chromium).** The dashboard now has a web app manifest (`/manifest.webmanifest`, standalone display), a small pass-through service worker (`/sw.js`, never caches live data) and a proper app icon. A quiet "Install as app" link sits at the end of the Live tab (and at the end of the other pages): on Android and desktop Chromium it triggers the browser's own install prompt; on iPhone/iPad, where Apple offers no install API, it opens a short guide (Share, Add to Home Screen, Add; the Share button is at the top on iPad). The link is hidden once the page runs as an app, and "x" hides it for good. Texts in all nine languages. Android over plain http (not a secure context) gets the same guide, because the browser cannot offer the prompt there; installing as a full app needs HTTPS.
- **New app icon** (measuring ring with a bolt, no text): one source SVG, PNG 192/512, a maskable 512 with a safe zone, `apple-touch-icon` 180, favicons 16/32 and `favicon.ico`, served under `/app-icons/` and the usual root paths. iOS gets `apple-mobile-web-app-*` meta tags so the installed page opens without browser bars. The widget page keeps its own manifest and gains the PNG icons.
- The manifest, icons and service worker are public (no login needed to fetch them); login, updater and data handling are unchanged.

## 17.13.1

### Fixed

- **One definition of "savings" for the Costs and Solar tabs.** The energy balance on the Costs tab priced all PV kept on site as saved money, including the PV that went into the battery, while the Solar tab counted only what actually served the house (PV used directly plus battery discharge). On the same day the two tabs could show, for example, 2.11 € against 0.71 €. There is now one rule, computed in one place (`energy_balance.solar_savings`) and read by the Costs balance, the Solar tab, its yearly benefit and the 7-day solar outlook: **savings = (PV used directly + battery discharge) × electricity price**. Energy put into the battery counts once, when it is discharged and replaces grid power, not already when it is charged; conversion losses are therefore no longer booked as savings. The Costs row is now called "Savings" (the same term as on the Solar tab, in all nine languages) and a short note under the table states the rule. Both tabs also take the price from the same resolver (dated tariff schedule included).
- **What this changes in figures:** on an installation with a battery the Costs "savings" row and the "total savings" become smaller by the PV charged into the battery that was not yet discharged in the period (and by the battery losses); figures without a battery do not change. Nothing is stored: the Costs and Solar tabs compute from the measured data on every request, so earlier periods show the corrected figure as well; the PDF and e-mail reports carry no savings figure and are unaffected. The kWh row "Self-consumption" (production minus feed-in, the basis of the self-consumption rate) is unchanged. API: the balance carries `savings_eur`, `served_kwh` and `pv_direct_kwh`; `self_consumption_savings_eur` remains as an alias with the same value.
- **Legacy `/api/sankey` no longer computes on its own.** The endpoint (not used by the Energy Flow tab, only by the overview's "PV now" card and API readers) ran its own flow arithmetic: a device named like the house node produced a House→House self-loop, and the battery figures differed from `/api/energy_flow`. It now returns the energy-flow result in its old field names, so both endpoints always agree; nodes are identified by role and device key, so a self-loop is impossible. New fields `battery_charge_kwh`, `battery_discharge_kwh`; the `raw=1` gross view is gone (the flow always follows the wiring).

## 17.13.0

### Changed

- **Numbers, dates and times now follow the language of the page.** Every figure on the dashboard, the plots, the control page, the settings, the setup wizard and the widget was written with `toFixed` (always a dot) and, for dates and clocks, with the browser's language or a fixed 24-hour pattern. One small script (`static/numfmt.js`, injected first into every page) now formats through `Intl` with the app language: `6.151,24` in German, `6,151.24` in English, `6 151,24` in French, Russian and Czech, with the same digits and rounding as before (only the separators change, so a total still equals the sum of its parts). Units are joined to the number with a narrow no-break space (`6,15 kWh`, `12,3 ct/kWh`, `35 %`), so a value and its unit never part at a line break.
- **Dates and clock times in the language's own format:** `15.12.2026` / `12/15/2026` / `15/12/2026`, 24 h or `2:05 PM` as the language writes it; calendar days that the server sends as `2026-12-15` (best day, peak day, solar range, heatmap tooltips, tariff start) and hours as `07:00` are converted too. Plotly axes use the language's decimal and thousands separators and date pattern.
- Technical values (SVG geometry, CSS widths, colours, input values, API parameters) keep the plain dot on purpose.

### Added

- `tests/test_numfmt.py`: the helper in all nine languages (separators, grouping, same digits as `toFixed`, dates, clocks), the real dashboard script in node, and a guard that no display `toFixed` or language-less `toLocale*String()` comes back.

## 17.12.11

### Fixed

- **Long German/Russian labels no longer break mid-word on phones.** Key-figure labels (for example "Self-consumption rate") and the first column of the energy-balance table now carry soft hyphens (German) and wrap at word boundaries instead of splitting inside a word.
- **Heatmap card "Daily avg" (German)** read "Ø TAGES-Ø" (double symbol); it now reads "Tagesschnitt".

## 17.12.10

### Changed

- **Tailscale in the container image raised from 1.102.4 to 1.106.5** (pinned build argument, no change to the app itself).

## 17.12.9

### Changed

- **Fresh base image on every build.** The Dockerfile upgrades the operating-system packages of the Python base image (`BASE_REFRESH` build argument, set to the build date by the image workflow), so a rebuild no longer ships an old cached base layer. No change to the app itself.

## 17.12.8

### Fixed

- **No lone card in the last row (phone and wide):** a live re-check of the older review findings on 17.12.7 found the table heads, raw identifiers, tap targets and the duplicate-card report already gone, and five remaining half-rows. On a phone the odd last card of the weather, NILM and metric rows now spans the full width whatever its class; on wide screens the column count follows the card count (3, 5, 6 and 9 cards no longer leave one card alone in the last row, e.g. the EV log overview and the weather zone cards), and the NILM pattern grid lets a lone last pattern span the row.
- **Control page:** the Jobs card now sits next to the Plots card instead of alone in a half-empty last row, and on a phone fields, selects and buttons are exactly 44 px high (border-box) so a row of input and button ends on one edge; the three header links are pill-shaped instead of near-circular.

## 17.12.7

### Security

- **Standard security headers:** every answer of the web dashboard now carries `X-Content-Type-Options: nosniff`, `X-Frame-Options: SAMEORIGIN`, `Referrer-Policy: same-origin` and a baseline Content-Security-Policy (`frame-ancestors 'self'; base-uri 'self'; object-src 'none'; form-action 'self'`). The Plots tab is a same-origin frame, so own-origin framing stays allowed, and behind Home Assistant ingress no frame restriction is sent. Scripts and styles are not restricted yet, so inline scripts and plots keep working.

## 17.12.6

### Fixed

- **Long device names in the PDF reports:** the device table cut names at a fixed 22 characters, which ran into the kWh column in wide scripts (Cyrillic, capitals), and the per-device hourly profile drew the full name over the neighbouring column and past the page edge. Both now shorten by measured width with an ellipsis. The report font also falls back to the system DejaVu Sans when matplotlib is missing, so Cyrillic never renders blank. Covered by `test_langer_geraetename_bleibt_im_satzspiegel` (daily/monthly, de/en/ru).

## 17.12.5

### Added

- **Contrast audit (WCAG AA) for every dashboard pane in light and dark:** `tests/e2e/contrast_audit.py` measures the computed text colour (with alpha and ancestor opacity) against the effective background, flags text under 4.5:1 (large text 3:1) and lists the focus ring of the first focusable control per pane; elements on gradients are reported as unmeasured instead of guessed. The ratio helper is pinned by `tests/test_contrast_ratio.py`.

### Changed

- **Faster tabs on a phone, same numbers:** the Plots tab was the slowest one (76 s to the first chart in WebKit at 390 px with the server on one low-priority core; 5.7 MB over the wire). `plotly.min.js` (4.7 MB) is now compressed once at start (1.4 MB), cached by the browser for a day and revalidated with an ETag (304) instead of being re-read and sent in full on every open; the same chart query asked again within 20 s (reload, second chart, double tap) is answered from memory when the first answer was slow. Every text answer of 1.4 kB or more (JSON, HTML) is gzipped when the browser accepts it, which cuts Sankey, CO₂, Solar and Plots answers to about a third; decoded content is byte-identical (`tests/test_response_compression.py`). After: Plots 21 s, 1.7 MB. Measured by the new `tests/e2e/pane_load_bench.py` (per-pane time and bytes, median of runs) and `tests/e2e/api_load_bench.py` (server side).

### Fixed

- **Text contrast in both themes:** the first full audit found 50 failing text/background pairs in the light theme and 26 in the dark theme (green, amber and red status figures at 2.9–3.7:1, badges, white-on-orange and white-on-accent buttons, muted helper text). The light accents (sapphire, sky, teal, green, yellow, peach, red) and the muted text colour were stepped down to hold 4.5:1 on the tile ground, badge tints were darkened, the dark filter/save buttons now use dark ink on the pale accent, the CO₂ colour scale is darkened on the light card, and the runtime colour guard now enforces 4.5:1 for running text (it let 2.6–3:1 pass) and falls back to plain black or white on a coloured pill. A re-audit of twelve panes dropped from 76 to 11 failing pairs; the rest are near-misses (4.0–4.5:1) on tinted badges. Locked achievement cards are no longer dimmed as a whole (the text was 2.3:1); only their icon is.

## 17.12.4

### Added

- **Migration probe and downgrade guard for the database:** `tests/test_migration_probe.py` builds a database (two devices, four months), a settings file and a device-learner file with the code of the newest patch of each of the last three minor versions (17.10, 17.11, 17.12), then opens them with the current version and compares row counts, kWh per month, device list, prices/language/devices and learned steps/clusters; all three upgrade without loss, and a second start changes nothing. The database now carries a format number (`PRAGMA user_version`); a database written by a newer app is refused with a plain message and left untouched instead of being rewritten by an older version.

## 17.12.3

### Added

- **The in-app updater's promise is now proven by tests:** a broken release package falls back to the old version and the database, settings and device-learner files stay byte-for-byte unchanged after a good update, after the rollback, and through the helper's restart path (`tests/test_git_update.py`). The ZIP path's data protection was already covered by `tests/test_updater_zip_path.py`.

### Fixed

- **Longest translations on a 390 px phone:** all nine languages were measured pane by pane in WebKit and Chromium. The only real cut-off was the day/week/month/year heads of the Costs energy-balance table (French "Aujourd'hui", Italian "Settimana" lost letters); the heads now use a slightly smaller font, may wrap as a last resort and the label column is narrower. The layout guard now also catches text clipped by its own box and runs for every language (`test_text_fits_390_every_language`); no pane scrolls sideways in any language.
- **Error states read as one plain sentence in all nine languages.** When the server cannot be reached, the session has ended, the server answers with an error or something unreadable, or a request takes too long, every tab, the Control page and the Plots page now say so in words (new `web.err.*` texts) instead of printing `HTTP 500: {…}`, `Failed to fetch`, a file path or a JSON parse message. A Plots frame that fails to load shows the same kind of sentence instead of a blank pane. `tests/test_friendly_errors.py` checks the sentences in every language and the mapping.
- **Phone/compare follow-up from the second review pass:** the Compare tab's daily-average sub line shows the coloured difference instead of printing its HTML tag as text; the phone CO₂ origin table header now hides the same two columns as its rows (header and cells line up again); the "vs. dynamic tariff" switch has a 44 px touch target.
- **Phone layout follow-up from the live click-through:** link-style buttons and the header links of the Control page now reach 44 px touch height, the last card of an odd NILM metric row spans the full width, the sync log wraps long lines inside its card, and the setup start button is 44 px tall.

## 17.12.2

### Security

- **Dependency maintenance (no change to the app):** the resolved dependency snapshot used by the security gate is refreshed (bottle 0.13.5, charset-normalizer 3.5.3, fonttools 4.69.1, packaging 26.4, plotly 7.2.0, reportlab 5.1.2). The audit of all 39 resolved packages reports no known vulnerability at any severity. The full test suite passes on the refreshed versions. Left as they are on purpose: the GitHub Actions used by the workflows are already on a maintained major tag and are not bumped to a newer major without a CI run of their own.

### Changed

- **Tests (no change to the app):** 102 new checks for the places where a mistake costs money or data: the tariff comparison, the energy calculation and CSV reader, the release-ZIP update (user data, settings and logs stay untouched) and the storage layer (duplicate chunks, device removal, CSV migration, archive and re-import).

## 17.12.1


### Changed

- **Tests and release checks (no change to the app):** the full walkthrough before a promotion now runs its four independent stages (API tour, browser walkthrough, disk-write budget, resource budget) as parallel jobs, about 11 minutes instead of 33; the quick run on every push splits the same way (browser guards, write budget, resource budget). Choosing the previous published version for the upgrade probe no longer asks the registry about every old tag (about 2.5 minutes saved).
- The 390 px phone layout guards wait until the page is quiet (no request in flight, no DOM change, fonts ready) instead of fixed pauses, which made them fail on a busy machine while a device list was still empty. The live-state cost comparisons use the cheapest of several CPU-time runs.

### Fixed

- Phone layout: the table headers of Calibration (Device / Net view columns) and CO₂ (Origin table) no longer run out of the card; cells are tightened so every column stays inside it.
- Phone layout: the last card of an odd Key-figure row (Solar, CO₂, EV Log, Weather, Control) spans the full width instead of sitting alone beside an empty slot.
- Anomalies: the detection model shows a readable name in all nine languages instead of the internal identifier.
- Calibration: "No calibration entries yet." is shown once per device instead of twice.
- Compare: the "vs. dynamic tariff" switch no longer shows the lightning symbol twice.
- Phones: the update banner is a full 44 px touch target.

## 17.12.0

### Changed

- **Settings: one group per page.** The settings page no longer shows every card on one long page. The group headings of the menu (Basic settings, Advanced, Notifications, Integrations, Energy, Features) are links that show only that group's cards; a card entry switches to its group and jumps to the card. The menu marks the open group and card. "Show all" at the top of the menu brings back the long page, now in menu order (Advanced cards follow Basic settings instead of coming last). Every group has its own address to bookmark (`/settings#grp-notify`, `#grp-energy`, `#grp-all`, ...); existing card links such as `/settings#sec-updates` pick their group by themselves. Settings and how they are saved are unchanged.
- **Phones:** the group links form a grid of touch-sized tabs that wraps instead of scrolling sideways; the cards of the open group follow below.

### Fixed

- Settings at 390 px: the device action buttons and the iOS widget buttons no longer leave a single button on its own row, the "show on Live tab" toggle is 44 px wide, and the long inverter preset list no longer pushes the page sideways in WebKit.
- Settings → About: the companion link reads as a name instead of a bare web address (all nine languages).
- The "Features" group heading was not translated (it looked up a key that does not exist); it now uses the existing translations.

## 17.11.13

### Added

- **Third-party notices.** `THIRD-PARTY-NOTICES.md` lists every Python dependency (including what pip installs for them), the bundled chart library and the extra parts of the container image with their licences and licence texts. `scripts/drittlizenzen.py` generates it from `requirements.txt`, `pyproject.toml` and the installed package metadata; `tests/test_third_party_notices.py` fails when a dependency is missing from the file. The container image and the source distribution now carry the licence and the notices.
- **README: "Network connections and privacy".** Lists the optional outbound connections (update check, price, CO2, weather and solar data sources, notifications, AI advisor, container extras), what is never sent and how to switch the update check off.

## 17.11.12

### Fixed

- **Settings page: three error messages and the upload failure text are translated.** They were fixed German/English strings in every language; they now come from the language tables (new key `settings.upload.failed` in all nine languages).

## 17.11.11

### Fixed

- **Settings page no longer scrolls sideways on an iPhone.** At 390 px WebKit let the page grow
  to the width of the scrolling section strip (27 px too wide); Chromium did not. The settings
  layout now clips at the page width. A walk through Live, Costs, Weather, Forecast, CO2,
  Heatmap, Standby, Plots, Compare and Settings in Chromium and WebKit, light and dark, 390 and
  1512 px found nothing else. Guard: `tests/e2e/test_settings_webkit_390.py`.

## 17.11.10

### Fixed

- **A device that has not answered since a start is no longer shown as live.** Right after
  a restart or an update the Live view is restored from a cache written before the restart.
  17.11.7 kept those cached readings from triggering a false "Offline" by switching the age
  check off for the first two minutes (four poll intervals on a slow poll) -- but during that
  time an old cached reading counted as current. A plug that did not answer after the
  restart was shown as "Online" in Settings -> Devices, and its Live card showed the last
  reading from before the restart (often 0 W) without a badge. A cached reading always
  predates the start of the process, so during those first minutes such a device is now
  **waiting**, the same state a device already gets after a Host/IP change:
  - Settings -> Devices: "Waiting for the first reading" instead of "Online";
  - Live card: a grey "Waiting" badge and "—" instead of a power figure (the Control tab
    shows "—" as well); the device is left out of the "Right now" total and "Biggest draw";
  - the first real answer turns it into "Online" with its power value; if nothing answers,
    it becomes "Offline" after the same two minutes as before -- still no false "Offline"
    right after a start.
- `/api/state` reports `waiting` per device (next to `offline`); `/api/devices` reports it
  for this case too.

### Tests

- `tests/test_issue23_restart_grace.py`: the Settings and Live status during and after the
  start grace, placeholders and pushed external values, the rule itself (whole-second
  readings, host change, slow poll), the Live card and its badge in node, the Aurora sums,
  and both new texts in all nine languages. Fails without the fix.

## 17.11.9

### Changed

- **Less CPU and memory on small boards.** Measured with a new resource bench (eight
  simulated plugs at the default 1 s poll, lowest priority on one CPU core, an open Live
  tab, 30 days of minute history), before -> after:
  - steady CPU 4.0 % -> 2.1 % of one core; the cache build after a start 11.7 -> 5.0 CPU
    seconds;
  - resident memory in steady state 147 MB -> 125–137 MB on average, low point 114 -> 97–105 MB.
- **Full history reads only fetch the columns that hold data.** The samples table has a
  column for every value any device kind can report (65); a plug fills about a dozen. A full
  read used to fetch all of them and drop the empty ones afterwards. It now asks the
  database which columns hold a value in the range and reads only those: a 30-day plug
  history reads in 0.8 s instead of 1.4 s, with a third of the temporary memory. The result
  is the same frame as before.
- **Saving the Live-tab restart cache** (every 5 minutes and on every stop) no longer rounds
  the fields a device never fills value by value: 1.0 -> 0.4 CPU seconds for a full 2 h
  window of eight plugs, byte-identical file.
- **Freed memory goes back to the system.** After the periodic cache refresh and after each
  full history read, the app returns free heap pages to the operating system (Linux with
  glibc), so the resident size no longer stays at the last peak.
- Live readings take a little less memory each (`slots`).

### Tests

- `tests/e2e/perf_bench.py`: the resource bench (start-up wall and CPU time, resident memory
  over time and its peak, CPU share of one core, thread count, `/api/state` latency;
  `--history-days`, `--profile` for collapsed stacks).
- `tests/e2e/test_perf_budget.py`: holds start-up, CPU, peak memory and the thread count
  under fixed limits (CPU time, not wall time); runs in the e2e workflow, the longer bench
  before every promotion.
- `tests/test_perf_hotspots.py`: checks the mechanisms, not a time — which columns a full
  read selects, which fields are rounded value by value, frames and cache files identical to
  the old code, and the memory hand-back on the refresh path.

## 17.11.8

### Fixed

- **"Online" in Settings for a device that no longer answers**: the device card in
  Settings -> Devices called a device online as long as any reading of it was still in the
  live buffer, which holds up to two hours and is restored after a restart. It now uses the
  same rule as the Live tab: a reading older than the offline limit (two minutes, or four poll
  intervals) is not "online". `/api/devices` also reports `sample_age_s`, and the status on the
  page refreshes by itself every few seconds instead of only when the page is loaded.
- **Changing a device's Host/IP**: the last readings still came from the old address, so the
  device kept looking online. After an address change, Settings shows "Waiting for the first
  reading" until the new address answers; if it does not answer within a few seconds, the
  device is shown as offline in Settings and on the Live tab. The live poller already switched
  to the new address on save; the log line now names the change (`host old -> new`), and if the
  background services cannot be restarted the log says that the change needs a restart.
- **"Switch: Off" right after a restart**: the restart cache holds measurements, not the switch
  state, so the state is unknown until the plug answers. The Live card and the Control tab now
  show a dash with a tooltip ("Switch state not known yet") instead of "Off"; the first answer
  fills in On/Off as before.
- **Background threads piling up**: saving a device restarts the background services, and the
  live-feed thread of the previous start could miss the stop signal and keep running next to
  the new one. Every start now gets its own stop signal, so a save leaves exactly one feed thread.

### Tests

- `tests/test_issue23_host_change.py`: age rule in `/api/devices` (restart grace, slow poll
  interval, same answer as `/api/state`), address change (waiting, offline after the grace, online
  with the first new reading, a rename is no address change), three-way switch state in node,
  texts in all nine languages, one feed thread after three device saves.

## 17.11.7

### Fixed

- **No "Offline" right after a restart or update**: the live view is restored from the cache
  written before the restart, so every reading is a few minutes old until the first poll answers.
  17.11.6 briefly marked every device "Offline" in that window. A device is now flagged only
  once the app has been running for longer than the offline limit (two minutes).

### Tests

- `tests/test_offline_plug_gap.py`: no offline flag in the first two minutes after the start,
  the reading's age is still reported.

## 17.11.6

An unreachable plug is now a gap in the history instead of a plug drawing 0 W.

### Fixed

- **Offline plugs stored as 0 W**: when a plug (`kind: switch`) did not answer, the status call
  returned an error payload instead of failing. The live poller read it as 0 W / 0 V, so every
  minute of an outage got a history row with `total_power = 0` and an empty voltage, and averages,
  standby figures and costs were pulled down. A failed poll now fails: no sample, no minute row,
  a gap in the charts, nothing counted. Meters were never affected.
- **Flapping minutes**: failed polls are no longer averaged in as 0 V (a minute with two good
  readings and one failed poll used to show ~160 V).
- **"Live poll recovered" during an outage**: the error payload counted as a success, so the log
  said "recovered" every ~40 s while the plug was still gone. It is now logged only after a real
  answer, the log names the real cause (e.g. "connection refused") and the usual backoff applies.
- **Faster outage detection**: an unreachable plug is no longer asked three different ways
  (component status, device status, legacy status) on the same dead host; the failure is reported
  after one round instead of about 40 s.
- Turning a plug on/off from the dashboard while it is unreachable now reports an error instead
  of silently showing it as "off".

### Added

- **"Offline" on the live card**: once a device's last reading is older than two minutes (or four
  poll intervals, if that is longer), its card shows an "Offline" badge with the age of the last
  reading and no power figure, and the Aurora "now" total leaves it out. The badge disappears with
  the first real answer. `/api/state` reports `offline` and `sample_age_s` per device. Texts in all
  nine languages.

### Tests

- `tests/test_offline_plug_gap.py`: dead plug raises with the real cause and is not retried through
  the fallbacks, every readable answer (Gen2, Gen1 fallback, odd firmware) still passes, the poller
  gives no sample and no "recovered" for a dead plug and exactly one after a real answer, the minute
  history leaves a gap, `/api/state` offline flag (stale, fresh, just added, external PV source,
  slow poll interval), live card and Aurora sum in node. 11 of 14 fail on 17.11.5.

## 17.11.5

Phone layout pass: the dashboard and the settings page were walked at 390 px and 1512 px
(simulated installation, English, German, French, Russian, both skins).

### Fixed

- **Touch targets**: buttons, links, selects and checkbox rows are at least 44 px high on narrow
  screens (icon buttons, the live range buttons, the EV filter chips, the settings side links and
  the "Test / Save / delete" buttons).
- **Inputs**: text inputs and selects use 16 px on narrow screens, so iOS no longer zooms into the
  page when a field is tapped.
- **Settings, devices**: with long labels (German, French, Russian) the button row of a device card
  pushed the page sideways; it now wraps.
- **Calibration**: the device table no longer sticks out of the screen; it scrolls inside its card.
- No sideways scrolling and no clipped content remain on any pane at 390 px.

### Tests

- `tests/e2e/test_layout_390.py` walks every pane and the settings page at 390 px (English and
  German) and fails on sideways scrolling, clipped content, targets under 44 px or inputs under 16 px.
  Shared checks live in `tests/e2e/layout_audit.py`.

## 17.11.4

The dependency audit now checks real versions, and the git history is scanned
for credentials. Nothing changes in the app itself.

### Security tooling

- **`requirements-audit.txt`**: the fully resolved versions a fresh install of
  `requirements.txt` gets (39 packages). The loose ranges in `requirements.txt`
  are unchanged, so the in-app updater behaves as before; the snapshot is only
  read by the audit. `scripts/refresh_audit_lock.py` regenerates it.
- **`scripts/check_secrets.py`**: scans every added line of every commit for
  tokens, keys and secret files; output is masked, known false positives go into
  `security-exceptions.json`.
- **Security workflow**: dependency audit of the snapshot plus the history scan,
  run only when dependency files or the scanners change, or on demand.
- Result today: 0 known vulnerabilities in 39 packages, 0 findings in 862 commits.

## 17.11.3

The weather correlation looks at the whole home. Without a choice it used the
first device in the list, so a home of eight plugs saw the 4 W of one plug in
every temperature zone while the Live tab showed about 300 W.

### Fixes

- **Whole home by default.** The weather tab sums every consumer, each counted
  once — the same rule as costs, CO₂ and energy flow: a device that hangs behind
  another one is already inside that one's reading, and in a home with an
  energy meter the meter is the home. A note under the correlation title names
  the devices in the sum.
- **Pick one device on purpose.** A list above the tab switches between the
  whole home and any single device.
- **kWh axes stay readable for small values.** The axes of "Temperature vs.
  consumption", the hourly timeline and the daily temperature range choose
  their decimals from the tick step instead of fixed decimals that turned every
  tick into 0.00; tiles, zone bars and best/worst days do the same, and
  "Total kWh" no longer rounds a small total to 0.0.
- New texts in all nine languages.

## 17.11.2

The language check is stricter: besides identical keys, identical placeholders
and no empty values in all nine languages, a test now also fails when a
sentence is still left in English in one of the other languages.

### Fixes

- **"On" is translated everywhere.** The on/enabled labels in the alerts
  table, the switch state and the setup summary were still English in French,
  Portuguese, Italian, Polish, Czech and Russian (and one in Spanish).
- Polish "Weekend" in the heatmap is kept deliberately; the check now lists
  the few real loan words explicitly instead of letting gaps pass silently.

## 17.11.1

Every place that writes to disk was measured and the outliers are gone. With
eight plugs at the default 1 s poll and an open Live tab the whole process
writes about 0.2 GB a day to its files (0.3 GB as the kernel counts it), against
about 44 GB on 17.10.4. 17.11.0 was already under 0.5 GB; this release removes
what was left over: a restart or update no longer rewrites the plug history,
the console log no longer gets a line per request, and the appliance learner of
energy meters no longer writes up to half a gigabyte a day.

### Fixes
- **A restart no longer rewrites the history of every plug.** At each start a
  maintenance pass computes the neutral current of every row that has phase
  currents but no neutral current. The plug minute history never stored one,
  so every restart and every update wrote all plug rows since the previous
  start a second time (and again when the database folded them in): with two
  days of history, about 3 MB of WAL plus 3 MB of database per start. Rows are
  now written complete, with the same value the pass would compute; the same
  for energy-meter downloads that have no neutral column.
- **One database commit a minute for all plugs.** The minute history wrote
  one transaction per plug and minute, eight commits a minute for eight
  plugs, each touching its own pages of the write-ahead log, its index and the
  hourly table. The rows of one minute now go in together once every plug has
  moved on to the next minute (or 15 s later when one is late). A failed write
  is retried the next minute instead of on every sample.
- **The appliance learner (NILM) file is written when it changed, at most
  every 30 minutes.** It was written twice every five minutes (re-cluster and
  flush) and after every ten detected switchings; with its list full that is
  0.5–0.9 MB per write, up to about 0.5 GB a day per three-phase meter. It is now
  written only when it would differ, at most every 30 minutes, without
  indentation; a clean stop, an update and a config reload still write the
  rest. This affects installations with energy meters, not plug-only setups.
- **Successful requests are no longer logged to the console.** Every request
  was logged at INFO; the Live tab asks once a second, so one open tab alone
  was about 86,000 lines (~9 MB) a day in the system journal or the container
  log. Failed requests (status 400 and up) are still logged, and everything is
  again while debug logging or the HTTP switch of the log tab is on.
- **Half-written Live snapshots left by a crash are removed.** A kill between
  writing `data/runtime/.live_history.*.tmp` and renaming it left the file
  behind for good; files older than an hour are deleted at start.

### Measured
- `tests/e2e/write_load.py` runs the real server against eight simulated
  plugs answering on localhost, with two days of history, a full 2 h Live
  window and an open Live tab, and counts every write to a file (strace) and
  `write_bytes` of `/proc/<pid>/io`. One hour, per day:

  | per day | 17.11.0 | 17.11.1 |
  |---|---|---|
  | file writes, all files | 0.224 GB | 0.203 GB |
  | – minute history (WAL + database) | 0.141 GB | 0.120 GB |
  | – Live-tab restart cache | 0.083 GB | 0.083 GB |
  | `write_bytes` of the process | 0.329 GB | 0.297 GB |
  | console log (journal / container log) | 9.1 MB | 0.04 MB |
  | each restart, two days of plug history | ~6 MB | ~0 |

  What is left is the minute history itself and the Live-tab restart cache
  every 5 minutes. `write_bytes` counts whole memory pages, so it is higher
  than the bytes written, most of all on kernels with 16 KB pages (the bench
  machine).
- Run it yourself from a checkout:
  `python -m tests.e2e.write_load --minutes 60` (per file with `strace`
  installed, otherwise `/proc` only).

### Tests
- `tests/e2e/test_write_load_budget.py`: the process stays under 0.5 GB a day
  in a 6-minute window that includes a Live snapshot, and logs no line per
  request; runs on every push (e2e). The full workflow before every promotion
  runs the bench for 10 minutes and fails above the budget.
- `tests/test_write_load_paths.py`: one transaction a minute for eight plugs
  and the same rows and hourly totals as before, a late plug does not hold the
  minute back, a failing database is retried once a minute, no rewrite by the
  start-up pass (plugs and meter downloads, same values), the learner file
  once per due interval and not at all when unchanged, the access-log filter,
  and the temp-file cleanup. They fail on 17.11.0.

## 17.11.0

The Weather tab works without an account. It used to know only
OpenWeatherMap and asked nothing at all while the key field was empty.

### New
- **Weather source in Settings → Weather.** Three choices:
  - **Open-Meteo** (new default): no account, no key, only the latitude and
    longitude that are already in Settings → Weather.
  - **MET Norway** (`api.met.no`, Locationforecast 2.0): no account, no key.
    Every request carries an identifying User-Agent with the project page as
    contact, coordinates are sent with at most four decimals and the service
    is never asked more often than every 30 minutes, as its terms ask.
  - **OpenWeatherMap**: as before, needs the API key.
- **Existing installations keep their source.** A configuration from before
  this release that has an OpenWeatherMap key stays on OpenWeatherMap; one
  without a key moves to Open-Meteo.
- **The correlation has data from the first day with Open-Meteo.** The last
  30 days are filled in hour by hour (at most every 6 hours, past hours only,
  never a forecast), instead of one reading each time the tab was opened.
- **The source is named under the weather tiles** ("Weather data: Open-Meteo
  (CC BY 4.0)"); Open-Meteo and MET Norway publish under CC BY 4.0.
- **Weather conditions of the keyless sources are translated** into all nine
  languages of the app (clear sky, overcast, rain showers, …).
- **"Interval (min)" does something now.** It is the shortest time between
  two live requests (before, the field was saved but never read).
- Without coordinates the tab says so ("No location set — enter latitude and
  longitude under Settings → Weather") instead of asking for an API key.
- The traffic view counts requests to Open-Meteo and MET Norway as weather
  traffic (the solar and CO₂ forecasts used Open-Meteo already and were listed
  under "other"); the category is called "Weather" in the UI language.

### Tests
- The weather tab with no key and coordinates set returns current weather
  (this failed before), the 30-day fill and its 6-hour limit, the message
  without a location, no request for OpenWeatherMap without a key, parsing of
  both keyless sources, the MET Norway User-Agent, coordinate rounding and
  30-minute limit, errors and 403 as "no reading" instead of an exception,
  the migration of existing configurations, saving and loading the source, and
  the new texts in all nine languages.
- The README weather screenshots are re-shot from the simulated installation,
  which now uses the keyless source.
- The ingress check of the walkthrough ignores the request for `/favicon.ico`
  that the browser sends on its own; it is not in the page code.

## 17.10.5

The analyzer no longer writes tens of gigabytes a day to disk. With eight
plugs at the default 1 s poll the process wrote about 44 GB a day; it now
writes about 0.2 GB.

### Fixes
- **The Live-tab restart cache is small and written rarely.** To bring the
  Live tab back with its full window after a restart or update, the whole
  live buffer was saved to `data/runtime/live_history.json` every 30 seconds,
  one JSON object with 23 named fields per sample. At a 1 s poll and the 2 h
  window that is about 58,000 samples for eight devices, 10–20 MB per save,
  30–60 GB a day, while the database itself stayed a few MB. The buffer now
  goes to `data/runtime/live_history.json.gz`: one column per field,
  timestamps as differences, values rounded to what a reading can resolve,
  fields that never leave their default left out, gzip on top (about 2–4 bytes
  per sample instead of 180–350). It is saved every 5 minutes and only when a
  new sample arrived. A clean stop, SIGTERM and the in-app update still write a
  final snapshot, so the longer interval only matters after a hard kill.
- **The update keeps the Live tab.** The old `live_history.json` is read once
  at the first start, then replaced by the new file.
- **The appliance learner (NILM) saves once per ten detected switchings, also
  when its list is full.** Once it held its maximum of 5000 switchings the
  check `count % 10 == 0` was true on every new one, and the whole learner
  file was rewritten each time. This affected installations with energy
  meters, not plug-only setups.
- The database was not the cause: plug history is written as one row per
  device and minute, in WAL mode with `synchronous=NORMAL`. Nothing changed
  there.

### Tests
- Size of a full snapshot of eight plugs, bytes per day at the save
  interval, no write while nothing changed, round trip of every field
  (including gaps and non-finite readings), reading the previous format,
  damaged files, the save interval, retiring the old file, and the NILM save
  rate at its cap.

## 17.10.4

Right after midnight the Energy flow tab no longer claims that the grid emits
0 g of CO2 per kWh.

### Fixes
- **No consumption yet means "no data yet", not zero.** When "today" had no
  measured hour (a page left open over midnight, or the first look before the
  day's first sync) the CO2 tile of the Energy flow was patched in place with
  `0.00 kg` and `0 g/kWh`. The tile now reads "No data yet" (in all nine
  languages) and returns to the real figures as soon as an hour is measured.
- **The same edge case in the CO2 and Solar tabs.** Effective intensity,
  self-sufficiency and PV share are reported as unknown instead of 0 while the
  period has no load, and the cards show a dash.

### Tests
- Fixed-clock tests (00:05, 00:59, 01:05, 12:00) for the flow payload, the
  footprint and the page source, plus a browser test that drives the renderer
  from a normal day to an empty one.

## 17.10.3

An install made with `git clone` is updated through git. The in-app updater
used to unpack the release over such a clone and leave git behind on the old
commit, with dozens of files shown as modified.

### Fixes
- **The updater recognises a git clone and moves it to the release tag.** It
  copied the release ZIP over the install and skipped `.git` on purpose, so the
  app ran the new version while git still pointed at the old one, and a later
  `git pull` ran into conflicts. When the install folder is a clone whose
  remote is the configured repository, the updater now fetches the tags, checks
  that the tag carries the version, saves the old state, switches with
  `git checkout --force --detach <tag>`, imports the new code as a probe and
  goes back to the previous commit if the probe fails.
- **Nothing changed by hand is lost.** Before the switch every change to
  tracked files goes into `data/update-backups/<time>-<version>/` as a patch
  (`git diff --binary HEAD`), untracked files into a tarball; on a rollback the
  patch is applied again. The last five backups are kept. `config.json`,
  `data/`, `logs/` and `.venv` are gitignored and stay where they are; there is
  no `git clean`.
- **A clone that had already drifted heals itself on the next update.** When
  git and the running version differ, the backup also holds a patch against the
  tag of the running version, which contains only the edits made by hand, and
  the updater log notes the drift. There is no message.
- ZIP installs, the container image and the Home Assistant add-on keep their
  update paths unchanged. The settings page says when the git path is in use,
  in every language, and the README explains how to update a git installation
  by hand.

## 17.10.2

The extra graphs of a device on the Live tab (voltage, current, reactive power,
frequency) are sharp the moment the panel opens.

### Fixes
- **No more blurred detail graphs for a second after opening a device.** While
  the panel was closed its graphs were drawn at a 200 px fallback size and the
  stylesheet stretched them to the full card width on opening, until the next
  live update redrew them. A hidden graph is now skipped, and opening the panel
  draws all graphs of that card at once at their real width.

## 17.10.1

The Aurora background no longer works a fast screen to death. On a 144 or
166 Hz display the live tab redrew its background that many times a second and,
in Firefox, re-blurred every glass panel on top of it each time, which kept a
modern graphics card busy at 80-90 % while the dashboard sat idle.

### Fixes
- **The background is capped at about 30 draws a second again.** The cap was in
  the first Aurora release and was lost in the rewrite that made the animation
  survive a covered window; the README and the 16.71.0 notes kept promising it.
  The motion is time-based, so only the smoothness changes, never the speed.
  A resize, a theme change and the first frame still draw immediately, a paused
  animation still stays paused, and coming back to the tab draws at once.
  Measured with a simulated 144 Hz display: 144 draws a second before, 29 now;
  at 60 Hz 60 before, 30 now.
- **Firefox no longer blurs the glass.** About twenty panels used
  `backdrop-filter` over the moving background; Firefox recomputes all of them
  on every frame. In Firefox the panels now use a firmer glass colour and keep
  their edge and shadow instead. Chrome, Safari and other engines are untouched
  and keep the blur (the rule matches on a property only Firefox understands).
- New tests: the cap and the Firefox block are guarded in
  `tests/test_aurora_skin.py`, and a browser test drives the real page with a
  simulated 60 / 144 / 240 Hz display and counts the draws.

## 17.10.0

A customer walkthrough now opens every page of the dashboard in all nine
languages, on desktop and phone size, light and dark, for eight kinds of
installation, and calls every API route with odd parameters. It runs on every
push in a quick version and in full before every release. This release fixes
everything it found.

### Fixes

- **The language dropdown on the dashboard works again.** Picking a language
  wrote the setting into a `config.json` in the working directory instead of
  the configuration the server was started with, and did not switch the
  running session, so the page stayed in the old language until a restart.
- **Works behind the Home Assistant ingress path.** Every page asked the
  server for data with absolute paths (`/api/...`, `/static/...`), which behind
  the ingress prefix went to Home Assistant instead of the add-on: tabs showed
  "404" banners and the Plots tab could not load its chart library. All pages
  now resolve their URLs against the path they were opened from, and server
  redirects (first-run setup, login) keep the prefix. A test rejects new
  absolute paths in the page code.
- **A fresh installation without data no longer logs errors.** Until the first
  samples arrive, every comparison request wrote a "No data found for device"
  traceback into the log. An empty installation is a normal state now.
- **Daily average and month projection of a new installation.** Both divided
  the energy of the month by the calendar days that had passed, also the days
  before the installation existed, so a system measured for two days looked far
  too cheap. They now divide by the days that hold measurements; with a short
  history the Costs tab says how many days the average is based on.
- **Settings and Goals in every language.** Many hints, list labels and
  options in Settings and the badge names and descriptions in Goals were only
  in English. They are translated in all nine languages now, and a test checks
  that every settings field has a translation.

- **CO2 intensity of the house right after midnight.** Energy Flow summed the
  rounded grams of every device, which on a day with very little energy so far
  showed for example 303.7 instead of 300 g/kWh. It sums the exact values now.

- **Goals say by how much a goal is exceeded.** A weekly or monthly goal that
  was already over its target showed "0.0 kWh to go". It now says "Over the
  goal by … kWh". The savings card shows the month as its figure and the week
  below it instead of the cryptic "€/W • €/M".
- **No internet, no traceback.** Without internet access the update check
  wrote a full traceback into the log on the Sync tab. It writes one line now.

- **Local installations get every dependency on update.** The in-app updater
  installs `requirements.txt`, which lacked three runtime dependencies listed
  only in the package metadata. A test keeps both lists in step.

### Checked, no change needed

- Changing the Plots selection on a large installation took more than ten
  seconds during the walkthrough. Measured on its own, the server answers every
  Plots request in under five seconds even on a heavily loaded small computer;
  the delay came from the browser of the test machine under load.

### Tests

- Quick walkthrough and API tour on every push (`e2e.yml`), the API tour also
  in the normal test run. The full walkthrough (`e2e-full.yml`) runs weekly, by
  hand, and before every promotion: `:latest` only moves when it is green.
- Every finding above has a test that fails without its fix.

## 17.9.3

### Plots draw again in the English interface

- **"t.charAt is not a function" on every chart of the Plots tab.** Since
  17.8.5 the Plots tab teaches the chart library the interface language's month
  and weekday names. It registered that locale under the plain language code,
  which for English is the name of the library's own built-in locale. The
  built-in English locale is also where the library fills in every format
  detail a locale leaves out (decimal mark, AM/PM, date and time patterns), so
  replacing it with the partial copy left those details undefined and every
  date axis failed. Only the English interface was affected. The locale now
  has a private name and carries the complete set of format details in all
  nine languages; the built-in English locale is never touched.
- **"Error: superseded" after changing a selection quickly.** Picking a new
  range, metric or device while a chart was still loading cancels the old
  request. In Chromium-based browsers that cancellation was shown as an error
  instead of being ignored.
- **Heatmap axis labels are no longer cut off.** The left margin of the
  monthly and weekday charts grows with the widest label, so "0.172 kWh" no
  longer reads ".172 kWh". Monthly bar labels below 1 show two significant
  digits instead of rounding 0.085 to "0.1".

### CO2 without a live data source

- **No more "0 g/kWh".** Without an ENTSO-E or Electricity Maps key there is
  no live grid mix. The CO2 tab showed 0 g/kWh, its device cards used a fixed
  380 g/kWh and Energy Flow the value from the settings. Every place now uses
  the CO2 intensity from Settings, Prices, and the CO2 tab labels it "set
  value, no live data". The 6-hour forecast panel explains that a provider key
  is needed instead of saying "being computed" forever. Live data and the
  forecast still take precedence whenever they exist.

### Standby analysis for an installation of plugs only

- **Plugs are analysed when there is no meter.** The standby analysis skipped
  every switch, so an installation of plugs only always said "No standby data"
  despite days of minute history. With no meter, the top-level plugs are the
  consumers here as well (the same rule Energy Flow, CO2 and the balance use
  since 17.9.2). With a meter, plugs stay out as before.
- **An empty analysis shows no row of zeros.** Without any device to analyse,
  the summary cards (0 €, 0 kWh, 0 W, 0/0/0) are hidden and only the hint is
  shown.
- **Month projection without a previous month** shows a dash instead of
  "0 % vs. previous month, 0 kWh last month".

### Tests

- The Plotly locale is checked in all nine languages: the format lookup of the
  chart library is replayed in node (runs without a browser), and the real
  chart library draws a date axis in Chromium when one is available.
- CO2 fallback, standby for plugs and the cancelled-request case have tests
  that fail on 17.9.2.

## 17.9.2

### An installation of plugs only is no longer empty

An installation that has plugs but no energy meter at all (eight plugs and
nothing else, for example) saw empty Energy Flow, CO2 and balance views, because
every whole-house figure is read off meters.

- **Without any meter, the sum of the top-level plugs is the house.** Energy
  Flow (period and live), CO2, the Costs summary and its new balance card, the
  energy balance, the daily and monthly report and the flow diagram API all use
  it. A plug hung behind another plug is inside that plug's reading and is not
  added again.
- **Nothing is made up about the grid connection.** With no meter there is no
  measured import, no feed-in and no self-sufficiency: the diagram has no grid
  node, no grid legend entry and no autarky ring, and the balance carries no
  grid figures. CO2 is the consumption times the grid mix of the hours it was
  drawn in. A short note says so in all nine languages.
- **Anything with a meter is untouched.** The rule applies only when no device
  at all is a meter (a device of an unknown kind counts as one) and no grid or
  PV series is configured. Plugs of an installation with a meter stay
  sub-meters: they are never added to a whole-house figure, and every payload
  was compared with the previous version on such an installation and is
  identical.
- **Flow diagram with many consumers.** Beyond five consumers the wide drawing
  uses two staggered columns and the narrow one three per row, so a circle no
  longer covers the name of the one above it. Up to five it is unchanged.

### A plug never takes over another device's rows

- **The import from older installations skips switches.** When a device has no
  rows yet, every Plots request looks in older installations next to the
  current one and imports what it finds, matching by host, then by name (either
  contains the other), then by key. A plug has no EMData history to find, so
  the match could only ever hand it another device's data, which then sat in
  the plug's own history. A switch or plug now never takes part in that import.
  Rows already stored are not touched.
- The sync has not asked a switch for EMData since 17.9.0, so no other path
  writes foreign rows into a plug's history.

## 17.9.1

### Plugs and switches get a history of their own

Shelly Plug S/M Gen3 and other switches have no EMData component, so nothing
was ever imported for them: About said "Samples: 0", Costs, Heatmap, CO2,
Energy Flow and Compare stayed empty and every sync logged a 404 for
`EMData.GetData`.

- **One row per minute from the live readings.** A switch or plug now writes
  its own history into the same table the EMData import fills: power, voltage,
  current and the energy of the minute, taken from the device's energy counter
  when it is plausible and from the power samples otherwise (a counter reset or
  an impossible jump falls back to the power; a gap longer than five minutes
  adds nothing). The calibration is applied when the history is read, as for
  every other device. Demo devices are left alone. The open minute is written
  on shutdown and continued after a settings reload.
- **No more 404 per sync.** A switch is never asked for EMData, whatever the
  stored "supports EMData" tick says.
- **A plug behind a meter is never counted twice.** Its rows belong to its own
  views (plots, heatmap, comparison, the device's cost card, export). Every
  whole-house figure still adds up the meters only: costs summary, energy flow,
  CO2, energy balance, daily and monthly report, tenant bills (a plug set
  behind a meter is dropped from a tenant's device list), standby report,
  the spot cost of the house widget, base fee split and anomaly detection.
- **"kWh today" of a plug keeps its day across a restart.** It is seeded from the
  plug's own rows and from the value the previous run last showed (restored
  with the live window), whichever is larger, and then follows the live
  readings. It neither jumps nor counts a minute twice, and neither a restart
  nor the update that brings this history sets it back to zero.
- **Plots page:** an empty kWh chart shows "No data" instead of handing an
  empty chart to the chart library, and the axis gets no tick count of 0. This is
  a safeguard for the report "t.charAt is not a function"; that error could not
  be reproduced, so it may need a second look.
- History starts with this version. A plug does not store its past, so
  nothing can be filled in backwards.

## 17.8.6

- **Control page:** the byte units of the network traffic card (B, KB/s, ...)
  follow the language, and the "to" label of the plot date range was still
  English in French, Portuguese, Italian, Polish, Czech and Russian.
- **Solar payback:** the "years" unit is translated in every language.

## 17.8.5

### Units, labels and the phone layout follow the language

- **Units in the language's own spelling.** One table per language
  (`web.unit.*`) and one small script (`static/units.js`) now swap the unit
  wherever a page builds it in the browser: costs, battery, charging log, live
  view, canvas charts, Plotly axes and tooltips. Russian shows its own unit symbols
  (кВт·ч, Вт, В, кг, г/кВт·ч, ч, д); French shows octets (o, Ko, Mo, Go) and
  c€; the other languages keep the usual Latin spelling. A language that writes
  units the Latin way costs nothing: the script does not run.
- **Plots page:** the period choice ("1h", "7d", ...) and the statistics line
  above the charts use the language; date ticks and hover dates use the
  language's month and weekday names instead of English; the legend of the
  price chart no longer sits on top of the date axis.
- **Control page:** the synchronisation, plot and invoice option lists, the
  network traffic card (title, columns, categories, totals line, the "now" mark
  and the legend of the rate chart), the theme button tooltip and the "job
  started" note were English or German literals in every language; they come
  from the translation table now. Device cards in the control tab show
  switch state and device category in the language.
- **Other literals moved into the table:** the dashboard frame (search, menu,
  command palette, full screen, language label, unit options), the smart
  schedule tab (cheapest windows, tiles, save/more-than-fixed lines, footer),
  and about a dozen loading, error and empty-state messages.
- **Phone width (390 px):** the last day, weekday and hour labels of the battery
  charts are kept inside the canvas (a wide Russian weekday used to be cut off
  at the right edge); the energy balance table keeps all columns inside the
  card. The bottom tab bar scrolls sideways by design, fades the edge that
  continues, and scrolls the active tab into view; every tab is reachable.
- **Checks:** `tests/test_template_literals.py` fails when a page template gets
  visible text that is not a placeholder, a `t('key', fallback)` call or an
  allowed name, and when a template asks for a key that has no table entry;
  `tests/test_units_js.py` checks the unit swap; the CI check runs both.
  Plotly charts were rendered and looked at with the `plotly` package installed.

## 17.8.4

### Every language now has every text

The six newest language blocks were built from a snapshot of the English table
taken at start-up, so every English text added afterwards never reached French,
Portuguese, Italian, Polish, Czech or Russian, and Spanish and German had been
filled by hand with gaps of their own. The app showed an English sentence
instead of a translation (the user interface fell back silently). Missing before
this release, compared with English: Spanish 697 texts, Italian, Polish, Czech
and Russian 275 each, French and Portuguese 61 each, German 6.

- **All gaps filled** in all eight other languages, with the placeholders and
  units unchanged.
- **Invoice lines fixed.** In seven languages the "common area" and "base fee"
  lines of the tenant invoice used a different placeholder set than the code
  supplies (a share percentage instead of persons and days), so the printed
  line could show a raw placeholder. They now use the same placeholders as
  English and German.
- **Settings page**: the logo upload messages and the path placeholder had no
  table entry at all and showed English in every language.
- **Texts that were never translated.** 4,000 more texts existed in every table
  but still carried the English wording (French, Portuguese, Italian, Polish,
  Czech and Russian about 1,100-1,250 each, German 80, Spanish 33). They are
  translated now; brand names, units and abbreviations stay as they are.
- **Interface fixes found while checking the pictures:** the marker in the spot
  price chart, the month name on the tenant page, month labels and the missing
  label in the charging bar chart, duration units (min, h, d), "per year" and
  "last month" captions, on/off status of switch cards in six languages, and the
  settings sidebar group names (Basic, Notifications, Integrations, Energy,
  Advanced) now follow the interface language. The energy balance table no longer
  runs out of its card on a phone in languages with long column titles.
- **New test** `tests/test_i18n_parity.py` and a CI workflow: every language
  must have exactly the English key set, identical placeholders per text, and
  no empty values; the settings page may not ask for a key that does not exist.

## 17.8.3

### Security: the settings API no longer returns secrets in clear text

`GET /api/settings` masked a fixed list of nine fields. Every other secret in
the configuration was returned as stored: the MQTT password, the charge-log
link token, the InfluxDB token, the Home-Assistant token, the passwords of
password-protected devices and the web access token itself. On an installation
without a web token the endpoint needs no login, so these values were readable
by anyone who could reach the port; with a web token they were readable by
every signed-in session. **Update, and replace the secrets you used on an
installation that was reachable by others** (web token, link token, MQTT,
InfluxDB and Home-Assistant credentials, device passwords, webhook address).

What changed:

- **Masking by name instead of a list.** Any field whose name marks a secret
  (`password`, `token`, `secret`, `api_key`, other `*_key` fields, link and web
  tokens, credentials) is returned as `"***"` when it has a value, at any depth
  and inside lists such as `devices[i].password`. Identifiers (`device_key`,
  `wallbox_device_key`, `em_id`, the path of an SSL key file) are not secrets and
  stay readable. A new setting with such a name is masked without further work.
  The webhook address and the custom webhook headers are masked as well, since
  they usually carry a token.
- **Saving never overwrites a secret with `"***"`**, for every masked field,
  nested or in a list (device entries are paired by their key, so a reordered
  list keeps each password). An empty value still deletes a secret on purpose.
  `"***"` without a stored value is saved as empty, never as the placeholder.
- **Settings page**: a saved secret shows as set; clicking it selects it, so
  typing replaces it, and saving without a change keeps the stored value. A
  charge-log link token that the app generates when the link is switched on is
  shown once right after saving, with a note to copy it (nine languages).
- Checked and unchanged: `/api/config`, `/api/devices`, `/api/v1/*` and the
  export bundle contain no secrets.
- Tests: every secret field is checked for masking in `GET` and for
  keeping its value on `PUT` with `"***"`; a regression test walks all
  secret-named strings of the configuration so new fields cannot slip through.

## 17.8.2

- **The in-app update no longer crashes on macOS during the hand-over.** Before
  restarting into the updater, the app closed every file descriptor from 3 to
  255. On macOS some of those belong to the system libraries and are guarded;
  closing one makes the system terminate the process on the spot, so the update
  was only applied by the self-heal at the next start. The blanket close is now
  skipped on macOS (descriptors opened by Python are not inherited across the
  restart anyway). Linux, Docker and Windows behave as before.

## 17.8.1

Two follow-up fixes to the URDB import of 17.8.0.

- **The OpenEI API key can no longer follow a redirect.** The key travels in
  the `X-Api-Key` header, and the HTTP library would have sent that header on
  to another host if the server had answered with a redirect. URDB requests now
  never follow redirects; a redirect is reported as an error.
- **The current price published over MQTT (`tariff_price_eur_kwh`) now treats
  VAT in TOU mode like the normal price.** The price of the active TOU window
  is read the way the main price is entered: as gross when Settings → Pricing
  says it includes VAT (always the case for rates imported from URDB), as net
  plus the VAT rate otherwise, and unchanged when VAT is switched off. The
  live part of today's cost on the Costs tab uses the same conversion. Installs
  with TOU off or with a dynamic tariff are unchanged.

## 17.8.0

### Electricity rate from the US Utility Rate Database (URDB)

Contributed by @throndir2 (pull request #17), with review additions listed
at the end.

US utilities publish their residential rates in the OpenEI
[Utility Rate Database](https://apps.openei.org/IURDB/). Until now a US user
had to read the price, the fixed charge and the time-of-use windows from the
tariff sheet and type them in by hand, and most US rates change between summer
and winter, so a table typed in once is wrong for half of the year.

Settings → Pricing & tariff now ends with an optional block **US utility rate
(URDB)**: an **address or ZIP code**, an **OpenEI API key** (free; empty uses
`DEMO_KEY`, which allows only 10 requests per day) and the **URDB rate** (the
rate label or the rate page URL), with two buttons. **🔍 Find rates** lists the
residential rates in effect today for the utilities near the address (an empty
address uses the latitude/longitude from Settings → Weather), grouped by
utility. URDB maps a point to one utility, and some cities are also served by
a second, regional one, so the search includes the utilities within 5 miles.
Selecting a rate in the list imports it. **⬇ Import from URDB** imports a rate
that was pasted by hand.

The import sets the price model in one step:

- **Electricity price**: the rate's price per kWh for the current month. For a
  time-of-use rate it is the average over the hours of a week (5 weekdays and
  2 weekend days), so the Costs totals stay close to the real bill.
- **Base fee**: the rate's fixed charge as a yearly fee ($/month × 12,
  $/day × 365). Both values are stored as final prices ("incl. VAT").
- **Settings → TOU**: the weekday and weekend windows of the current month —
  weekday windows (Mon–Fri) first, weekend windows after them, so "first
  matching rate wins" gives the weekend price on Saturday and Sunday. TOU is
  turned on only when the month has more than one price. A window whose start
  and end hour are the same now covers the whole day.

With a URDB rate set, a background task applies the rate again once a day and
within an hour after the month changes (local time of the app), so seasonal
prices switch on their own. On an error the current settings stay and the
error is logged. To keep a price of your own, clear the URDB rate field.

The TOU windows had no effect on any price in the web app until now (the TOU
cost model of the old desktop UI was not ported). With TOU on, two prices now
follow the active TOU window: the current price published over MQTT
(`tariff_price_eur_kwh`, which Home Assistant's Energy dashboard can use) and
the live part of today's cost on the Costs tab (energy since the last synced
hour). The other Costs-tab totals, reports and invoices use the price from
Settings → Pricing; an hourly TOU cost model for them is a possible follow-up.
Installs with TOU off (the default) and installs on a dynamic tariff are
unchanged.

**Privacy.** Nothing is sent to OpenEI unless a URDB rate is set or you click
a button. The address (or the weather latitude/longitude) leaves the app only
when you click 🔍 Find rates; the daily refresh sends only the rate label and
the API key.

Limits: only the current month's schedule; only the first tier of each period
(rate + adjustment); minimum and demand charges are not imported; holidays
count as ordinary days; a price change in "Price changes" that already started
still overrides the imported price.

**Review additions:**

- The API key travels in the `X-Api-Key` header instead of the query string,
  so it is never part of a request URL (logs, error texts, proxies). It is
  masked in `GET /api/settings` like the other keys.
- Only the 24-digit rate label is taken from a pasted text; anything else is
  refused before a request is made, and the API host is fixed. Answers larger
  than 8 MB are refused.
- A rate without energy charges or schedules, an empty answer or an odd shape
  gives a readable error and leaves the settings unchanged (no crash).
- The search does not send a request when neither an address nor
  latitude/longitude is set.
- The fields moved into their own block at the end of Pricing & tariff, so the
  price fields stay at the top for everyone else.
- All texts in all nine app languages (German, English, Spanish, French,
  Italian, Polish, Portuguese, Czech, Russian), including the import message,
  which was English-only. The Settings → TOU labels, which most languages did
  not have, and a short TOU section hint were added as well.
- `tests/test_urdb.py` grew from 14 to 27 tests: fixed host, key not in the
  URL and not in the log, oversized and malformed answers, settings unchanged
  after a failed import, the month change, the MQTT price with TOU off and on,
  and the translations.

## 17.7.0

### Install with Docker in one command — and every install updates the way it should

```bash
curl -fsSL https://raw.githubusercontent.com/robeertm/shelly-energy-analyzer/main/deploy/install.sh | sh
```

`deploy/install.sh` writes a `docker-compose.yml`, pulls the published image
and starts it together with a Watchtower that looks for a new version every
night at 04:00 and watches only the analyzer. Re-running it is safe — an
existing `docker-compose.yml` is kept. Options as environment variables:
`SEA_DIR`, `SEA_PORT`, `SEA_HOST_NETWORK=1` (host network, so mDNS discovery
of Shellys works on Linux) and `TS_AUTHKEY` (join your tailnet; written to a
`.env` that only you can read). The repository now also carries a
`docker-compose.yml` and an `env.example` for doing it by hand.

**The image now runs on arm64 as well** — a Raspberry Pi, an Apple-silicon
Mac. It used to be published for amd64 only, because an emulated arm64 build
of numpy/pandas took most of an hour; both architectures are now built
natively, in parallel, and published as one manifest. The build checks that
the published mark really carries both.

**Three installs, three update paths — each one keeps its own:**

| Install | How a new version arrives |
|---|---|
| ZIP / `start.command` / `start.sh` / `start.bat` | the in-app updater, unchanged |
| Home Assistant add-on | the add-on is rebuilt, unchanged |
| Docker image | a new image — Watchtower or `docker compose pull && docker compose up -d` |

Until now nothing told the app it was running inside the image, so the in-app
updater ran there too: it swapped files that the next `docker compose up`
threw away again, and it competed with Watchtower. The image now sets
`SEA_CONTAINER=1`; with it the update checker does not start, the update
endpoints answer with `"channel": "docker"` and never contact GitHub, an
install request is refused with 409, and Settings → Updates shows the command
instead of the buttons. The add-on wins when both apply — an add-on is a
container too. The message about add-on updates is now translated into all
nine languages (it existed in three).

`tests/test_update_channel.py` pins all three paths, including the one that
must not change: a normal install still reaches GitHub through the old
updater.

## 17.6.4

### A preset range now means the same period for every device on the chart

"Last 30 days" was anchored on each device's **own** newest row. A device
that stopped reporting months ago — a plug you unplugged, a meter you
moved — therefore got the 30 days before *its* last row, and the chart's
x-axis became the union of all those windows. On the install this was
found on, a 30-day request returned 784 hourly buckets spanning nine
months: every value correct, and the picture useless. The real 30 days sat
squeezed into the right-hand quarter, with a lone block of bars from
January at the far left, and it read as "my whole history is gone".

The anchor is still the newest row rather than the wall clock, and that is
deliberate: a system that has been off for a day should show its last 30
days of data, not 30 days of emptiness. What changed is that the anchor is
now the newest row across the **selected** devices, so one chart covers
one period. A device with nothing to show in that period simply has no
bars — which is the honest answer, and makes "nothing since January"
visible instead of smearing the axis across the year.

Asking for such a device on its own still shows its last recorded days,
unchanged.

`tests/test_plots_window_shared.py` pins it. Counter-tested against the
previous code: a two-day request there came back 97 buckets wide starting
seven months earlier.

## 17.6.3

### The live view no longer freezes silently when a device stops answering

A device can stop answering in two very different ways, and the live
poller only handled one of them.

When a device **refuses** the connection it answers fast: the request
finishes inside the window the poller waits, the failure is counted,
logged and backed off. That half always worked.

When a device's packets simply **vanish** — a wrong route, a VPN down, a
switch unplugged — the request never finishes inside that window.
`as_completed` raised `TimeoutError`, the outstanding requests were
abandoned without ever being looked at, and because nothing had been
counted the device was due again on the very next tick. Measured on
17.6.2 with four unreachable meters: four new requests every second
indefinitely, a thread-pool backlog growing by about 2.4 per second, no
backoff whatsoever — and **not one line in the log**.

Two consequences, both bad, and the second is the one that costs data:

- Nothing says anything is wrong. The dashboard keeps showing the values
  from the moment the network broke, which to anyone looking at it reads
  as a live reading.
- The backlog makes the freeze permanent. After a long outage the worker
  threads are still working through a six-figure queue of stale requests
  when the network comes back, so no fresh sample arrives for hours
  after the network is fine again.

The poller now keeps **at most one outstanding request per device** and
accounts for every one of them, whenever it finishes. A request that has
not come back within the HTTP client's own worst case is reported and
backed off, while its entry is kept so a stuck worker can never be
joined by a second one for the same device. The first failure is always
logged and then at most once a minute; a device coming back is logged
too.

Measured with four black-holed meters over 24 s: 16 requests instead of
96, no backlog instead of one growing steadily, four log lines instead
of none, and fresh samples within one backoff window of the network
returning. `tests/test_live_poller_outage.py` pins all of it, and uses a
mock that accepts the connection and then stays silent — a mock that
refuses the connection would exercise the half that was never broken.

Behaviour while everything is reachable is unchanged, including live
latency: a healthy device's sample still lands inside the same tick.

## 17.6.2

### Fixed
- **Two minus signs in one document.** On the live solar report the balance read `Netzsaldo -2,09 kWh` with a hyphen while the card above it read `−27,6 %` with a real minus (U+2212). The cards had used the proper glyph all along; the number formatter and the device table's delta column had not. All of them now do.

### Added
- A check that rejects a hyphen standing directly before a digit anywhere in the drawn report — time spans like `00-05` and `12:00-13:00` excepted. It found the device table's delta column, which reading the page had not.

## 17.6.1

### Fixed
- 🔴 **One number kept its English spelling.** Read off the live report minutes after 17.6.0 went out: the comparison card said `+44.6%` right next to `12,51 kWh` — two notations in the same card. The percentage in `_vergleich` was the one value still formatted with a plain `%+.1f`.

### Added
- A check that reads the *drawn* text of a German report and rejects a dot followed by one or two digits directly before a unit. The rule is deliberately narrow: a German thousands separator always has three digits (`1.633 W`) and a date never stands before a unit. Its counter-test asserts the same report in English still trips the matcher, so the check cannot quietly measure nothing.

## 17.6.0

### Fixed
- 🔴 **Every tool button ended in "Done — no files produced."** `/api/run` answers with a job ticket (`{ok, job_id}`) and does the work in a background thread; the page rendered that ticket, found no files in it and said so — while the file was being written next door. It hit all six buttons: PDF summary, per-device invoices, Excel, day report, month report and bundle. The page now follows the job to completion and shows its progress and its download links.
- 🔴 **The report was always in English**, whatever language the app was set to. `report_pdf.py` carried no translation at all — every label was an English literal — and `background.py` had *zero* translation calls, so the Telegram message and the HTML email were English too. All of it now follows the configured language in the nine languages the app supports.
- 🔴 **Numbers ignored the language.** The report wrote `1 234.56` everywhere: a dot as the decimal separator is not merely foreign in German, it is ambiguous — `1.234` reads there as a thousand. Values, shares and tariffs now use the separators of the language, in the PDF, the message and the email.
- 🔴 **`strftime("%A")` returns what the container's C locale says**, which is English. That is why a German report was headed `Friday, 25.09.2026`. Weekday and month names, the weekday axis of the monthly chart and the generated-at stamp now come from a translated table.
- 🔴 **Text was clipped mid-word in the balance block** — `77% selbst gen…`, `+0.30 kWh netto ge…`, and in English `same consumpti…`. A clipped figure is not a figure. The block now measures before it sets and falls back to a single column when two do not fit, and the label column widens to the longest name it has to carry.
- 🔴 **A KPI card never bounded its text.** `VS. STESSO GIORNO DELLA SETTIMANA` ran 33 pt past the page margin; reportlab does not complain, it simply keeps painting. Card text is now fitted to the card — smaller first, clipped only as a last resort.

### Changed
- The tools page had **four** report buttons: two that produced a file somewhere and two that downloaded one. The pair is now one: **Day report** and **Month report** hand you the PDF directly.
- Units stay as SI symbols (`kWh`, `W`, `EUR`, `ct`) in every language, so a value and the note beside it never disagree.
- The device table head of the HTML email is built once instead of being spelled out twice.

### Added
- `tests/test_digest_language.py` (57 checks) and a language section in `tests/test_report_pdf.py`: the German report must contain German and must *not* contain the words it used to, every one of the nine languages must render without a missing glyph, without running past the margin, without a clipped line, and without an unreplaced `{placeholder}` — the failure mode a wrongly named placeholder in a translation would cause.

## 17.5.1

### Fixed
- 🔴 **"PV used on site — 108 % of load."** Measured on a live solar installation the moment 17.5.0 went out. Self-consumption includes what went into the battery, the load does not, so the share was computed against the wrong denominator. It now reports the PV that actually served the load (self-consumption minus battery charging) and no share can exceed 100 %.
- 🔴 **"Battery discharged — 35 % round trip."** Discharged ÷ charged over a single period is not an efficiency: what goes in today comes out tomorrow. A battery that ends the day fuller than it started looked like a broken one. The line now states the net energy stored over the period (`+7.97 kWh stored net`).
- 🔴 **"Tenant circuits 12.51 kWh / Own consumption 0.00 kWh"** on an installation where every circuit is assigned to a billing unit (an owner who lists their own flat as one). A split with nothing on one side describes the configuration, not the electricity — both lines are now shown only when there is something on both sides.
- Long notes in a two-column block could be clipped mid-word where the value next to them was wide; the text is now short enough to fit the column it is given.

### Added
- `tests/test_report_pdf.py` checks the balance block for any share above 100 % by reading the *numbers actually drawn* rather than matching wording, so the same class of bug cannot return under a different label.

## 17.5.0

### Fixed
- 🔴 **The daily and monthly report added up every meter, so on an installation with solar the figures were wrong.** The total was a plain sum over every configured device — which counts a sub-meter that sits *behind* another meter twice, counts a PV series (generation) as consumption, counts the grid meter (the supply) as a load, and mixes a tenant circuit into the owner's total. `household_keys()` had stopped exactly this double count on the Costs tab in 16.57 ("a 1 960 W water heater behind a 2 281 W house meter made the total read 4 288 W instead of 2 327 W"); the reports never got that fix. On a grid-only home with no sub-metering the naive sum happens to be correct, which is why it survived. Measured on a modelled solar house — grid meter, PV, battery, tenant circuit and a wallbox metered behind the house meter — the old total read **37.0 kWh against a real 16.5 kWh**, and the cost **11.10 EUR against 1.55 EUR**, because generation and double counts were all charged at the full consumer tariff.
- 🔴 **`compute_balance()` ignored a battery measured by a Shelly.** It resolved the battery series on its own instead of asking `_resolve_source_keys()` like the rest of the module, and only read it when an *external* PV source had mapped a battery entity. A battery named in `SolarConfig.battery_device_key` was therefore honoured by the CO₂ chain and by the owner cost share, but invisible to the balance: `has_battery` stayed false and the total load was short by (discharge − charge). All four source keys now come from one resolver.
- 🔴 **Text was drawn past the right edge of the page.** `hinweis()` never wrapped — reportlab does not complain, it simply draws past the margin, so a long footnote came out as a cut-off sentence that looks fine in the source. `paare()` had the same class of bug in the other direction: the note of the left column ran into the label of the right one. Notes are now clipped to their column by *width* (the last column reaching to the page margin, not to a column width), and footnotes wrap.
- The "Analysis" heading could end up alone at the foot of a page with its content on the next one — it now reserves the height of the block that follows, like every other section.

### Added
- **Download a report instead of waiting for one.** `GET /api/report/daily.pdf` and `/api/report/monthly.pdf` build the document on demand and return it as a file; `?date=YYYY-MM-DD` picks an older day or the month containing that day. Two buttons in Settings → Tools do it from the browser. It is the same builder and the same PDF the scheduled digest sends — a download that produced different numbers would be a second source of truth, which is the mistake this release removes.
- **An energy balance section in both reports.** Drawn from grid and fed into it with the money each is worth, PV produced and how much of it was used on site, battery charged and discharged with state of charge, self-sufficiency, the grid-served share of the owner's energy, and tenant circuits billed at the full tariff kept apart from the owner's own consumption. The section appears only where those meters exist — an installation with consumption meters alone keeps the report it had.
- **Every report says where its headline figure comes from**: the metered supply balance (grid drawn − fed in + PV − charged + discharged), or the sum of the metered circuits, each counted once. Meters deliberately kept out of the total are named with their reason, and the report states how much of the balance the metered circuits actually cover — a circuit reading more than the supply side carries is reported as a finding, not dressed up as a coverage figure.
- `services/energy_balance.report_consumption()` — one entry point for consumption, owner/tenant split and cost in a report period, so the digest text, the digest PDF and the manual export cannot drift apart again. Manual exports from Settings → Tools now use it too, replacing a third PDF that had its own per-device numbers.
- `tests/test_report_balance.py` — models both installations (a solar house with every trap at once, and a grid-only house whose meters hang off a main-meter id rather than a device) and measures each assertion against a reproduction of the old naive sum, so the grid-only numbers are proven *unchanged* and the solar ones proven corrected.
- `tests/test_report_pdf.py` gained a check that nothing is drawn past the page margin, with a counter-test proving the check catches a deliberate overflow.

### Changed
- Cost in a report is now the chain-aware figure the Costs tab has used since 17.1: with a grid meter it is the meter's net position (drawn × tariff − fed in × feed-in rate), the figure a utility bill is built from; without one it is the circuits priced by their grid-served share, with tenant circuits always at the full tariff. It used to be consumption × tariff on the inflated total.
- The hourly profile, the seven-day trend, the 30-day average, the month projection and the spot-price comparison all follow the corrected consumption, so the chart and the headline figure can no longer disagree.

## 17.4.0

### Fixed
- **The PDF report was unreadable, not just plain.** It was the Telegram message drawn into a PDF canvas line by line, and that destroyed the part it existed for. The "24h profile" mixes U+2588 (full block) and U+2591 (light shade); base-14 Helvetica carries neither, so reportlab drew the *same* black rectangle for both — 0.15 kWh and 1.72 kWh came out identical, and the chart carried no information at all. The subscript in CO₂ and every symbol below U+FFFF (⚡ ⏰ ➡) went the same way, because the old filter removed only codepoints *above* U+FFFF.
- Missing spaces around the currency symbol ("2.41 €(87%)", "-1.19 €vs. fixed") and lost indentation: every line was passed through `.strip()`.
- The footer appeared only on the page where the text happened to end, and there were no page numbers.

### Added
- **A typeset daily and monthly report.** Masthead, eight headline figures, a vector load profile with the base load marked and night hours set apart, a device table with drawn share bars, an analysis block, a seven-day trend, and an appendix with the hour-by-hour table and one profile per device. Every bar is a drawn rectangle, so it renders in any viewer — no glyph can go missing.
- **More to read in it:** base load as a *share* of the day (147 W is 42 % of a frugal day — the watt figure alone says nothing), day/night split, peak-to-average ratio, effective price paid against the spot price for the same consumption, comparison against the 7-day and 30-day average, and per-hour cost.
- `tests/test_report_pdf.py` — checks that every character actually drawn has a glyph in the font in use, that different values produce different bar heights, that the footer and page number appear on every page, and that degenerate data (no devices, all zeros, missing comparisons) still produces a document.

### Changed
- Telegram and the HTML mail are unchanged; the text chart is right in a chat window and was never the problem.

## 17.3.2

### Fixed
- **Heatmap clipped behind a scrollbar on large screens.** The hourly table computed its width in pixels from the tab width, ignoring card padding and cell spacing (and, in the Aurora skin, a generic table-cell padding), so hour 23 sat behind a horizontal scrollbar. The table now fills its card with a fixed layout and keeps its cells square.
- **Heatmap on phones turns portrait.** When the year would need less than 10 px per week, the calendar runs downwards (weeks as rows, weekdays across, month names in front of their first week) and the hourly pattern turns too (hours downwards, weekdays across) — no more sideways scrolling. Wide screens keep the landscape layout.

## 17.3.1

### Fixed
- **Twitching progress strip.** While the tabs were being warmed up in the background, the strip at the bottom flipped between the sliding "Loading…" animation and the percentage bar after every single tab (fourteen times per batch, ~50 ms apart). It now stays a steady percentage bar for the whole batch, only writes what actually changed, and fills to 100 % before it fades.
- Bars that are rebuilt on refresh (battery state of charge, goals, standby detection, anomalies) no longer replay a 0 → value animation each time the tab refreshes.

## 17.3.0

### Added
- **Double-click any chart to view it full screen** on the Solar, Battery, Forecast, Standby and Goals tabs (double-tap on touch screens). The chart is redrawn at full size — not scaled up — so labels and lines stay crisp; it keeps updating while open. Close with ✕, Esc or by leaving the tab.

## 17.2.2
### Added
- Browser tab icon on every page (dashboard, plots, login, setup, settings) —
  the same ⚡ that already served the home-screen widget.

## 17.2.1
### Fixed
- Live energy flow: when the tenant meter reads more than the supply meters
  carry (two measuring systems), the owner circuits kept nothing to split
  and fell to the grid mix — they now keep the house mix.

## 17.2.0
### Changed — the tenant's own bus
- **A grid-parallel tenant never draws from the battery.** The one-bus chain
  of 17.0 gave every circuit the same hourly mix, so a tenant meter that sits
  right behind the utility meter was credited with the owner's storage
  ("battery 77 %"). The chain now gives such a tenant its own bus, the rule
  the tenant plots and the live tile have used all along: per hour the tenant
  gets the PV surplus that spilled past the whole house
  (`max(0, tenant − import − discharge)`), the rest is a grid kWh; owner
  circuits get the remaining PV, the remaining import and the whole
  discharge. The house is the two buses together, so owner + tenant = house
  stays an identity. This is an attribution rule: when the utility meter
  imported less than the tenant drew beyond its surplus, that kWh is still
  billed to the tenant as grid — the storage is the owner's.
- Every figure follows: the Energy flow consumers, the CO₂ tab (tenant share,
  24 h bars, live rates), the Costs tab, the Plots grams, the heatmap, the
  MQTT live rate and `/api/co2_live`.
- New setting `solar.battery_feeds_tenants` (default off, the wiring above).
  Switch it on for a tenant that hangs behind the house bus and shares its
  mix like an owner circuit — the 17.0 behaviour.
- The Energy flow legend names the tenant rule when it applies.

### Fixed
- **Energy flow showed 0.00 kg CO₂ for a home without a grid meter.** The
  consumers on that tab carried their grams, but the house figure came from
  the supply chain, which has no hours when neither a grid meter nor PV is
  configured — so it stayed at zero, and so did the g/kWh next to it. The
  house figure of a grid-only home is now the sum of its consumers, the same
  number the CO₂ tab reports for the property. A test pins the identity.

## 17.1.2
### Fixed — the sixth grid-mix path
- **The CO₂ tab's live table was overwritten every second with grid-mix
  figures.** `/api/co2_live`, which refreshes that table once a second, still
  priced every device — the grid meter included — at the grid mix, replacing
  the one-bus rates the tab had rendered a moment earlier. It now answers with
  the same rule as everything else: consumers only, net of a child wired
  behind them, at the house mix of this instant. A test now pins it.
- The Battery tab's badge says *measured* when the curve ends on a stored
  measurement, not only when a live SOC entity is configured.

### Added
- `scripts/simulate_dataset.py` builds a complete simulated installation (60
  days: 9.8 kWp roof, 10 kWh battery, house, tenant flat, 11 kW wallbox,
  signed grid meter, measured SOC, hourly grid intensity, and the house's
  switching fed through the NILM learner) through the app's own storage layer
  — for screenshots and manual testing without any real installation.
- README: screenshots of the CO₂ origin table, the Solar tab, the energy flow,
  the solar outlook and the Battery tab (desktop, light and phone), all from
  the simulated installation.

## 17.1.1
### Fixed
- **Energy flow "now" mode still rebuilt the diagram on two of five
  refreshes**: the dot speed classes were scaled to the largest live flow, so
  a house drawing 20 W more reclassed every edge, and a flow hovering at a
  class boundary flipped back and forth. The scale is now a 1-2-5 step above
  the largest flow, an edge keeps its class while it hovers within 5 % of a
  boundary, and flows under 15 W (0.005 kWh) do not exist for the shape. Ten
  live refreshes replayed: one draw, nine in-place updates.

## 17.1.0
### Fixed — tabs no longer twitch
- **Periodic refreshes rebuilt whole tabs although nothing visible had
  changed.** The gate that skips a re-render compared the raw payload, and
  three payloads differ on every fetch: the Solar tab carries the second its
  forecast was computed, the Energy flow carries the moment the range ended
  and a month total growing by a watt-hour in its third decimal, and the Energy
  flow's "now" mode ran two refresh timers at once — so the Solar charts were
  redrawn every 5 s and the flow diagram, with every running dot reset to its
  start, every 2–3 s. The gate now ignores timestamps of computation and folds
  numbers to four significant digits, i.e. to what any tile or axis can
  print; measured on a live installation the Solar, Energy flow and Goals
  panes went from 3–4 full rebuilds per 12 s to none.
- **Energy flow patches in place.** When the picture keeps its shape (same
  edges, same speed classes, same consumers), a refresh only moves the numbers
  and line widths; the SVG and its animations stay. A shape change still
  rebuilds. "Now" mode refreshes through its own 5 s chain only.
- **CO₂ tab: the live mix bar and the appliance chips on the Live cards are no
  longer rebuilt every second** — their segments are resized and the chips
  replaced only when they differ.

### Added — Battery tab
- **Last 24 hours**: charge and discharge power minute by minute with the
  state of charge on the right axis.
- **Charge history** with day separators, 0/50/100 % grid, lowest and highest
  point; the integrated stretch is dashed, the measured one solid.
- **Day by day (30 days)**: charged from the sun / from the grid stacked
  against discharged, with the day's SOC range; average in/out per day as a
  share of the capacity, biggest day, days with grid charging.
- **Rhythm of the day**: average charge/discharge per hour of the day with the
  mean SOC curve, plus when the battery is typically full and typically empty.
- **Cycles & use**: full cycles with a per-year estimate, average depth of
  discharge, throughput per day as capacity turnover, share of time full
  ("surplus had nowhere to go") and empty ("the house ran on the grid"), and a
  table of the last cycles.
- **What the battery earns (30 days)**: grid power replaced, feed-in given up
  for the PV charge, grid charging paid, net benefit, per kWh delivered and a
  seasonally weighted yearly estimate — the same prices the Costs tab uses.
- **The measured state of charge is now stored** (once a minute, in the
  `battery_state` table that existed but was never written). From the first
  row on, history, cycles and efficiency are readings; the stretch before it
  stays integrated and is pinned to the first measurement.

### Fixed — cycles
- **Cycle detection ended a cycle at the first idle minute after the discharge
  began**, so a battery that paused for one minute "completed" a cycle with
  0.002 kWh discharged and 0 % efficiency, and no round trip ever counted as
  measured. Cycles are now trough → peak → trough on the SOC curve with a
  hysteresis equal to the minimum depth, an evening dip is not a turning point,
  and the round-trip efficiency is corrected for what is still inside when the
  second trough sits higher than the first. Efficiency is reported as measured
  only on a measured curve — the integrated one is built from the same power
  with the configured efficiency and can only echo the setting back.

## 17.0.0
### Changed — one rule for every CO₂ figure
- **Every consumed kWh is charged the mix of its hour — grid, PV or battery —
  everywhere.** Before, the CO₂ tab's totals honoured the generation chain
  while five other places multiplied a device's kWh by the grid mix regardless
  of where the energy came from: the per-device 24 h bars and live rates on the
  CO₂ tab, the Costs tab's device rows, the Plots CO₂ curves, the heatmap's
  CO₂ mode and the MQTT `co2_g_per_h` sensors. A house running on its battery
  at night scored 500 g/kWh there. Measured on a solar home with storage: the
  three consumer rows summed to 119 kg for the month where the house's own
  footprint was 28 kg. The new supply chain (`energy_balance.build_supply_chain`)
  is the single source every path reads: within one hour the house is one bus,
  owner and tenant circuits alike carry the same mixture, so tenant + owner =
  house and the device rows add up to the headline.
- **A battery kWh now carries what was put in.** Stored energy keeps its
  origin — PV at its manufacturing factor, or the grid mix of the charging
  hour, both net of the round-trip losses — and the storage adds its own
  manufacturing footprint per delivered kWh (new setting
  `battery_manufacturing_g_per_kwh`, default 20 g: ~75 kg CO₂e per kWh of
  capacity over ~4 000 cycles). The old all-in `battery_embodied_g_per_kwh`
  (60 g) is no longer used; a PV-charged kWh now lands at ≈62 g, a grid-charged
  one at the grid mix.
- **The tenant is on the same bus.** A grid-parallel tenant circuit was charged
  the full grid mix for hours in which the house drew nothing from the grid;
  it now sees the hour's real mixture, so a surplus hour lowers it to the PV
  factor and a battery night to the battery's figure — never above what the
  whole house emitted.
- **Feed-in is charged nothing and credited separately.** "Avoided by solar"
  counts own use (PV direct + battery) against buying it from the grid;
  "Avoided in the grid" counts the exported surplus displacing grid power
  elsewhere. The Solar tab used to count all production, the CO₂ tab only own
  use — both now show both, labelled.
- **Costs summary counts consumers only, each meter once.** With the house
  wired behind the grid meter, the summary dropped the house and summed the
  signed grid meter instead (a solar home read 23 kWh for the year and 100 for
  the month); a parent shown net of a flagged child is net in kWh, € and CO₂.

### Added
- **CO₂ tab: "Origin & manufacturing"** per today / week / month / year — a
  stacked origin bar, the kWh, factor and kg of every source, the fed-in row at
  0 g, avoided own-use and avoided-in-grid, owner/tenant with their g/kWh, and
  a plain-language "how this is calculated". A 24 h origin chart (grid / PV /
  battery grams per hour), per-consumer bars stacked by origin, and the live
  rate table on the mix of this instant with a mix bar.
- **Solar tab rebuilt.** Where the roof's energy went and what served the
  house (two flow bars), autarky, self-consumption rate, savings, revenue, grid
  cost, today hour by hour (PV area, load line, battery and grid bars), the
  last 30 days / the period's days stacked into direct use, battery and feed-in
  with grid import below the line and the autarky curve, this year month by
  month, a battery card (charged, discharged, from the grid, cycles, round
  trip), the CO₂ card with the CO₂ tab's own figures, records (best day, peak
  power, grid-free days) and economics with a season-adjusted annual estimate,
  payback and CO₂ payback when kWp, investment and installation year are set.
- **PV forecast without panel data.** Open-Meteo irradiance for the past two
  weeks calibrates the roof on its own measured output (kWh per kWh/m², with an
  hour-of-day correction); applied to the 7-day irradiance forecast and run
  through a simulation of the house's typical day with the battery
  (capacity, rates, efficiency) it yields expected PV, direct use, charge,
  discharge, import, export, autarky, cost and revenue per day. Shown on the
  Solar tab and, with a 30-day horizon and the month-end projection (weather
  days, then the roof's recent average bent by the seasonal share of the
  month), on the Forecast tab. `/api/solar_forecast`.
- **Energy flow tab redesigned.** An SVG hub diagram: PV, battery and grid on
  one side, the house with its autarky ring in the middle, every consumer on
  the other; line width = energy, dots run with the flow (respecting
  reduced-motion), a "Now" mode in watts refreshing every 5 s plus today /
  yesterday / week / month / year, a KPI strip and a consumer list with each
  circuit's origin split. Responsive: a vertical layout on phones.
  `/api/energy_flow`.
- **Battery tab: where the stored energy came from** — charged from the sun vs.
  the grid over the window, what a kWh out carries, what the battery avoided.
- **Charge curve legend shows kWh per source**, not minutes; the minutes moved
  to the tooltip. The curve payload carries `kwh` per source, integrated on
  the same attributed samples as the bands.

### NILM
- **A step has to hold before it counts.** The detector fired on every 50 W
  flicker at a 1 s poll — a modulating inverter produced thousands of
  "appliances" a day; a step is now confirmed over three readings and a spike
  that reverses within them is dropped.
- **Starts are paired with stops** (same circuit, same size ±25 %, within a
  day) so every pattern has a measured run length and a starts-per-day rate.
- **Classification on size, run length, rhythm and time of day**, not on
  wattage alone. A 65 W step used to be a fan because 65 sat in the middle of
  the fan's range; a fridge is now recognised by its 15–30 min runs 20–40 times
  a day around the clock, a kettle by its three minutes at 2 kW, a light by its
  evening hours. Fans and air conditioners carry a low prior. When no candidate
  is convincing the pattern is named honestly ("Small load ~55 W") with the
  candidates and their scores listed instead of a wrong name.
- Supply meters (the grid connection, PV, battery series) no longer feed a
  learner — their steps are the weather. A wallbox circuit treats 1.2–11 kW
  as the car (single-phase surplus charging included). New signatures:
  circulation pump, dehumidifier, well/garden pump. Patterns recorded before
  this version are discarded and learned afresh.

### Notes
- Every new string exists in all nine languages.
- `hourly_energy` data is unchanged; all views recompute from it.

## 16.88.0
### Fixed
- **A charge that was still settling on a car app's last poll is no longer
  lost.** The link withholds a charge until it has been over for the settle
  window, and a poll with `since` asked for charges that *ended* after that
  moment. Both together dropped exactly the charge the day-window overlap was
  widened for: ended a minute before poll 1 → withheld; poll 2 asks since
  poll 1 → ended before it → never offered again. At a 30-minute poll two
  charges in three went that way. `since` now reaches back over the settle
  window plus an hour; the reader files by id, so the overlap costs nothing.

## 16.87.0
### Added
- **A word for the companion app.** Settings › About now carries one sentence
  and a link to the EV Charge Tracker — the other half of the wallbox link
  this version already speaks: it keeps a car's charges, trips and costs and
  pulls the measured kWh of every home charge from here, split into sun,
  battery and grid. Same author, free, self-hosted. In all nine languages.

## 16.86.0
### Changed
- **The charge curve no longer depends on the solar equipment.** A house with
  no PV and no battery got no curve at all — yet the wallbox meter had recorded
  every minute of every charge, and that course is what the owner came for.
  What the supply meters decide is the *colouring*, not whether there is a
  picture. Such a house now gets the full curve in grid red, and so does the
  car app that pulls it over the link.

  The payload says which of three statements its bands make, so nobody has to
  re-derive it:

  | `split` | means |
  |---|---|
  | `measured` | supplies were metered and attributed — sun / battery / grid as before |
  | `grid_only` | no PV and no battery in this house: every watt came off the grid. Not a guess about the weather — there is no second source to have drawn from |
  | `unknown` | generation exists but nothing covers this window: the course is handed over, the bands stay empty and every point is marked unmeasured |

  For the same reason a house without generation now reports its charges as
  grid energy over the link instead of three nulls, and `info` carries the new
  `source_split` field. A house that *has* PV still reports `null` where
  nothing was measured — "no sun measured" and "no sun" remain different
  statements.

### Fixed
- **The kW axis of the charge curve no longer cuts its own labels in half.**
  The left gutter was a fixed 34 px — enough for "9.9 kW", not for "11.8 kW",
  so a charge that pulled eleven kilowatts was labelled 1.8. The gutter is now
  measured with the font the labels are drawn in. Same in the car app's copy of
  the chart. And a band that is zero everywhere is no longer filled at all: an
  invisible zero-height fill still put a colour on the canvas for a source the
  house may not have.

## 16.85.0
### Added
- **The charge log can be handed to a car app.** Two programs know half of a
  home charge each. A car app knows *which* car was plugged in, what its state
  of charge did and how far it then drove; this analyzer knows how many
  kilowatt-hours went through the wallbox and — where a grid meter and a PV or
  battery series cover the window — how many of them came from the sun, from
  the house battery and from the grid, and what that cost. Neither can work out
  the other's half.

  New read-only endpoints under `/api/v1/ev/`:

  | route | answers |
  |---|---|
  | `info` | which wallbox this is, which supply meters exist, the tariff, the settle window |
  | `charges` | finished charges — kWh, the split into sun / battery / grid, cost, coverage |
  | `curve` | one charge as the very curve the EV-Log tab draws |

  Four decisions worth naming, because each one is a way this could have gone
  wrong quietly:

  * **Pull, never push.** The reader asks; this side answers. A push would have
    to guess whether the other end is reachable, keep a queue, retry — and write
    into a database it cannot see. The reader owns the matching, because only
    the reader knows which car it is.
  * **A key of its own.** `ev_charging.link_token` opens `/api/v1/ev/*` and
    nothing else, and never sets a browser session. Handing it to another
    program does not hand over the installation. An empty token is never opened
    by an empty header — both sides blank would otherwise have compared equal.
    The switch and the key are enforced by the link itself, not only by the web
    layer's auth guard: an installation with no web token registers no guard at
    all, and the link would then have answered whether or not anybody had
    switched it on. A switch that changes nothing is worse than no switch.
  * **Only settled charges.** While a car is still drawing, the log keeps
    extending the entry and its id moves with the window; a reader that fetched
    mid-charge would file the same charge twice once it ended. A charge is
    offered after `link_settle_minutes` of silence (default 20), and the ones
    held back are *counted* in the answer rather than silently missing.
  * **An unmeasured charge says so.** Where no supply meter covers the window
    the three shares come back as `null`, not `0.0` — a zero would read in the
    other program as "charged at night", when the truth is "nobody measured".

  Everything served here is produced by the same `ev_sessions` /
  `ev_charge_curve` code the EV-Log tab is drawn from, so the two cannot drift
  apart. Off by default; the switch in Settings brings its own key.

  Measured: `tests/test_ev_link.py`, 43 checks, each rule from both sides — the
  door opens for the right key *and* stays shut for every other one, a finished
  charge is offered *and* a running one is not. Proven against a real reader as
  well: the link token opens `/api/v1/ev/*` and is refused (401) at
  `/api/settings`, while no token and a wrong token are refused everywhere.

## 16.84.0
### Fixed
- **The live poll rebuilt the entire history once a second.** Reported as "it
  loads forever and never finishes". Measured against a running installation,
  read-only:

  | endpoint | time | answer |
  |---|---|---|
  | `/api/version` | 0.14 s | — |
  | `/api/nilm_status` | 0.50 s | in-memory only |
  | `/api/state` | 3.5 – 7.5 s | **3855 bytes** |
  | `/api/solar` | 15 s | 789 bytes |
  | `/api/history` | 12 s | 374 KB gzipped |
  | `/api/battery`, `/api/goals` | > 60 s | — |

  The tiny answers rule out payload size and the fast endpoints rule out a
  stuck web layer, so the time was inside the handlers. `/api/state` reads
  nothing but the newest sample per device — yet it took a full snapshot of the
  live store, which turns **every** point of **every** ring buffer into a
  twenty-two-field dictionary. On a two-hour window at one sample a second
  across several meters that is on the order of a million float conversions,
  once a second, for every open browser. The process was never idle, so
  everything else queued behind it.

  The store now offers the newest sample per device on its own. On a machine
  where the full snapshot of that shape costs 51 ms, the new call is under
  0.05 ms.

- **The history endpoint threw away three quarters of what it had just built.**
  It kept roughly 700 points of the older window plus the last twenty minutes
  in full — but only after every point had already been turned into a
  dictionary. The thinning now happens inside the store, on the stored samples.
  The selection rule is unchanged, down to the stride.

## 16.83.0
### Fixed
- **The Live header said "0 % solar share" while the roof was making 1.2 kW.**
  Both statements were true about different things. The header was showing the
  *tenant's* share, which answers a different question: a tenant circuit is
  served last and never touches the battery, so it is green only while the
  property actually **exports**. With the house importing even a few watts that
  is zero by definition — and photovoltaic production does not enter that
  formula at all.

  The header now shows the **household's** share: the power the roof is serving
  to the house right now (production minus what is exported and what goes into
  the battery), against everything currently feeding the house. Battery
  discharge counts towards the load, never towards the solar share — it is
  stored sunshine, not sunshine now, and the CO₂ attribution keeps the two
  apart for the same reason. With nothing drawing, the card shows nothing: a
  share of a zero load is undefined, not zero.

  The tenant's share keeps its meaning and gets **its own card**, named for
  what it is.

- **"PV now" could only ever show 0 W.** It summed a power field over the
  device list of `/api/solar` — a list that carries the house, the grid meter
  and the tenant, but not the PV meter, and no power field on any of them. It
  now reads the live meter, the same source the PV strip below it draws, so the
  two can no longer contradict each other on the same screen.

- **A fraction was printed as a percent.** The "Drawing now" card rendered the
  0..1 share directly, which would have read "1 % from the roof" for a house
  running three quarters on solar. Invisible until now, because the value it
  was reading was always exactly zero — one fault was hiding the other.

## 16.82.1
### Fixed
- **The invoice address could be typed but never saved.** Settings → Invoicing →
  *Issuer address*: enter an address, save, and the previous value comes back.
  It had never worked — on a fresh installation the field silently kept the
  built-in example address.

  The settings page edits one textarea, `billing.issuer.address`; the config
  model stores `address_lines`, a list. The settings dump emits **both**, and
  `PUT /api/settings` deep-merges the incoming keys into that dump — so after a
  save the object holds the new `address` beside the **old** `address_lines`.
  The parser read the list first and only fell back to the string when the list
  was absent, which after the first dump it never is. The typed text reached
  `config.json` and was dropped on the reload that follows every save.

  An `address` string, when present, is now the authoritative one: it is what
  the user last saw in the field and edited. This round-trips exactly — the
  dump joins the lines with a newline and the parser splits on the same
  newline — and a config written by hand with only `address_lines` still works.
  The same applied to the customer address and is fixed with it.

### Tests
- `tests/test_billing_address_roundtrip.py` — five tests through the real
  save/load pair and the real settings dump, not a re-implementation of the
  merge: a typed address survives the first save and a second edit, three lines
  stay three lines, saving an unrelated field does not wipe the address, and a
  hand-written `address_lines` config is still honoured.

## 16.82.0
### Changed
- **The EV log's month presets are now whole calendar months, and the running
  month has its own button.** "Month" was a rolling 30-day window: asked for
  the last month on 7 September it answered 8 August – 7 September, a period
  that belongs to neither month. The bar now reads **Week · This month ·
  Previous month · 3 months · 6 months · Custom**, and every month preset
  starts on a 1st and ends on a month's last day:

  | Preset | on 7 September 2026 |
  |---|---|
  | This month | 1 – 7 September |
  | Previous month | 1 – 31 August |
  | 3 months | 1 June – 31 August |
  | 6 months | 1 March – 31 August |

  No preset reaches into the running month except the one named after it, so
  two periods never show the same day twice. The ranges are built the same way
  the tenants tab builds its invoice periods (`new Date(y, m, 0)` — day 0 of
  the following month), so both sides agree on what a full month is.

  The overview now names the period the way a person would — "September 2026",
  or "June – August 2026" for a run of whole months — instead of "last N days".

  The daily-energy heatmap is anchored on the **end of the selected period**
  rather than on today. With a period that lies entirely in the past, a grid
  counted back from today would have been empty. Its dates now also follow the
  page's language rather than the browser's, like the rest of the tab.

  Week and Custom are unchanged: the week is still a rolling 7 days, and a
  custom range is still whatever two dates you pick.

## 16.81.0
### Changed
- **The EV log's period bar now offers named periods instead of raw day
  counts, and lets you pick your own range.** It read `7d · 30d · 90d · 1y`;
  it now reads **Week · Month · 3 months · 6 months · Custom**. "Custom"
  reveals a From/To pair of date fields — the same shape the tenants tab
  already uses for its invoice period — and the overview headline then names
  the two dates instead of saying "last N days".

  `/api/ev_sessions` accepts `?start=YYYY-MM-DD&end=YYYY-MM-DD` alongside the
  existing `?days=N`, and reports the resolved range back as `window_start` /
  `window_end` so the page can tell a chosen period from a rolling one. A
  half-filled, reversed or unparsable range falls back to the rolling window
  rather than returning nothing. The end date is inclusive.

  The two window shapes cache differently and are keyed accordingly: a rolling
  window moves its start every second, so it is keyed by its *length*; an
  explicit range has fixed bounds and is keyed by those. Keying both the same
  way would have served one window's data for the other.

  All eight new labels are translated in all nine shipped languages.

### Fixed
- **The EV log's response cache never hit once, so the tab recomputed from
  scratch on every single request.** Measured on a live installation:
  `/api/ev_sessions` took **9.92 / 3.07 / 3.53 s** over three consecutive
  requests, while `/api/goals` went 3.32 s → **0.05 s** on its second and
  `/api/battery` 1.70 s → 0.15 s. On the dashboard's serial tab prefetch the
  EV log alone was about a third of the whole wait — and on a phone, where the
  page is dropped from memory constantly, that wait is paid again on every
  visit.

  The cache is keyed on a freshness token that folds in a fingerprint of the
  wallbox's live-store tail, so that a charge in progress always recomputes.
  But the live store is fed by the poller, not by the car: an idle wallbox is
  still sampled every ~2 seconds and reports 0 W. Counting those points moved
  the token on every call, and the cache was thrown away each time for a
  reading that cannot change any result.

  The fingerprint now counts only samples at or above the configured detection
  threshold — the same threshold the session detector itself uses, so both
  agree on what "charging" means. A sample below it can neither start nor
  extend a session, so no output changes; the cache simply survives.

## 16.80.1
### Fixed
- **The Aurora "right now" panel counted the grid meter as if it were an
  appliance, and dropped the house meter that hangs off it.** On an
  installation with PV, a battery, a signed grid meter, a house meter wired
  behind that grid meter, a wallbox behind the house and a grid-parallel
  tenant, the panel read **35.0 kWh / 2.80 €** on a day the household had
  really used **47.7 kWh for 2.04 €**.

  Two mistakes compounded. A grid meter is a *source*: it reads the net
  exchange with the public grid — import minus export, after PV and battery —
  which is nothing like what the house consumes; it was nevertheless summed
  into the household draw. And because the house meter names the grid meter as
  its parent, the sub-meter rule then skipped the house as "already inside the
  parent" — so the single largest consumer fell out of the total entirely.

  The grid meter is now excluded from the draw whenever the installation has
  generation (a PV or battery role). Without PV or a battery the grid meter
  *is* the house meter, so it stays in and anything metered behind it is
  skipped exactly as before; an installation that meters nothing but its grid
  connection still shows that reading.

- **A net-displayed meter added its child on top of an ancestor that already
  contained it.** `counts()` only looked one level up: a house shown net of its
  boiler (`subtract_from_parent_display`) let the boiler be added to the grid
  meter that already included it — 4 287 W on a house drawing 2 327 W. The rule
  now follows the whole cascade.

- `tests/test_aurora_hero_sum.py` executes the real `aurora.js` in node against
  real-shaped payloads. This sum had been wrong twice and reviewed clean both
  times; the source-text assertions that guarded it could not see behaviour.

## 16.80.0
### Added
- **Demo mode has a supply side now — so the EV log's source split, the solar
  dashboard and the battery tab can be tried without owning any hardware.** The
  simulated house gained a **wallbox**, a **signed grid meter** (+ import /
  − export), a **4.2 kWp PV array** and a **5 kWh battery**. PV and battery are
  written to the same synthetic series an external inverter source uses, so the
  demo exercises the real code path rather than a special case.

  The simulated month deliberately contains all three stories a source split has
  to tell apart: sunny midday surplus charges, afternoon charges that run into
  the evening (sun → battery → grid), and night charges that are pure grid. A
  demo that could only ever show one of them would prove nothing about the
  feature.

  The installation is sized to the house the generator actually produces. The
  first attempt used 9.8 kWp and 11 kWh: on a house drawing 45 W at night the
  battery never fell below 90 %, the grid never imported a watt, and every
  charge came out 100 % solar.

- **Screenshots of the charge log and the charge curve**, on the README — the
  feature had no picture at all. Desktop dark, desktop with a charge unfolded,
  light, phone, and phone with the curve open. All five come from the app's own
  demo mode, which is what the README promises of every image on it.

- `solar.battery_device_key` — name the series carrying battery power directly.
  Covers a battery measured by a Shelly, and lets demo mode show the
  battery-aware pages without pretending an inverter integration is configured.
  Falls back to the external source's synthetic series as before.

### Fixed
- **A slowly sampled installation silently lost its source split.** The gap cap
  was a flat 10 minutes, so on an installation polling every 15 minutes every
  interval was clipped from 900 s to 600 s and a fully measured window reported
  two-thirds coverage; at a 20-minute poll it fell under the coverage floor and
  the split disappeared without a word. The cap now follows the series' own
  cadence, and only a real hole still counts as one — verified from 60 s to
  30 min sampling, and that a four-hour outage still reads as an outage.
- **The EV tab mixed two clock formats.** The card header read "17:28" while the
  charge-curve axis right under it read "05:28 PM": the cards used the browser's
  locale, the axis the page language. The whole tab now follows `<html lang>`,
  which is what the dashboard documents.

### Notes
- 194 tests (from 180). New guards: the four demo series reconcile
  (`grid = load − pv + battery`) at every sample; the demo grid meter really
  swings both ways; the power factor survives a negative meter; every image the
  README shows exists and no new one is orphaned; every in-page link resolves to
  a heading.

## 16.79.0
### Added
- **Open a charge and see its curve, coloured by what fed the car.** The area
  under the wallbox curve is stacked sun / battery / grid minute by minute, so
  *when* there was grid draw is a glance rather than a calculation — including
  the case that turns out to be the most common of all: several sources feeding
  at the same moment. On a measured 3 h 15 min surplus charge: sun flowed for
  188 minutes, the battery for 137, the grid for 103, and **all three at once
  for 46 of 100 points**. The run times overlap on purpose; that overlap *is*
  the answer.

  The panel also names how long each source ran, and hovering reads out the
  exact kW per source for that minute. Stretches no supply meter covered are
  hatched, never coloured — the curve may not invent a mix where none was
  measured.

  It is the same attribution the price uses: both call one function
  (`energy_balance._attribute`), because a picture that disagrees with the
  number under it is worse than no picture. New endpoint
  `/api/ev_charge_curve?start=&end=`, capped at a three-day window and cached
  per charge. Samples are bucketed by **time-mean**, never thinned by taking
  every n-th point — thinning would drop exactly the two-minute grid bursts the
  chart exists to show.

- **A legend, wherever there is a coloured bar.** The three colours carried the
  whole meaning and only a hover title explained them: useless on a phone, and
  red against green is the one pair a colour-blind reader cannot separate. Now
  a dot-and-name key sits under the overview bar, above the charge list, and on
  every single card — following the same shape the NILM and cost donuts already
  use. Six new strings in all nine languages.

### Fixed
- **The per-instant bands now meet the load curve.** The supply meters and the
  wallbox are separate devices sampled at different moments, so at a ramp the
  bus can read 6.0 kW while the car reads 6.6 kW. That gap is measurement skew,
  not a fourth source: it is spread over the three proportionally, exactly as
  the energy totals already do. Without it the stacked area showed a hole and
  invited the reader to look for a source that does not exist.

### Notes
- The attribution now lives in exactly one function. It used to be inline in the
  integrating path; a second copy for the chart would have drifted from the
  first, and the drift would have been invisible.
- 179 tests (from 167): the curve's bands adding up to the load, curve and price
  agreeing, a two-minute grid burst surviving the bucketing, the endpoint
  refusing empty/reversed/month-wide windows, and the chart *painted* in node
  with a canvas that records what was drawn.

## 16.78.1
### Fixed
- **The source card mixed its units and lost the unmeasured energy.** Verified
  against a live installation right after the 16.78.0 rollout: one charge
  predated the PV logging, so 13.2 kWh counted in the total but had no source —
  solar + battery + grid visibly missed the total with no explanation, and the
  subtitle compared *sessions* against *charges* and read "32 of 29 charges
  measured". The count is now in the units the tab lists, and the uncovered
  energy is named: "1 of 29 charges measured · 13.2 kWh not measured, full
  tariff". New payload fields `source_pricing.entries` and
  `source_pricing.unpriced_kwh`; one new string in all nine languages.

## 16.78.0
### Added
- **The EV log now prices a charge by where its energy actually came from.**
  Until now every charged kWh was billed at the consumer tariff. On a house with
  PV that is wrong by a wide margin: a wallbox on surplus charging buys almost
  nothing from the grid. Measured on a real installation — 29 charges, 377 kWh
  over 90 days — the log showed **113.91 €** where the grid actually supplied
  about a quarter of the energy; the rest was sun and battery.

  Each charge is now split into **solar / battery / grid**, and only the grid
  part is charged. The split runs on the samples *inside* the charge, not on
  whole hours: a surplus charge follows the sun and therefore collects a larger
  solar share than the hour's average load does, and a charge that starts at
  17:50 must not be priced with the whole 17:00 hour.

  The physics is the one the Costs tab already prices every owner circuit with
  (`energy_balance.compute_grid_cost_share`), so the two tabs cannot disagree.
  Per interval, with the app's sign conventions (grid + import / − export,
  battery + charge / − discharge, PV ≥ 0):

      PV_direct = max(0, pv − export − battery_charge)   # PV that reached the loads
      pool      = PV_direct + grid_import                # the non-battery supply bus
      own_nb    = max(0, pool − tenant_load)             # a tenant is grid-parallel,
      own_total = own_nb + battery_discharge             # never battery-fed

  and the wallbox, being one of the owner's loads, takes its **proportional**
  share — the same rule every other owner circuit gets. Charging the car is not
  what made the grid import happen, and no measurement could say otherwise.

- **Two settings, under Features › EV Charging.**
  - *Surplus charging*: **Detect automatically** (default) splits by measured
    source wherever a grid meter plus a PV or battery series covers the charge
    and keeps the full tariff everywhere else; *Always split by source*; *Off —
    full tariff* reproduces the pre-16.78 numbers exactly.
  - *Value of self-produced energy*: **Free** (default, matching what the Costs
    tab already applies to owner circuits), *Lost feed-in tariff* (the
    opportunity cost, using the tariff effective on each charge's own day), or
    *Full consumer tariff*.

- **In the tab**: a "Where the energy came from" card with solar / battery /
  grid kWh, the self-supplied share and what was saved against buying it all;
  a three-colour source bar on every charge; and a *Surplus charge* badge when
  a charge bought 10 % or less from the grid.

- **An unmeasured charge is never presented as free sunshine.** A charge is
  re-priced only when the supply meters really covered at least half its
  window; otherwise it keeps the full tariff, keeps `cost_model: "fixed"`, and
  the tab says why — no meters configured, or no measurement in this window.

### Fixed
- **`/api/v1/devices/<key>/samples`, `/hourly`, `/costs`, `/spot_prices` and
  `/co2` never worked.** The route handed the v1 handlers the `Storage`
  wrapper where they expect the database, so every data endpoint answered
  `'Storage' object has no attribute 'query_samples'`. Only `/devices`,
  `/status` and `/health` responded, because they read configuration. Behind
  that sat a second one the first had hidden: the sample and hourly handlers
  put a pandas `Timestamp` into `int()`, which refuses it outright.
- **The charging-session detection cache handed out its own objects.** Copying
  the list was not enough once anything writes to a session: the first caller's
  prices were baked into the cache, so switching the pricing mode back to flat
  changed nothing until the cache expired.

### Notes
- 38 new tests (163 total): the attribution for every way a car can be fed —
  sun, battery, both, partly grid, PV going into the battery, exported PV, a
  tenant on the same bus — plus the whole endpoint on a real SQLite house, and
  the tab's JavaScript *executed* (not merely parsed) against a real payload.
- 25 new strings in all nine languages, placeholders included.

## 16.77.0
### Removed
- **The EV Chargers tab is gone.** The nearby-charging-station finder
  (OpenChargeMap lookup with radius, power and plug filters) served no purpose
  in an energy analyzer for your own house, and it was the only feature that
  asked the user for a third-party API key. Removed in full: the
  `ev_charger` service, the `/api/ev_chargers` endpoint, the pane, its CSS,
  the navigation entry, the drawer item, the detail modal, the JavaScript, the
  six template placeholders and 20 translation keys in all nine languages
  (2 716 → 2 696 keys each). `webdash.py` shrank by 263 lines.

  **Untouched:** the **EV Log** tab (your own wallbox charging sessions), the
  charging-session grouping, and the `ev_charger` appliance signature used by
  NILM detection — three different things that merely share the letters "ev".

  The timed-repaint test lost its EV exception and is now stricter: *every*
  tab on a refresh timer must gate on its payload, with no exceptions.

## 16.76.0
### Added
- **All nine languages are complete.** 557 dashboard strings × 9 languages, **0
  keys without an entry**. Before: German was done, but **157 keys existed only
  as an English literal in the code** (correct on screen, invisible to every
  guard and to the seven languages built on top of English), and Spanish,
  French, Portuguese, Italian, Polish, Czech and Russian fell back to English
  for **430 of 557 strings** — meter calibration, standby, NILM, weather,
  goals, the heatmap, the command palette and the CO₂ analysis were English on
  those pages. 3 164 translations added. A test now asserts every `t()` key
  resolves in every language **and** that no `{placeholder}` was lost on the way.

### Fixed
- 🔴 **Six of eleven test files ran nothing** when invoked directly — no
  `__main__` block, so `python3 tests/<file>.py` imported them, exited 0 and
  executed none of their 40 tests. Every file now runs its own tests either
  way; 125 pass under pytest as well.
- **The live day counter after a restart** — carried as an open question — is
  verified, not open: it loads its baseline from the same computed data the
  Costs tab uses. Measured on a live installation after six restarts in one
  afternoon: **Live 6.354 kWh vs Costs 6.349 kWh**, the 5 Wh being the live
  integration since the last settled hour. A test pins the baseline to that
  source so the two cannot drift apart again.

## 16.75.6
### Fixed
- **The same expensive answer was recomputed for every caller.** The Battery
  tab refreshes every five seconds and `/api/battery` is a seven-day
  integration, so on a live installation that second of work was redone twelve
  times a minute — while the summary panel asked for it as well. A read action
  that takes **longer than a second** is now served from a 20 s hold; anything
  faster is never cached, so nothing else changes. Which actions those are is
  **measured, not listed** — the same principle the summary panel uses for its
  own cadence. Failures and parameterised reads are never held.

## 16.75.5
### Fixed
- **The summary fired all ten sources at once and they queued on the server.**
  Measured on a live installation *after* the query fix: `/api/battery` answers
  in **0.78 s on its own** but took **10.7 s in the browser**, because nine
  other requests and the once-a-second live poll were ahead of it. The panel now
  runs them **two at a time, cheapest first** — the order comes from each
  source's own last measured response time, so it sorts itself out per
  installation with nothing configured.

## 16.75.4
### Fixed
- **`/api/battery` took 15 s because it read sixty-five columns to use two.**
  Measured on a live installation and split: the computation is **0.13 s** for
  300 000 samples — the rest was `SELECT *` over a seven-day window of a
  65-column table. `query_samples` can now be given the columns a caller
  actually reads; the battery asks for `timestamp` and `total_power`. On a
  synthetic database with only those two populated the query drops from
  **1.64 s to 0.11 s**; where every column carries values the gap is far wider.
  The Standby and Forecast fallbacks read the same wide table for two columns
  and were narrowed with it.
- 🔴 **Six of eleven test files ran nothing.** They had no `__main__` block, so
  `python3 tests/<file>.py` imported them, exited 0 and executed **none** of
  their 40 tests — a green run that proved nothing. Every file now runs its own
  tests either way; all **122** pass under pytest as well.

## 16.75.3
### Fixed
- **A slow source's card appeared a refresh too late.** Each round of the
  summary built its own context and its responses wrote into that one — but a
  source that answers slowly outlives its own round. On a real installation
  `/api/battery` takes ~16 s under load, so its card landed in a context that
  had already been replaced and only showed up on the *next* pass: measured
  **50 s instead of 16 s**. Late answers now render into the current context.

## 16.75.2
### Fixed
- **The summary dropped exactly the card the installation had.** `/api/battery`
  answers in **~10 s with a 180 KB payload** on a real house — it carries a full
  SoC history so the panel can read four numbers — and 16.75.1's 12 s ceiling
  fell over it under concurrent load, so the *battery* card was the one missing
  on the house with a battery. The ceiling is now 25 s: slow is a property of
  the installation, not a fault, and the timeout only exists so a source that
  never answers cannot leak.
- **A self-tuning cadence.** A source that answered slowly last time is not
  asked again every 15 s; it drops to 60 s. Measured from its own response
  time — nothing in the panel knows which house it is looking at. Verified:
  fast sources fetched twice in 50 s, the 10 s one once.
- 🔴 **One lock around the whole batch meant a single source that never
  answered stopped the panel refreshing at all** — the opposite of what the
  guard is for. In-flight is now tracked per source. Verified with
  `/api/goals` never answering: every other source keeps its cadence, cards
  from 1.5 s, no unhandled rejections.

## 16.75.1
### Fixed
- **The "right now" summary sat empty for six seconds on a real installation.**
  Found where it matters — a house with PV, a battery and years of history, not
  the demo. The panel gathered every endpoint before painting anything, so it
  waited for the slowest: **`/api/battery` 5.9 s, `/api/goals` 2.0 s** there,
  against ~0.1 s on the demo. A single hanging endpoint would have held the
  panel empty indefinitely. It now paints from the live state immediately and
  fills in as each answer lands, with a 12 s timeout per request. Verified in a
  browser with `/api/battery` delayed 8 s and `/api/goals` never answering:
  **4 cards after 1 second**, no unhandled rejections. While requests are still
  in flight an empty panel says nothing rather than claiming there is nothing
  to summarise.

## 16.75.0
### Fixed
- **Three tabs rebuilt themselves every few seconds for data that had not
  moved.** Reported for Energy Flow, Standby and Goals; measured with a
  MutationObserver: Energy Flow replaced its whole card container **5 times in
  12 s for 5 fetches that returned ONE distinct payload**, Standby 6 times, and
  each rebuild dragged 60–80 style writes behind it as the skin recoloured the
  fresh nodes (NILM: 2 replacements + 82 attribute writes in a single burst).
  The guard for this already existed — `_tabSkipRender`, added for the CO₂
  strip — and **three of ten timed tabs used it**. All ten do now: Energy Flow,
  Standby, Goals, NILM, Solar, Battery and the Heatmap join Costs, Anomalies
  and the EV log. Measured after: **0 replacements** on every one of them
  while the numbers stand still. Two further points:
  - the signature now includes theme, skin and language, so switching any of
    them still forces a repaint;
  - the EV tab no longer refreshes at all without coordinates — it was
    rewriting the same "no location" hint every five seconds.
- **Ten tab labels were English literals in the markup**, so a German page read
  *Plots, Schedule, EV Log, Tariff, Battery, Advisor, Goals, Control, Sync* and
  — through a hardcoded fallback — *Calibration*. All ten now come from the
  translation table in **all nine languages**. The Energy Flow tab was English
  inside as well: its four period buttons, its four metric captions, its title
  and its empty-state message.
  - 🔴 The reason a translated key still rendered as `{web_tab_plots}` is that
    the dashboard template is filled from **two independent mappings** — the
    live one in `web/__init__.py` and an unused copy in `webdash.py`. A new
    test now asserts the live mapping covers every placeholder in the template.
  - A third guard was added, because neither existing one could see this class
    of bug: both compared `t(key, fallback)` pairs, and text that never calls
    `t()` is invisible to them. The new one renders **every tab in German in a
    browser** and flags any visible string that matches an English translation
    value. It found six more leaks after the tab bar was fixed.
- **The light theme was washed out.** Measured on pixels: the page averaged
  **0.807 luminance**, a card stood **1.25:1** against its ground and the metric
  tiles inside the hero **1.00:1** — no edge at all. The ground drops a full
  surface step, the glass becomes nearly opaque, hairlines and shadows
  strengthen, and the hero tiles get a surface of their own instead of a 6 %
  wash. After: card **1.54:1**, tile **1.20:1**, page 0.771.
- **On a phone the last card could not be scrolled clear of the floating rail.**
  `body` and `#app` were sized with `100vh`, which on iOS is the viewport *as
  if the address bar were hidden*. With the bar showing, the scroll container's
  end — and the space it reserves for the rail — sits below the fold. Simulated
  at 390×844 with an 87 px bar: the last card ended **53 px behind the rail**.
  The shell is now sized with `100dvh`, the *visible* height, with `100vh` left
  as the fallback.
- **The Plots tab drew a hard seam across the page.** It is an iframe, and it
  was painting a second, independent aurora inside itself: its own opaque
  ground ended where its box ended, and its circuit did not line up with the
  one behind it. An embedded page now keeps the skin's typography and cards but
  draws no ground of its own — the host's shows through, unbroken.

### Added
- **The live hero opens a summary.** Clicking "Right now" expands a panel that
  pulls the one line worth knowing out of every other tab: what the house is
  drawing and how much of it comes from the roof, PV output and self-use,
  battery charge with time to full or empty, today's and the month's cost
  against last month, the grid's carbon intensity right now, open anomalies,
  what standby costs per year, the monthly goal and its streak, the advisor's
  best tip, next month's forecast, and phase imbalance when it is real.
  Each card jumps to its tab.
  - It is built from **providers**, not from a setup: every card returns
    nothing when its numbers are missing, and endpoints are only fetched when
    their feature is on. Proved against synthetic payloads — the same code
    renders **5 cards for a house without PV and 11 for one with PV and a
    battery**, with no per-installation branch anywhere.
  - The panel repaints through the same changed-data gate as every other tab,
    and remembers whether it was open.

## 16.74.0
### Fixed
- **A sub-meter was counted twice in every whole-house figure.** Reported from
  a live installation: the Live view read **4 288 W** while the tiles showed a
  house meter at 2 281 W, a wallbox at 46 W and a water heater at 1 960 W. The
  heater is wired *behind* the house meter, so its load is already inside the
  2 281 W — adding it again inflated the total by the heater's entire draw. The
  wiring was already configured (`parent`); nothing looked at it, and
  `/api/state` did not even carry the field.
  - **Live "now"**: 4 288 W → **2 327 W**, and today's kWh with it.
  - **Costs summary**: every figure, euros included — measured **22.558 kWh
    where 11.311 was right**, so today's cost read 7.36 € instead of 3.68 €.
    Today, week, month, year, last month and both projections were all wrong.
  - **Sankey**: the flow diagram carried more energy than the house drew
    (6.89 kWh against 4.89 in the regression case).
  - The rule is one line: a meter fed through another meter is counted once.
    Where the parent is *shown* net of its child (`subtract_from_parent_display`)
    the child is counted instead, so the total is identical either way. That
    display flag stays opt-in for per-device views — it is a preference. A
    whole-house total is not a preference; it follows the wiring.
- **234 of 615 dashboard labels had no translation in any language** and fell
  back to their English text, so a German page read "Cost breakdown", "Month
  projection", "Daily average", "tree-days" — 38 % of the interface. 157 keys
  translated; the dashboard is now 100 % German.
- **The mirror of that bug: 20 fallbacks were German**, so an *English* page
  read "Kumuliert", "Bewertung", "Konfidenz", "Verlorene Energie", "Basierend
  auf" and the German weekday abbreviations. The guard that should have caught
  this matched a hand-written list of German words and missed every one of
  them; it now tests German word *forms*, and a second guard checks the
  opposite direction — that no key falls back to English on a German page.

### Added
- **A button to stop the background animation**, in the Live view's header. The
  choice is remembered. A plain `stop()` would not have held: the watchdog that
  revives a stalled loop runs every 1.3 s and would have restarted it — a pause
  has to be distinguishable from a failure. Measured: 0 frames in 5 s while
  paused, still paused after a reload, and resuming does not rewind the slow
  layers.

## 16.73.0
### Changed
- **The background drifts with the load instead of twitching at every change,
  and everything flows one way.** Both were real defects, not taste:
  - The charge's position was computed as `elapsed time × speed`. With the
    speed following a gliding load, *every* change moved the pulses by
    `elapsed × Δspeed` — an error that grows with how long the page has been
    open. Replaying the real filter: **1 190 px in a single frame after five
    minutes, 7 134 px after half an hour**, on lanes barely 1 400 px long. The
    pulses were teleporting several times a second. Distance is integrated
    frame by frame now, so a load change alters the **pace** and nothing else:
    **under 4 px per frame at any uptime.**
  - The pulse loop reversed direction on every odd lane, and branches hanging
    off the right-hand bus were built inwards, so their charge ran against the
    trunks. Lanes are oriented once at build time — the drawn board is
    unchanged, and the whole picture now drifts one way.
  - Peak speed drops from 266 px/s to 120 px/s, and the number of pulses no
    longer follows the load: a pulse used to appear or vanish each time the
    gliding value crossed a rounding boundary. The load sets pace, brightness
    and colour.
- **The live card's detail panel was rebuilt.** Measured on a 1 143 px card:
  every value sat in the left 270 px, leaving **873 px (76 %) empty**, under a
  294 px stack of five identical full-width sparklines.
  - The readings are tiles now, each carrying the colour its own curve is drawn
    in; six fit one row on a desktop and wrap to three on a phone.
  - The phase split is a bar with the percentages in it, plus one aligned row
    per phase — three side by side on a desktop — instead of the run-on string
    `229.3 V · 0.52 A · 112 W`.
  - The sparklines share the width two-up, each with its live value in its own
    header. Dead space **76 % → 0 %**, panel height **547 px → 339 px**.
  - Every value is addressed by its own hook. The old code wrote `dd[0..3]`
    positionally, so re-ordering the list would have put the current under the
    voltage label with nothing raising an error.
- **The CO₂ 6h forecast reads as a curve.** Each hour is a cell whose fill
  rises with its intensity, so the six hours can be read at a glance instead of
  compared as six numbers; the cleanest hour is marked, and the arrow now
  states the difference from the 14-day trend (`↓ 12`) rather than pointing.
  The strip wraps to 3×2 on a phone instead of six slivers.

### Fixed
- **The CO₂ forecast strip was rewritten once a second for data that changes
  once an hour.** Measured on the running dashboard: 12 polls in 12 s produced
  **12 full DOM replacements** of the strip and **0 changes** to the payload
  behind it. Every rebuild threw away the tiles mid-transition — that was the
  flicker. The strip, the headline figure and the per-device table are now
  compared against the payload and only touched when it differs: **0
  replacements while nothing changes, exactly one when it does.**
- **The whole forecast block spoke English in every language.** Nine keys
  (`forecast_6h`, `forecast_hint`, `forecast_waiting`, `forecast_label`,
  `trend_hint`, `avg`, `min`, `max`, and the new `best_hour`) had no
  translation at all, so a German page read “Based on 14-day trend for this
  hour…”. German, English and Spanish added.
- **The forecast formatted its clock with a hard-coded `de-DE`**, so an English
  or Spanish page still showed German times. It follows `<html lang>` now.
- **Unreadable labels on the phase bar.** White on the L3 green measured
  **1.79:1** and on the L2 blue **2.78:1**. The label ink is chosen from each
  segment's own luminance, clearing 4.9:1 on all three.
- **Amber and green trend text on the light theme** measured 2.15:1 and 2.28:1
  on white. Both now come from a token that darkens with the ground: 5.0:1.

## 16.72.1
### Fixed
- **The floating rail sat on the last card, and a phone had no background at
  all.** Two separate mobile defects, both measured on a 390×844 viewport:
  - The rail floats, so unlike the classic one it covers what passes under it.
    The scroller already reserved a fixed 98 px — a guess against a rail whose
    height this skin changed — and 16.72.0 then reserved it a *second* time on
    the pane, for 190 px of dead space. It is reserved once now, from the
    rail's **measured** height, and content dissolves into the rail through a
    scrim instead of ending against a hard edge.
  - Phones got **one** conductor along the very bottom edge — which is exactly
    where the rail sits, so the background was invisible on every phone
    (measured: 1 lane, 5 pads, all of it hidden). A phone now gets the same
    board as everything else: 23 lanes, 30 pads, and 73 % of sampled pixels
    change between two frames.
- **Amber on white, 2.0:1.** The contrast guard only ever fired for an element
  that painted its own solid background. A colour written as *text* sits on
  whatever is behind it, and the colour rule preserves lightness by design — so
  a mid-light amber landed on a white card unreadable. The real backing colour
  is resolved now, and only the lightness moves until the pair passes 3:1;
  hue and saturation carry the meaning and stay.
- The page background moved from `body` to the **root**. Both background
  layers sit at a negative z-index inside body and were only visible because an
  unset `html` background makes the browser propagate body's background to the
  viewport — a rule engines have differed on. Putting the colour where it
  cannot be painted over removes the question.

### Changed
- **The board runs through the whole picture.** 16.72.0 kept every conductor
  out of the reading column; full-width trunks now tie the two bus bars
  together across the viewport. It works because the content sits on glass: a
  trace behind a card is muted by the card's own surface, and only the gaps
  between cards show it at full strength. Measured: 32 lanes and 48 pads at
  1440 px, 23 and 30 on a phone, 60 fps on both.

## 16.72.0
### Fixed
- **The dashboard froze, and then nothing worked.** The animated background
  took the whole page down with it. Bisected against a live install: with the
  skin the page fell from ~29 fps to **zero** within three minutes and never
  came back; with `aurora.js` disabled the same page held **59 fps for ten
  minutes**. Removing the canvas changed nothing — **14 fps with it, 14 fps
  without** — while removing the three drifting DOM ribbons took it to **52**.
  They carried `filter: blur(58px)` and `mix-blend-mode` on elements the size
  of the screen, *and* an animated `scale()`, so every frame re-rasterised a
  full-screen blur. The soft field is now painted from pre-rendered sprites on
  the canvas that was already there. Measured on the same install afterwards:
  **60.2 fps**, held flat for 26 minutes.
  Two further defects kept the freeze permanent once it started, and both are
  fixed: a frame that threw left nothing scheduled, so a single exception
  stopped the background for the life of the page; and `requestAnimationFrame`
  simply stops being delivered when the window is *covered by another window* —
  which does **not** fire `visibilitychange`, so there was no way back at all.
  A timer-based watchdog restarts the loop, because timers keep running in that
  state.
- **Three tabs could not be reached.** The rail was capped at the reading
  column's width. Measured on a real install: 24 tabs need **1348 px**, the
  column is 1180, and Control, Calibration and Sync sat at x=1282–1473 in a box
  that ended at 1310. The rail is chrome, not content — it may use the whole
  window. Where it still has to scroll (narrow screens), a mouse wheel over it
  now scrolls it sideways, the end fades appear only on the side that actually
  continues, and the buttons tighten only when they must.
- **The tab-loading bar drew a line through the icons.** It is pinned to
  `bottom: 52px` — exactly the height of the *classic* rail, which sits flush
  on the bottom edge. The Aurora rail floats and is taller. It is now a glass
  pill above the rail, placed from the rail's **measured** height, and its bar
  carries the live load colour.
- **The heatmap lost its gradient.** The colour rule replaced any mid-lightness
  colour with the nearest of ten accents. Read out of the live page, the
  dashboard paints the heatmap as a smooth ramp — rgb(85,192,72), (146,187,46),
  (186,183,29), (224,180,12), (236,134,32), (238,87,58) and dozens between —
  and the rule collapsed all of it to **four colours**. A heatmap whose meaning
  is its gradient had no gradient left, and two series of a chart could come
  out identical. The hue is now *attracted* toward the nearest accent by at
  most 16°, saturation blends part of the way, and **lightness is never
  touched**. Accents are 30–90° apart, so a bounded shift cannot reorder or
  merge two colours: the same measured ramp now comes through as **96 distinct
  colours**, still in order. The skin's own `border-spacing: 0` had also welded
  the cells into one field of colour; the heatmap keeps its gaps.
- **Sparkline captions lost their first letter.** `border-radius` plus
  `overflow: hidden` on the wrapper put a rounded corner over the top-left of
  the caption inside it: "U" rendered as "J", "Iₙ Neutralleiter (A)" as
  "ₙ Neutralleiter (A)". Layout metrics show nothing — only the pixels do.
- **Content overflowed the pane at tablet widths.** A grid item's default
  `min-width: auto` stops a `1fr` track from shrinking. Measured at 820 px on
  the Costs tab: the pane ended at x=804 and a card ran to x=850, 16 elements
  with it.

### Changed
- **The background is a circuit board now, and it stays out of the way.** Bus
  bars run up each margin with branches forking inward, junction pads and vias
  where they meet — and none of it crosses the reading column, where the first
  version drew nine conductors straight through the text. The charge follows
  the live draw on the *banded* scale the gauge already uses, so the range a
  household actually lives in gets the whole span: **26 px/s and teal when
  idle, 215 px/s and orange at 2.4 kW, 266 px/s and red at 4.5 kW**. Hue and
  speed glide toward their targets instead of stepping, the comet has a longer
  tail, and it runs at 60 fps. The skin's own canvas is exempt from the chart
  colour rule — the first attempt captured the "raw" setter *inside* the
  drawing code, but the hook is armed before it, so the bypass had never
  bypassed anything: a conductor asked for `hsla(26,40%,68%,.13)` and got
  `rgb(254,100,11)`.
- **The Plots page is laid out per device, not per chart.** It stacked one
  520 px chart per metric per device in a single column — four devices meant
  twelve full-height charts. Now one row per device with its metrics side by
  side, and charts sized to leave the next row visible. Plotly is themed
  through its own API rather than by fighting the inline styles it writes, so
  its near-white default grid (`rgb(238,238,238)`) no longer runs across a dark
  page.
- **Live cards read at a glance.** Each carries a spine in its own colour whose
  brightness and glow follow what that device is drawing right now.
- **Everything under the pointer moves the same way.** One easing token for
  cards, buttons, chips, rows, heatmap cells and links: lift and settle, with a
  press state. Table rows grow an accent edge from the left so the eye can
  follow a row across a wide table. Touch devices get none of it — a lift with
  no pointer to leave would simply stick after a tap — and `prefers-reduced-
  motion` turns all of it off.

## 16.71.1
### Fixed
- **The navigation rail could hide the tab you were on**, in two independent
  ways — both found by measuring the rail's geometry against a real install
  rather than by looking at it.
  - The rail is centred with `justify-content: center`. On a *scrolling* flex
    container whose content is wider than the box, centring overflows **both**
    sides, and the left overflow cannot be reached: `scrollLeft: 0` is already
    the leftmost position. With 24 tabs that left Live and Plots permanently
    off-screen — measured at −43 px with the rail starting at 130 px. Now
    `justify-content: safe center`, which falls back to flex-start exactly when
    the content overflows.
  - The rail followed *clicks*, but the dashboard restores the last tab from
    localStorage on load and the command palette switches panes without one, so
    the rail stayed where it was and the active tab sat outside it. It now
    follows the `active` class itself, whoever moved it.
- **Every release ZIP packed the ones built before it.** The three archives are
  zipped one after another into the same directory with no exclude for `*.zip`,
  so the Windows archive contained the macOS one and the Linux archive
  contained both — **73 MB instead of 18** for identical content. The in-app
  updater picks its asset by platform suffix, so every Linux and Raspberry Pi
  install downloaded all of that and unpacked two stray archives into its
  install directory. Present in every release this workflow has produced.

## 16.71.0
### Added
- **A new look: the Aurora skin, and the background is the house's own
  current.** The dashboard has been rebuilt around a Catppuccin palette — glass
  cards over a dark (or Latte-light) ground, a floating navigation rail, a type
  scale with tabular figures, and a live hero above the device cards showing
  what the house is drawing right now on a banded gauge, next to today's energy,
  today's cost, the solar share and the biggest consumer.
  - The background is a circuit: conductors with 45° elbows, junction nodes, and
    **charge travelling along them at a rate taken from the live draw**. At night
    it is nearly still; when the oven goes on it comes alive. Measured across the
    load range, the animated pixels go from **862 at idle to ~14 000 at peak**,
    and the wires deliberately fade as the current rises so the eye follows the
    charge rather than the wiring. A mains waveform along the bottom edge grows
    its amplitude with the same number.
  - The same value drives `--load-hue`, so the ribbons, the gauge and the sparks
    all shift together from teal (idle) through green, gold and amber to rose
    (peak). The colour is not decoration next to the data; it *is* the data.
  - Cost discipline: 30 fps, device pixel ratio capped at 1.5, paused while the
    tab is hidden, and no pulses at all under `prefers-reduced-motion`. Measured
    against the same page with the canvas hidden: **40.7 fps vs 41.3 fps**.
- **The classic view is untouched and stays one click away.** Settings → Display
  → *Design* switches between **Aurora** (new default) and **Classic (up to
  v16.70)**. This is not a promise, it is a structural fact and it is tested:
  `_inject_skin(html, "classic")` is the identity function, and **all 211 rules**
  in `aurora.css` are scoped to `html[data-skin="aurora"]`, an attribute the
  classic page never carries. Serving the same dashboard from v16.70.0 and from
  this build with the skin off produces byte-identical HTML apart from the 14
  new translation strings in the injected i18n map, which nothing in the classic
  page reads.
- **The 41 canvases and every inline colour now belong to one palette.** The
  dashboard drew its charts with **91 different literal hex colours** — Material
  greens beside Tailwind reds beside Flat-UI blues — which is what made the
  charts read as a different product from the page around them. Instead of a
  lookup table that goes stale with the next chart, a colour is snapped by *hue*
  onto the nearest Catppuccin accent, in one place, for both the canvas context
  and inline `style` attributes.
  - 🔴 Lightness carries a colour's *role*, and replacing it destroys pairs. The
    NILM badges are "a pale tint behind dark text of the same hue"; mapping both
    onto one accent made them the same colour and the text vanished. So
    mid-tones (L 0.32‥0.72) are identity colours and become the accent outright,
    while tints and deep shades keep their own lightness and only have their hue
    moved. Greys, near-black and near-white are left exactly as they are, which
    is why axis labels and grid lines still read as structure.
  - A contrast guard runs after the mapping: if an element carries its own solid
    background and its text no longer stands on it, the text is flipped to ink
    or paper. It was written because the scheduler's duration pills are white on
    raw orange, which became white on Catppuccin yellow — 1.3:1.

### Fixed
- **Demo mode had a live view that never updated.** `DemoMultiLivePoller` has
  existed since the demo feature shipped and had **no call site**: the poller
  was always the HTTP one, and `demo://house` is not a reachable host, so every
  demo user's Live tab sat at "pending" forever while the history tabs worked.
  Demo devices are now routed to the generator.
- **The demo house drew exactly 0 W for hours every evening.** The generator's
  random walk is an AR(1) process with `a=0.985, sigma=18`, which settles at a
  standard deviation of `18/sqrt(1-0.985²) = 104 W` — wider than the night-time
  base load — so `max(0.0, …)` clamped the total to zero. The walk is now
  bounded and the house has a 45 W standby floor. Over a full day it stays
  between **45 W and ~3.4 kW**, and never reads nothing.
- **The Weather tab showed a Python error instead of "no data".** `dispatch()`
  contains `import time as _t` in its `ev_sessions` branch, which makes `_t`
  local to the whole 3 200-line method — so the translator call 1 300 lines
  earlier raised `UnboundLocalError: cannot access local variable '_t'` and the
  message reached the user's screen. The alias is now `_time`. A test walks
  every function in the package and fails on any name read before its own local
  import binding; re-introducing the original line makes it fail.
- **Demo devices were labelled with their translation keys.** Every screen
  showed `demo.device.house_3p` instead of "Demo House (3-phase)". The name is
  now resolved once, in the config loader, so all thirty-odd consumers inherit
  it and the next save migrates the key away. A name a person typed is returned
  untouched, dots and all.
- **The Battery tab was hard-coded German** whatever language was selected —
  "Batteriespeicher", "Ladestand", "Vollzyklen", "Wirkungsgrad". All 21 strings
  now go through `t()` and are translated into all nine languages.
- **Wide tables had no scroll container on a phone.** The calibration log ran
  445 px wide in a 374 px pane with nothing between it and the page to scroll.
  Under the Aurora skin a narrow-viewport table scrolls inside itself.

### Notes
- Aurora is the default for new and existing installations. Nothing is removed:
  the classic design is a picker away and is covered by its own tests.
- Both skins have a light and a dark variant; the existing Theme setting is
  unchanged and works in both.
- Verified with headless Chrome across every one of the 24 tabs in dark, light
  and at 390 px, 820 px and 1440 px — checking horizontal overflow, text drawn
  on a background of its own colour, zero-size text, and translation keys left
  in the DOM.

## 16.70.0
### Changed
- **The dashboard no longer stalls on a cold cache — heavy tabs answer in
  milliseconds.** Every aggregated tab (Costs, Anomalies, EV log, reports)
  reads the same per-device history cache. Rebuilding it re-reads every sample
  a device ever recorded, and that happened *inline*, on whichever request
  arrived first after the 10-minute TTL expired. On a year of data (~476k rows
  x 61 columns per meter) that measured **63 s for `/api/costs` and 57 s for
  `/api/anomalies`** — and because the dashboard loads its tabs through a single
  serial queue, the whole UI froze behind that one request.
  - A daemon thread now keeps the cache warm and **refreshes it incrementally**:
    it appends only the samples that arrived since the cached frame was built.
    A bounded row count at the cache's watermark proves that nothing older was
    rewritten (a sync import, a retention compression); only then is the append
    taken, otherwise it falls back to a full read. `calculate_energy` re-runs
    over the combined frame, so the result is identical to a full rebuild.
  - `/api/anomalies` used its own `load_device()` loop and re-read every device
    from disk on each miss. It now reads the shared snapshot.
  - The same thread pre-computes the `costs`, `anomalies` and `ev_sessions`
    payloads, so a click finds them memoised.
  - Measured on ~950k samples, over 6 minutes of continuous polling after the
    initial build: costs **0.02-0.07 s**, anomalies **0.02-0.11 s**, EV log
    **0.09-0.32 s**, heatmap **0.47-0.63 s** — with **no** full rebuild after
    start-up (previously one every 10 minutes).
- **Tabs stop re-rendering themselves when nothing changed.** Costs re-fetches
  every 30 s and on every activation, and each render replaced the pane's whole
  `innerHTML` — redrawing the charts and dropping the scroll position even when
  not a single number had moved ("it reloads over and over"). The payload is now
  compared against the one on screen and the DOM work is skipped when they are
  identical. Measured: 3 refreshes in 95 s, **1 render** instead of 3. A pane
  that was rendered while still hidden (by the background prefetch) is never
  skipped — its canvases could not paint at 0x0 size.
- **A tab you click no longer waits behind the background prefetch.** The load
  queue now has one slot for the tab you are looking at and one for the
  prefetch, instead of a single serial slot for both.

### Fixed
- **Donut and gauge charts no longer throw while a pane is still hidden.** The
  background prefetch renders into a pane that measures 0x0, which made the
  radius negative (`IndexSizeError: The radius provided (-10) is negative`) and
  aborted the rest of that render. Nothing can be painted at that size, so the
  six affected charts now skip and draw for real when the pane is opened.

## 16.69.6
### Fixed
- **Calibration: the newest reading no longer shows "—" in "Faktor ab hier".**
  The latest reading is the *endpoint* of the last computed interval, so the
  factor that applies *from it onward* is exactly the currently effective factor.
  Showing "—" there read as though the freshly entered reading was ignored
  ("dieser Wert wird nicht benutzt"). The newest row now shows the effective
  factor with an "↩ läuft weiter" marker (the "🎯 Aktuell wirksamer Faktor" line
  below the table is unchanged). Display-only; the derivation is untouched.

## 16.69.5
### Fixed
- **Calibration: the currently effective factor is now shown explicitly.** In the
  meter reading log, the newest reading's "Faktor ab hier" column necessarily
  shows "—" (no interval begins after the latest reading), so right after entering
  a fresh reading it looked as though the current percentage was not displayed at
  all. A prominent "🎯 Aktuell wirksamer Faktor: ±X.XX % (seit …)" line now sits
  directly under the reading table, derived from the most recent real interval
  (the `:pre` pre-history step is excluded). The per-child read-only factors and
  the "before the first reading" line are unchanged.

## 16.69.4
### Fixed
- **Bidirectional grid meter: a new reading with only the import register (1.8.0)
  is now actually used.** After the −67 % fix, an interval that was missing the
  feed-in register (2.8.0) at one end was dropped entirely, so a freshly entered
  meter reading was silently ignored ("value not used for the calculation"). Such
  an interval now falls back to calibrating the **import register against the grid
  Shelly's import-only raw energy** (never against its full import+export
  throughput — that mismatch was the −67 % garbage). The export direction simply
  stays uncalibrated until a second full (import + export) reading exists.
- Also fixes a latent bug where, if no child carried feed-in over the whole
  reading span, the fallback re-added the same children to the "strip" list and
  wiped the factors it had just written.
- `POST /api/meters/<id>/reading` now returns `applied` (number of derived
  intervals) and `factor_percent` (current factor) so the UI can confirm a
  reading took effect instead of leaving the user guessing.

## 16.69.3
### Fixed
- perf(costs): cache costs payload so the tab never blanks or reloads on click
  The /api/costs recompute (full hourly history x 4 ranges x devices +
  solar/CO2 blend + 24h spot chart) ran on every tab activation and every
  5s auto-refresh, so the Costs tab showed a spinner and reloaded from
  scratch each visit.
  - Server: memoise the costs payload for 30s; reload() busts it on config
  change.

## 16.69.3
### Fixed
- **Costs tab no longer blanks and "reloads from scratch" on every click.** The
  `/api/costs` payload is one of the heaviest recomputes on the dashboard — it
  walks the full hourly history of every device across today/week/month/year and
  rebuilds the solar/CO₂ blend and the 24 h spot chart. The tab both re-fetched
  on every activation *and* auto-refreshed every 5 s, so each visit paid the full
  recompute and showed a spinner instead of the plots. Three changes fix it:
  - **Server-side cache:** the costs payload is memoised for 30 s (config edits
    bust it immediately via `reload()`), so repeated clicks and the periodic
    refresh return instantly instead of re-running the whole computation.
  - **Client-side persisted payload:** the last costs result is stashed in
    `sessionStorage` and re-rendered instantly on a cold page/PWA start, so the
    pane shows numbers and plots right away instead of an empty "Loading…" —
    then refreshes underneath. It never shows an empty frame.
  - **Auto-refresh cadence** for the Costs tab relaxed from 5 s to 30 s so the
    whole pane (and every canvas) is no longer torn down and redrawn every few
    seconds — no more chart flicker.

## 16.69.2
### Fixed
- fix(ev-charger): send User-Agent so OSM/OCM lookups work; stop log spam
  The multi-source EV charger lookup called Overpass/OSM and OpenChargeMap
  without a User-Agent, so Overpass answered 406 Not Acceptable on every
  request (losing the main key-free source) and the log filled with warnings
  each poll.
  - Send a proper User-Agent on all outbound calls -> fixes the Overpass 406.
  - OpenChargeMap now requires an API key (403 without one): skip quietly at

## Unreleased

### Fixed
- **EV charger lookup: nearby stations show up again and the log stops
  spamming.** The public data sources were being called without an identifying
  `User-Agent`, so OpenStreetMap/Overpass answered `406 Not Acceptable` on every
  request — the community map is the main key-free source, so losing it left the
  map empty. All outbound calls now send a proper `User-Agent`, which fixes the
  Overpass 406. OpenChargeMap now requires an API key (it answers `403` without
  one); when no key is configured that source is skipped quietly instead of
  logging a warning on every refresh — set a key in the EV settings to enable
  it. The Bundesnetzagentur endpoint only serves an HTML documentation stub (not
  a queryable JSON API), which produced a repeating "Expecting value" error; it
  is now detected and skipped silently. Finally, an "all sources failed" result
  is cached like a successful one, so a periodically-refreshing UI no longer
  re-hits every upstream API — and re-spams the log — on each poll.

## 16.69.1
### Fixed
- **A pane, frame or plot that already shows data can no longer blank out to
  "Loading…" — under any circumstances.** The "never blank" rule previously
  depended on a single global refresh flag (`_quietRefresh`) that is flipped
  across `async`/`await` and timer boundaries. Under load that flag raced: a
  loader reading it after an await, or during a periodic live-refresh tick,
  could see the wrong value and wipe good content to a spinner, producing the
  blank flashes ("nur leere Seiten und Frames"). Every "Loading…"/"Computing…"
  paint now goes through a single `_spinner()` guard that refuses to overwrite
  a pane which already holds real content — the invariant is now independent of
  any flag timing. First-ever loads (empty pane) still show the spinner.
- **No more constant from-scratch reloading of the whole dashboard.** Regaining
  window focus used to wipe all per-tab freshness and re-prefetch *every* tab
  from the backend, at most every 45 s. On mobile — where `focus`/
  `visibilitychange` fire on nearly every interaction — this meant the entire
  dashboard reloaded again and again. Focus now, at most once every 5 minutes,
  quietly re-warms only the tab actually on screen; its content stays visible
  and other tabs refresh in place when clicked.

## 16.69.0
### Changed
- **A tab that already shows data never blanks out to "Error…" on a failed
  refresh.** Every data tab (Costs, Anomalies, Weather, CO₂, Solar, Compare,
  Forecast, Standby, NILM, EV chargers) used to overwrite its whole pane with
  a red error message whenever a background/silent refresh hit a hiccup —
  wiping perfectly good content the user was looking at. Now a refresh that
  fails while real content is on screen keeps that content and shows a small,
  self-dismissing toast ("Update failed – showing previous data") instead.
  Only a first-ever load with nothing rendered yet shows the inline error.

### Fixed
- **Weather tab always shows something, even older data.** The live
  OpenWeatherMap call is on the OWM free tier (60 req/min, 1000/day) and can
  fail or be rate-limited, which left the weather hero blank with dashes. When
  the live fetch fails, the tab now falls back to the most recent stored
  observation and shows it with a "Live weather unavailable – showing last
  reading (Xh ago)" banner, so the current-conditions cards are never empty.
- **Weather pane never renders an empty frame.** If neither live conditions nor
  any stored history/correlation exists yet, the pane now shows a friendly
  "Collecting weather data…" note instead of a blank card.

## 16.68.0
### Changed
- **Switching to an already-loaded tab no longer wipes it back to "Loading…".**
  Once a data tab has ever shown real content — whether you opened it or the
  background prefetch warmed it — clicking (back) into it now refreshes *in
  place*: the existing table/chart stays on screen while fresh data is fetched
  and re-rendered underneath, instead of flashing an empty "Loading…" placeholder
  first. The bottom-nav tab still pulses so the silent update is visible there.
  A first-ever foreground load (nothing rendered yet) still shows the spinner.
  "Has rendered" is tracked separately from load-freshness, so a tab warmed by
  the background prefetch — and even one re-warmed after the page regains focus —
  never re-flashes when you click it.

### Performance
- **Anomalies tab loads fast on repeat opens.** `/api/anomalies` re-ran full
  anomaly detection over the *entire history of every device* on every request
  whenever the shared in-memory anomaly log was empty — the dominant cost, and
  the one step that was completely uncached, so every tab activation and quiet
  refresh paid it again. The whole response is now memoised for 5 minutes with a
  token that busts on config or log changes, so repeat opens and background
  refreshes are served instantly.

## 16.67.0
### Added
- **Background tab prefetch + serialized data loads — no more "click a tab, wait
  a minute".** Opening a data tab (Costs, EV-Log, …) after the page had been idle
  used to trigger the full backend recompute on the spot. Now, once the page is
  shown (and again whenever it regains focus after sitting idle ~45 s), the
  dashboard walks every visible tab in bottom-bar order and warms it in the
  background, so the tab you click next is already loaded. Impatient tab-hopping
  no longer piles up parallel DB queries either: **all** DB-backed tab loads run
  through a single serial queue — the load already in flight finishes (it's the
  very query we don't want duplicated) before the next starts, and a user click
  jumps to the front of the queue while stale foreground requests are dropped.
- **Live loading feedback in the bottom nav.** The tab currently fetching data
  pulses its icon and shows a tiny spinner, and a slim progress strip with a
  status pill floats just above the nav: a determinate bar with an
  "Updating tabs … 4/12" count during the background prefetch, and an
  indeterminate shimmer with elapsed-time + ETA ("Costs: loading … 3 s (~5 s
  left)", derived from the tab's last measured load time) for a single
  foreground load — a real status instead of a bare "Loading…". Localized
  (DE/EN, others fall back to EN) and `prefers-reduced-motion`-aware.

## 16.66.1
### Fixed
- **Gen1 Shelly EM / 3EM (SHEM-3) no longer shows "Offline / no data" while it is
  reachable.** The live poller only spoke the Gen2 `EM.GetStatus` RPC, which
  returns 404 on a first-generation device (Gen1 has no `/rpc` endpoint). Every
  poll failed, so no live sample was produced and the device stayed permanently
  offline in the Devices panel and Health Check — even though `/status` returned
  live power readings and historical CSV import worked. `get_em_status` is now
  generation-aware: for `gen == 1` it reads `/status` and normalizes the
  `emeters` array (power / voltage / current / pf per phase) into the same shape
  the Gen2 path returns, so Gen1 EM and 3EM meters report live data and online
  status like every other device. (#16)

## 16.66.0
### Added
- **Command palette — jump to any tab or action instantly.** With 24 tabs in the
  bottom bar, finding the right one meant horizontal-scrolling a crowded strip.
  Press `⌘K` / `Ctrl+K` (or just `/` when not typing) to open a searchable
  palette, type a few letters, and hit `⏎` to switch tabs or run a quick action
  (toggle theme, open settings, sync now). A 🔍 button in the header opens it too
  (discoverable on touch devices). Tab entries are read live from the visible nav,
  so the palette always mirrors the feature-flagged tabs and their translated
  labels — nothing to keep in sync. Full keyboard nav (↑/↓, ⏎, Esc), mouse hover
  selection, and localized strings (DE/EN, other languages fall back to EN).
### Changed
- **Visual refresh across every tab.** Introduced a small design-token layer
  (elevation shadows `--shadow-sm/md/lg`, a shared radius scale, an accent-weak
  tint, and motion `--ease`/`--dur`) and applied it to the shared components that
  every pane is built from, so the whole dashboard gets the polish at once:
  - Cards, device cards and metric tiles now sit on subtle elevation instead of
    flat 1px borders; interactive cards/tiles lift gently on hover (pointer
    devices only, so touch scrolling is unaffected).
  - Buttons gained hover / active / accent-strong states; the accent primary
    button carries a soft shadow.
  - The active bottom-nav tab now shows a clear accent indicator bar (plus the
    existing colour), making the current tab obvious at a glance.
  - Keyboard-only focus rings (`:focus-visible`) for accessibility, and a
    `prefers-reduced-motion` guard that disables the new transitions for users
    who ask for reduced motion.
  Purely presentational — no data, billing, or calibration logic touched.

## 16.65.4
### Fixed
- perf(ev-log): cache window read + full response so the tab loads fast
  /api/ev_sessions re-ran read_device_df (SELECT * over the whole raw wallbox
  window, 7-730 days) on every request before the already-memoised detection,
  dominating latency — the EV-Log tab took ~a minute to show data.
  - _ev_read_window_df: memoise the raw window DataFrame per (device, days),
  keyed on the device's newest DB timestamp (cheap PK-indexed MAX). Reused
  across filter-bar toggles and quiet refreshes; busts when autosync appends

## 16.65.3
### Fixed
- fix(calibration): self-heal stale main-meter-child compensation scalar on load
  The reset-on-delete fix only ran during a recompute, so a config already
  persisted by an older build — reading deleted, history emptied, but the legacy
  compensation_percent scalar left stale — kept applying that dead factor. The
  scalar is pushed as the pre-history compensation fallback, so it silently
  scaled every sample of the affected grid meter and the calibration tab kept
  showing it (the −67.12 % that lingered after the last reading was removed).

## 16.65.2
### Fixed
- fix(calibration): reset compensation scalar to 0 when last reading/history entry is removed
  Both _comp_set_history and _set_history_on_cfg mirrored the latest calibration
  entry into the legacy compensation_percent scalar but only "if latest_pct is not
  None", so an emptied history left the scalar stale. After deleting the reading
  that produced a derived grid factor, the history went empty yet the stale factor
  (a user's grid meter kept showing -67.12 %) lingered on the scalar and in the UI.
  An emptied history now falls back to 0 %.

## Unreleased
### Performance
- perf(ev-log): cache the EV-Log window read so the tab loads fast. Every
  `/api/ev_sessions` request re-ran `read_device_df` — a `SELECT *` over the
  whole raw wallbox window (7–730 days) — before the already-memoised detection,
  which dominated latency (the tab took ~a minute to show data). The raw window
  frame is now cached per `(device, days)` and keyed on the device's newest DB
  timestamp (a cheap primary-key `MAX` lookup), so filter-bar toggles and quiet
  refreshes reuse it and only bust when autosync appends new samples. On top of
  that, the full endpoint payload is cached and served instantly on idle
  re-loads; the freshness token folds in the live-store tail so an in-progress
  charge always recomputes, and the deletion list plus detection/grouping/pricing
  config so any relevant change invalidates it. Both caches carry a 15-min
  backstop TTL for config edits that don't move the newest timestamp.

### Fixed
- fix(calibration): self-heal a stale main-meter-child compensation scalar on
  config load. The previous reset-on-delete fix only fired *during* a recompute,
  so a config already persisted by an older build (reading deleted → history
  emptied, but the legacy `compensation_percent` scalar left stale) kept applying
  that dead factor — it is pushed as the pre-history compensation fallback, so it
  silently scaled every sample of the affected grid meter, and the calibration
  tab kept showing it. A meter child's scalar is derived purely from its meter's
  reading log, so on startup (and every reload) it is now reconciled to its
  newest history entry, or 0 when the history is empty; the heal is persisted
  once. Standalone devices calibrated only via the scalar are left untouched.

## 16.65.1
### Fixed
- fix(calibration): skip bidirectional intervals missing the feed-in register at one end
  A throughput factor needs the feed-in register (OBIS 2.8.0) at BOTH ends of an
  interval so an export delta can be formed. When it was logged on only the later
  reading (an earlier import-only reading followed by a full import+feed-in one),
  the export delta was silently dropped by the `e0 > 0` guard, yet raw_d still used
  the grid Shelly's full import+feed-in throughput. Comparing an import-only meter
  delta against a full-throughput measurement produced a nonsense factor (the −67 % bug).

## 16.65.0
### Added
- **Bidirectional grid-meter calibration (feed-in register 2.8.0).** The meter
  reading log could only calibrate a one-way consumption meter: you logged the
  import counter (OBIS 1.8.0) and it derived a drift factor from the delta between
  readings versus the summed Shelly children. That breaks down for a grid
  connection meter behind a PV system — once the panels cover the house the import
  register barely moves while most energy flows the *other* way as feed-in, so a
  factor derived from import alone is noise. Each meter reading can now also record
  the feed-in register (OBIS 2.8.0). When any reading carries a feed-in value the
  meter is treated as bidirectional and calibrated on **total throughput**
  (import + feed-in) against the signed grid Shelly's own throughput — accurate
  even when hardly any grid power is drawn. A single measurement-gain factor is
  applied to the signed device, which is correct for a current transformer whose
  error is the same in both directions.
- The bidirectional factor is applied **only to the signed grid meter** (the child
  that actually shows feed-in over the reading span). Pure-consumption sub-meters
  hanging off the same connection — a grid-parallel tenant circuit, the house
  meter — are auto-excluded: a grid meter's registers already net them out, so
  folding their draw into the comparison would corrupt it. Nothing to configure;
  a tenant Shelly is recognised as a load and left out of the grid factor.
- Calibration tab: the reading log shows a second **"Einspeisung 2.8.0"** column
  and input (optional — leave it empty for an ordinary consumption meter), and an
  inline hint explaining when to fill it. `/api/meters` reports each meter's
  `bidirectional` flag and the per-reading `export_kwh`. Fully backward compatible:
  existing readings load with `export_kwh = 0` and behave exactly as before.
### Fixed
- **Bidirectional calibration no longer derives a bogus factor when the feed-in
  register is logged on only one reading.** A throughput factor needs the feed-in
  register (2.8.0) at *both* ends of an interval so an export delta can be formed.
  If it was present on only the later reading — e.g. an earlier import-only reading
  followed by a full import+feed-in reading — the export delta was silently dropped,
  yet the comparison still used the grid Shelly's full import+feed-in throughput.
  An import-only meter delta measured against a full-throughput reading produced a
  nonsense factor (a −67 % on the grid Shelly in one field report). Such an interval
  is now skipped: no factor is derived until a second *complete* (import + feed-in)
  reading exists. The calibration tab shows a warning when a meter is bidirectional
  but no interval yet has the feed-in register at both ends, telling the user to add
  the feed-in value on their next reading.

## 16.64.3
### Fixed
- fix(sankey): put the grid on the far side and reverse the flow on export
  Grid import and PV feed-in were drawn as two unrelated nodes — Grid on the LEFT
  as if it were an on-site producer, Feed-in on the right — so nothing conveyed
  that both are the same utility connection, and that exporting is just importing
  in reverse. The grid belongs on the other side; when exporting, the power flow
  must run in the opposite direction.
  The two now collapse into a single "Netz" rectangle at the top of the right

## 16.64.2
### Fixed
- **The Energy Flow diagram went blank and lost its flow direction on export-heavy
  days.** The renderer was House-centric: it only drew flows *into* the House
  (sources) and *out of* it (consumers). Any flow that bypasses the House —
  **PV → Feed-in** and **PV → Battery (charging)** — was dropped to a small
  footer text line and never drawn as a node or an animated band. So on a
  pure-export moment (PV feeding the grid while the house draws nothing) the whole
  diagram collapsed to an empty "0.0 kWh" box, and the animated particles only ran
  along the few House-touching bands. The pane is now built directly from the
  Sankey links: producers (PV, Grid, Battery while discharging) sit in the left
  column, the House in the middle, sinks (devices, Feed-in, Battery while charging)
  on the right, and **every** real flow is drawn as its own band sized to its kWh.
  Because producers are always left and sinks always right, every band — and its
  animated particles — runs strictly left → right, i.e. in the true direction of
  energy flow. A battery that both charges and discharges within the period now
  honestly appears in both columns (store on the right, release on the left).
- **The grid now sits on the far side and the flow reverses on export.** Grid
  import and PV feed-in were two unrelated nodes — Grid on the *left* (as if it
  were an on-site producer) and Feed-in on the right — so nothing showed that both
  are the same utility connection and that export is import running backwards. They
  are now a single **"Netz"** rectangle at the top of the right column, sized by
  total grid throughput. Importing draws energy IN from the grid: the band runs
  from the Netz node back to the House and its particles travel **right → left**.
  Exporting pushes energy OUT: the PV → Netz band runs **left → right** with its
  particles flowing toward the grid. The Netz node labels both directions
  (↓ import, ↑ export) so a day with both reads at a glance.

## 16.64.1
### Fixed
- fix(spot): draw 24h spot chart on a real time axis so "jetzt" and labels align
  The spot-price series can mix resolutions — hourly day-ahead products for the
  future alongside 15-min slots for the recent past. _drawSpotChart placed bars
  evenly by array index, while the "now" marker, x-axis labels and hover tooltip
  were all wall-clock based. On a mixed series the denser (15-min) past compressed
  those bars, so at 22:46 the "jetzt" line sat near the chart centre and the centre
  label read ~14:00 — the plot appeared to show the wrong time.

## 16.64.0
### Fixed
- **The Heatmap tab loaded slowly and then flickered — visible, blank, visible — every refresh cycle.** On slow instances the periodic refresh blanked the hourly/stats/charts panes *before* the (slow) `/api/heatmap` fetch resolved, so the tab went empty for seconds at a time on every cycle. The client now keeps a per-`(device, year, unit, raw)` cache and renders from it instantly; fresh data is swapped in only once it arrives, so the view never goes blank again once shown. Stale cache entries are re-fetched silently in the background.
### Added
- **Heatmaps are now prefetched for every device.** A background warm-up pulls the heatmap for every Shelly and synthetic device (PV / battery / tenant) for the selected year and unit — kicked off at page load (even while you're on Live or Costs) and after each interactive load — so switching the device dropdown, or opening the Heatmap tab at all, is instant. The prefetch runs sequentially with a small gap so slow instances aren't overwhelmed, and discovers synthetic devices from the responses it receives.

## 16.63.4
### Fixed
- fix(tenant): green only on genuine grid export, not while battery charges
  The tenant is grid-parallel and only benefits from PV surplus — the power
  the property actually exports. The 16.63.x model
  (tenant_load − grid_import − battery_discharge) still showed the tenant as
  PV/green while the grid imported to charge the battery, because battery
  charge was never subtracted.
  Drive the share purely from export instead: share = max(0, -grid_w) capped

## Unreleased
### Fixed
- **The 24h spot-price chart drew the "jetzt" (now) marker and the x-axis times out of sync with the bars.** Spot data can mix resolutions — hourly day-ahead prices for the future alongside 15-min slots for the recent past — but the chart placed bars evenly by array index while the now-line, axis labels and hover tooltip were wall-clock based. On a mixed series the denser past compressed those bars, so at e.g. 22:46 the "jetzt" line landed near the chart centre and the centre label read ~14:00. The whole chart is now placed on a single time axis: each bar sits at, and is as wide as, its real timestamp span, so the now-line, labels and tooltip all line up with the correct bar. For a uniform series the output is unchanged. Axis/tooltip times now include minutes (HH:MM) so 15-min slots read correctly.
- **A tenant still showed as PV/green while the grid was importing to charge the battery.** The tenant is grid-parallel and only benefits from PV *surplus* — the power the property actually exports. The share is now driven purely by export: `share = max(0, -grid_w) / tenant_load`, capped at the tenant's own draw. Any grid import — even while the battery charges — means no surplus reaches the tenant, so it reads grid/red; the tile only greens once the property genuinely exports. The previous model (`tenant_load − grid_import − battery_discharge`) missed the charging case because it did not subtract battery charge. Badge label and the `tenant_load_w` wiring from 16.63.x are unchanged.

## 16.63.3
### Fixed
- feat(updates): disable in-app self-updater in Home-Assistant add-on mode
  As an HA add-on, updates arrive via the add-on (rebuild); the in-app
  self-updater can't succeed (a service restart restores the pinned pip
  version -> "Verifikation fehlgeschlagen"). Detect add-on mode via a new
  central helper is_addon() (SUPERVISOR_TOKEN/HASSIO_TOKEN present) and:
  - background: don't start the periodic update checker (early return in
  _start_update_checker + safety guard in _update_check_loop)

## 16.63.2
### Fixed
- **The Mieter badge read "Netz 0%", which looks like it means "0 % grid" — the exact opposite of the truth.** The badge always appended the *solar* share, so a grid-fed tenant (`ss = 0`) showed "Netz 0%" (0 % PV) sitting next to the word "Netz". The percentage now describes the *named* source: the grid case reads **"Netz 100%"** (all grid), while PV/Mix keep the solar share. No colour/threshold change.

## 16.63.1
### Fixed
- fix(tenant): show Mieter as Netz/red unless genuine PV surplus covers it
  Tenant is grid-parallel and served last; only green when real PV surplus (after own use + battery charge) covers it, else grid/red.

## 16.63.0
### Fixed
- **The tenant's CO₂ chart in the Plots view still showed the full grid mix, even though the tenant now consumes PV.** 16.62.0 fixed the per-device CO₂ on the Costs tab, but the Plots "CO₂ · <tenant> – g per bucket" chart is fed by a *different* array (`co2_per_device`) that multiplied the tenant's energy by the raw grid intensity, and the bars were coloured by the shared grid-intensity scale — so both the height and the colour ignored solar. The tenant's CO₂ bars are now charged the solar-blended intensity per bucket `frac·pv_emb + (1−frac)·grid_intensity`, where `frac` is the tenant's **own** per-bucket solar share `Σ PV_direct ÷ Σ (PV_direct + grid_import)` — deliberately not `1 − owner_grid_share`, which folds in free battery discharge and would wrongly green a tenant on a battery-fed night. The chart now colours and labels each tenant bucket by that blended g/kWh, so PV-covered hours read green and drop below the grid mix. New per-device field `co2_per_device[].gi` (effective intensity); non-tenant devices are unchanged.

## 16.62.0
### Fixed
- **A tenant's CO₂ in the Plots view was still charged as if it were 100 % grid, even though the tenant now consumes PV.** The per-device CO₂ used by Plots multiplied the device's energy by the grid intensity for every device, with no knowledge of tenants — so the tenant's footprint ignored solar entirely. It now solar-weights the tenant the same way the CO₂ balance already does: per hour the tenant is charged the blended non-battery intensity `frac·pv_emb + (1−frac)·grid_intensity` (with `frac = PV_direct ÷ (PV_direct + grid_import)`), so PV-covered consumption scores below the grid mix and only night/grid draw is charged the full mix. Owner circuits and the grid meter are unchanged. The per-hour blend is built once over the widest range and reused across all device rows.

## 16.61.0
### Added
- **You can now see when a tenant is running on PV surplus (green) vs drawing from the grid (red), in Live and Plots.** A tenant circuit runs in parallel with the grid and never uses the battery, so its "greenness" at any moment is the household's instantaneous solar share (PV serving load ÷ (PV + grid import)). In the **Live** view the tenant tile gets a source badge (☀️ PV / ◐ Mix / ⚡ Grid with the current %) and its 2 h sparkline is coloured per point — green where PV-covered, red where from the grid. In **Plots** (kWh view) each of the tenant's bars is coloured the same way by that bucket's solar share (reusing the existing per-bucket grid-share calc). New API fields: `/api/state` → `solar_share_now` + `is_tenant`/`solar_share` on tenant tiles; `/api/history` → per-point `ss` on tenant series; kWh Plots → `solar_share` + `tenant_keys`.

## 16.60.0
### Added
- **Net/gross now also applies to the Heatmap and the Energy-flow (Sankey).** Both used to show a meter's gross energy, so a meter carrying a sub-meter wired behind it (e.g. the house meter carrying the wallbox) was double-counted. They now subtract the same "meter behind meter" children as the Live view and Plots, driven by the single header Net/Gross pill (`?raw=1` shows gross). In the heatmap the house calendar/hourly values drop the wallbox; in the energy flow the house node shrinks by the wallbox (which keeps its own node), so the totals stop double-counting.
- **The energy flow is now animated.** Particles flow left→right along each band (sources → house → consumers) on a transparent overlay, so you can see the direction and relative magnitude at a glance. It honours `prefers-reduced-motion` and stops when you leave the tab.

## 16.59.1
### Fixed
- **The EV-log tab became slow (tens of seconds) after 16.59.0.** The new surplus-aware session grouping loaded the entire grid-meter series over the whole window to judge each pause — millions of rows at a 1–2 s poll over 30–90 days. It now reads the grid export only for the small gap windows between consecutive sessions that are actual merge candidates (each an indexed range query, together a tiny fraction of the data), so the EV-log is back to sub-second while the grouping result is unchanged.

## 16.59.0
### Added
- **The EV-log groups the fragmented sessions of one physical charge into a single entry.** Charging on PV surplus pauses every time the sun drops below the car's minimum charge power, so one plugged-in charge was logged as many short sessions. The log now merges them into one **charge** — but intelligently: two consecutive sessions are only merged when the gap between them was a genuine surplus pause. Where a grid meter is configured, the merge only happens if the available grid **export (surplus) during the gap stayed below the charge threshold** — i.e. the car *couldn't* have charged (still plugged in, waiting for sun), rather than being unplugged while surplus went spare. An overnight-length gap always stays a separate charge. Each grouped entry shows the merged total kWh/€/duration and expands to the individual sessions (nothing is hidden), and the individual sessions remain deletable. New settings under **EV Charging**: *Group fragmented charges* (on by default), *Group max gap (Min)* (default 240), and *Group surplus floor (W)* (0 = use the detection threshold). Turn grouping off to keep the old per-session list.

## 16.58.2
### Fixed
- **The Battery tab's SOC chart went empty after 16.58.1.** The minute-bucketing added in 16.58.1 converted the sample timestamps assuming nanosecond-resolution datetimes, but the query returns second-resolution timestamps, so every row collapsed into a single bucket and the SOC timeline shrank to one point. Timestamps are now converted via `datetime64[s]` (resolution- and timezone-safe, matching the charging-session detector), so the full minute-resolution SOC curve is back — with the same sub-second load time as 16.58.1.

## 16.58.1
### Fixed
- **The Battery tab took >10 s to load.** `get_battery_status` iterated the 7-day sample window row-by-row with pandas `iterrows` (up to ~300k rows at a 1–2 s poll) and returned a full-resolution SOC timeline (~800 KB). It now extracts the two columns as numpy arrays and buckets them to 1-minute mean power before integrating — a battery's SOC moves slowly and mean-power-per-minute preserves the energy integral, so the SOC estimate and cycle detection are unchanged while the point count and payload drop ~30× and the load goes from ~11 s to well under a second. (The EV-log tab was already fast; no change there.)

## 16.58.0
### Added
- **Dated feed-in (export) tariff schedule — the sell price can now change over time, like the import price already could.** The feed-in tariff used to be a single fixed value, so if your export rate changed you lost the old one and every past export got re-valued at the new rate. You can now add feed-in periods under **Solar → Feed-in price changes**, each with a *From date* and a €/kWh rate. From a period's start date the new feed-in tariff applies; older data keeps the previous rate. This mirrors the existing **Pricing → Price changes** schedule for the import tariff. In the Plots kWh/€ view the export credit is valued **per bucket** at the tariff effective on that bucket's date, so historical revenue stays correct across a rate change. Config key: `solar.feed_in_schedule` (list of `{start_date, feed_in_tariff_eur_per_kwh}`); the base `solar.feed_in_tariff_eur_per_kwh` remains the fallback for dates before the first period. Fully backward compatible — an empty schedule behaves exactly as before.

## 16.57.8
### Fixed
- **The Live view looked coarse after 16.57.7's history speedup.** The flat subsample thinned the whole 2 h window to a fixed density, which smeared out fast transitions — the Live power signal can toggle every second (e.g. surplus EV charging switching on and off), and that detail sits at the right edge the user actually watches. `/api/history` now uses tiered resolution: the most recent 20 minutes are kept at full 1 s resolution and only the older part of the window is thinned. The Live sparklines stay crisp where it matters while the payload stays small (still gzip-compressed), so the load remains ~1–2 s. `?full=1` still returns the raw series.

## 16.57.7
### Fixed
- **The Live view took ~20–25 s to fully show the last two hours on multi-meter installs.** `/api/history` returned every raw sample at full poll resolution (up to ~7200 points per meter over the 2 h window), so on a setup with several meters the response ballooned past 12 MB and took 20+ seconds to build, transfer and parse — the sparklines and 2 h detail chart only filled in gradually as it arrived. The endpoint now subsamples each series to a sane density (~1000 points, always keeping the newest sample) before serialising, and gzip-compresses the response. Together this cuts the payload from multiple MB to a few hundred KB and the load from ~20 s to well under a second, with no visible change to the charts (they are only a few hundred pixels wide). The live 1 s updates refill the right edge at full resolution within seconds after a reload, so the newest part of each sparkline stays smooth. `?full=1` returns the un-subsampled series for debugging.

## 16.57.6
### Changed
- **The kWh Plots view is much faster, especially the first load after being idle.** It used to read every raw sample for the whole range (tens of thousands of rows for a 30-day view) and integrate them in-process, which was slow on a cold cache (~8–10 s). It now aggregates from the pre-built `hourly_energy` rollup (~60× fewer rows → ~1 s) with the identical compensation and local-time bucketing, falling back to the raw-sample path automatically when no rollup exists. Every fully-covered bucket is value-identical to the old path (verified day-for-day); only a partial bucket at the very edge of a rolling window — the current, still-in-progress bucket and the oldest partial day — can differ by up to the energy of the partial boundary hour (hourly rollups can't split a partial hour). `?src=raw` forces the legacy path for comparison.
### Fixed
- **The embedded Plots tab loaded twice — first gross, then net — which was slow and briefly showed the wrong value.** The iframe used to load in its last-saved raw/net state and then get re-synced to the header pill, running the (multi-second) query twice and flashing gross before net. The parent now loads the plot once already in the pill's mode via the iframe URL, and net/gross is treated as a transient view state that is never persisted, so the embedded plot always starts correct. (The heavy first query is cold-cache SQLite; it is ~2 s once warm — net and gross cost essentially the same.)

### Changed
- **The battery tile no longer prefixes charging power with `+`.** Discharge still shows a leading `−`; charging now shows the plain number, since the tile colour already conveys the direction.
### Changed
- **One net/gross switch instead of two.** In the dashboard's Plots tab the header **Net ✓ / Gross** pill and the Plots page's own "Raw (gross)" checkbox were two separate controls for the same thing, which was confusing and could disagree. The header pill is now the single control: it drives both the Live view and the embedded Plots iframe, and the Plots page hides its own checkbox when embedded (the checkbox still appears when `/plots` is opened standalone, where there is no pill). Switching net/gross on the Plots tab now works from the one pill.
### Fixed
- **The Plots page "Raw (gross)" checkbox did nothing — the plot always stayed gross.** Its inline `onchange` called `scheduleApply(...)`, but on the Plots page that function is scoped inside the init closure and is only reachable through the `window.__scheduleApplyPlots` global alias (the same alias the device checkboxes use). The inline handler therefore threw a silent `ReferenceError` and never re-requested the data, so toggling raw/net had no effect. The checkbox now calls the global alias like the other controls, so switching between net and gross works on the Plots page.
### Fixed
- **Live sparklines/2 h history could stay empty after the browser was closed or offline, until a manual raw/net toggle.** `loadHistory()` latched `_historyLoaded = true` before the fetch, so if the first `/api/history` request on reconnect came back empty or failed (the analyzer was still spinning up, or the network had just returned), the 2 h history was never retried — the tiles filled forward but the historic curve stayed blank until toggling raw/net forced a reload. It now latches only once the server actually returns history, guards against concurrent fetches, and the background poll retries every tick until the history arrives (self-healing after any connectivity gap).
### Fixed
- **Net "meter behind meter" now also nets the Live sparklines / history chart, and the mode is clearly visible.** In 16.57.0 only the live tile numbers and the Plots page were netted — the Live view's sparklines and history curves (served by `/api/history`) stayed gross, so toggling looked like nothing happened (especially when the sub-meter was momentarily idle). `/api/history` now applies the same subtraction (with a `?raw=1` bypass), and the Live toggle clears the sparkline buffer and reloads history so the curves switch net↔gross together with the tiles. The toggle is now a clearly labelled **Net ✓ / Gross** pill, and each netted tile shows a small **"net − <device>"** badge, so it is obvious whether the mode is active and which tile is affected.
### Added
- **Net "meter behind meter" display — subtract a sub-meter from the meter it sits behind (Live + Plots), virtually and reversibly.** When one meter is wired physically behind another (e.g. a wallbox on a circuit fed through the house meter), the upstream meter measures its own load *plus* the downstream one, so its tile and history double-count the sub-meter. In **Calibration → Meter structure**, any device whose parent is another meter device now has a **Net view** checkbox ("behind meter"). With it on, that device's power/energy is subtracted from its parent everywhere it is shown — the Live tile (and its chain-aware cost) and the Plots page (kWh buckets and the power-over-time total) — while the sub-meter keeps its own tile/series. It is a pure display transform: stored samples are never modified. A **Σ** toggle on the Live view and a **Raw (gross)** switch on Plots (`?raw=1`) show everything again with one click. Fully generic and config-driven (`DeviceConfig.subtract_from_parent_display`); chains (A behind B behind C) net correctly. Full de/en i18n.

## 16.56.1
### Fixed
- **The new PV-source preset UI is now fully translated (de/en).** The v16.56.0 preset dropdown, connection selector, Modbus/HTTP fields, hints and the manufacturer notes were shipped with hardcoded English strings, so they showed English inside a German UI. All of them now go through the i18n system (labels, options, hints, the section description, the preset names and setup notes, and the Test-connection messages), with German and English keys; other languages fall back to English as elsewhere. Also translated the previously-untranslated battery/grid sign options and made section descriptions translatable.

## 16.56.0
### Added
- **Manufacturer presets for the external PV / battery source — and two connection methods that work entirely without Home Assistant.** Setup → *PV / Battery data source* now has a **preset dropdown** (Huawei, SolarEdge, Fronius, SMA, Kostal, Sungrow, GoodWe, Victron, SolaX, Enphase, generic SunSpec, or manual). Picking a system auto-fills the connection method, ports, unit ids, entity names and the battery/grid sign conventions.
  - **Modbus TCP** (`Connection → Modbus TCP`): reads the inverter / dongle / energy manager directly. A **SunSpec** decoder auto-discovers the model blocks (SolarEdge, SMA, Fronius Gen24, Kostal, Sungrow, GoodWe, SolaX), plus a dedicated **Huawei** SUN2000/LUNA2000 register map.
  - **Local HTTP API** (`Connection → HTTP API`): reads the **Fronius Solar API** over the inverter's IP — no key, no HA.
  - Home Assistant and MQTT remain available and unchanged.
  - A **🔌 Test connection** button reads the source once and shows the decoded PV / battery / grid / SOC values, so you can verify a preset (and whether a sign needs flipping) before enabling it.
  - Only the fields relevant to the chosen connection are shown. New config keys under `pv_source`: `preset_id`, `modbus_host/port/unit_id/register_map`, `http_kind/base_url`. Adds an optional `pymodbus` dependency (installed automatically on update / add-on rebuild); the Modbus reader degrades gracefully if it is missing.

## 16.55.8
### Changed
- **The battery power tile now shows a signed value: charge `+`, discharge `−`.** Previously the tile showed only the magnitude and conveyed direction by colour alone. Discharge now reads e.g. `−370 W` (red) and charge `+410 W` (green), so the direction is unmistakable at a glance. Colours are unchanged.

## 16.55.7
### Changed
- **A device now keeps the same background tint on both the live dashboard tiles and the Plots page.** Previously each page picked tints independently in render order, so the same device could appear in different colours across the two views. The tint index is now a pure hash (FNV-1a) of the device key with an identical palette on both pages, so each device's colour is stable regardless of order or which devices are present.

## 16.55.6
### Added
- **Live device tiles get subtle per-device background tints** — the same palette and idea as the Plots-page groups, so each tile reads as a distinct unit. The tint is layered over the card colour (kept opaque) with a matching accent left border, assigned once per device in a stable order. The sparkline lines keep their direction colouring.

## 16.55.5
### Fixed
- **Live tile "today €" ignored the generation chain — every device was priced at kWh × consumer tariff.** So the grid meter's feed-in was valued at the consumer tariff (e.g. −7.60 € instead of the feed-in tariff), and owner circuits (Haus, Wallbox) showed a full-tariff cost even when running on battery/PV. The `/api/state` builder now overrides each tile's `cost_today` with a chain-aware value (they depend on each other, cached ~30 s): the grid meter nets **import·tariff − export·feed-in**; owner circuits pay only their **grid-served share** of today (battery/PV = free, via `compute_grid_cost_share`); the tenant pays the full tariff; PV and battery cost nothing. Config-driven and universal — grid-only/no-tenant setups fall back to the full tariff.

## 16.55.4
### Fixed
- **The grid meter's fixed-price plot showed the consumer tariff (e.g. 30.25 ct/kWh) on feed-in buckets instead of the feed-in tariff.** The bar value was already computed with the feed-in tariff, but the hover label hard-coded the consumer fixed tariff, so a −0.36 € feed-in bar read "30.25 ct/kWh". The fixed trace now shows the per-bucket rate — the feed-in tariff (labelled "Feed-in") for export, the consumer tariff for consumption — matching the value shown. `feed_in_ct` is exposed by the plots endpoint.

## 16.55.3
### Fixed
- **The grid meter's Plots price card showed a "dynamic" value for feed-in, which doesn't exist.** Feed-in is paid at a **fixed** tariff (`feed_in_tariff_eur_per_kwh`) — there is no spot/dynamic feed-in rate — but the export buckets were written to the dynamic series too (coloured by the spot traffic-light), implying a dynamic feed-in price. Export buckets now leave the dynamic series empty and show the feed-in revenue only in the fixed series; the fixed trace also renders when a card has only feed-in (negative) buckets.

## 16.55.2
### Fixed
- **Owner cost share now models the full chain per hour (tenant + battery), so every device — Haus, Wallbox, … — is only charged for its grid-sourced energy.** The 16.55.0 share used `grid_import / total_load`, which slightly overcharged the owner when a tenant and the battery were active in the same hour (the battery serves the owner only, and a grid-parallel tenant draws its share of the non-battery bus first). `compute_grid_cost_share` now derives the **owner-specific** grid rate: `PV_direct = max(0, pv − export − charge)`, `pool = PV_direct + grid_import`, `owner_nonbatt = max(0, pool − tenant_load)`, `owner_grid = owner_nonbatt · grid_import/pool`, `owner_total = owner_nonbatt + battery_discharge`, and the bucket rate is `Σ owner_grid / Σ owner_total`. Verified across every combination — much/little solar, much/little battery, and a load larger than solar+battery can cover (grid makes up the rest): a device running on battery/PV costs 0, grid+battery charges only the grid part, a pure-grid night charges full. Fully config-driven (roles from Solar/PV-source/tenant config); grid-only and no-tenant setups are unaffected (full tariff, reduces to `grid_import/total_load`). Consistent with the CO₂ owner/tenant split.

## 16.55.1
### Fixed
- **Heatmap: the visible grid meter (Netz) was coloured as an owner circuit.** When the cost grid source is the external series (EMMA `grid_ext`) but a Shelly stays the displayed Netz tile (`grid_display_device_key`), the heatmap didn't recognise that tile as the grid, so its legend read "Less/More" instead of "Import/Feed-in" (feed-in cells were already blue/purple via the fallback). The heatmap now treats both the cost meter and the display meter as grid, matching the live view, and no longer offers a duplicate synthetic grid entry in the picker.

## 16.55.0
### Fixed
- **Owner energy drawn from the battery/PV was still priced at the full grid tariff in Plots.** The per-device cost overlay multiplied every bucket by the consumer price, so a night run entirely on the battery still showed a cost. Owner circuits are now priced per bucket at the **grid-served share** of that bucket (`energy_balance.compute_grid_cost_share`): battery discharge and directly self-consumed PV cost nothing, so a battery night drops to ~0. The grid meter keeps its real import/feed-in position and tenant circuits always pay the full tariff. (The Kosten-tab range totals were already solar-aware via the effective price; this brings the time-resolved plots in line.)

### Added
- **Heatmap: PV and battery as selectable sources, with logical colours.** The heatmap can now show *when* and *how much* PV was generated and how much was charged into / drawn from the battery — the synthetic PV/battery series are offered in the device picker alongside the meters. Colours follow the source: PV generation in gold→orange (sun), battery **charge** in green (storing) vs **discharge** in amber (drawing down), and grid **feed-in / export** in blue→purple, while grid import and owner/tenant consumption keep the existing scales. The calendar and hourly grids colour negative (feed-in / discharge) values on their own scale, and the legend is role-aware.
- **Plots: subtle per-group background tints.** The kWh/CO₂/price cards of one device (and each device's timeseries) now share a faint background tint with a matching accent border, so it is obvious at a glance which plots belong together.
### Fixed
- **Grid-only homes lost their CO₂ figures in 16.54.0.** The new chain-aware `compute_co2` returned nothing when no PV/grid meter was configured, so a plain consumption-only install (no solar) showed 0 kg on the CO₂ tab. It now falls back to charging every consumption device's positive hourly energy at the grid mix (feed-in still impossible there, so never negative), with the tenant split preserved — restoring the pre-16.54.0 numbers for grid-only setups while keeping the corrected chain accounting for solar homes.

## 16.54.0
### Fixed
- **CO₂ accounting was physically wrong: feed-in produced negative CO₂ and the generation chain was ignored.** The CO₂ tab derived the household footprint from a single meter as *grid − feed-in*, valuing every exported kWh at the full grid intensity and **subtracting** it — so an hour of feed-in cancelled real grid emissions and the summary could read negative. The solar footprint likewise booked a *feed-in credit*, and per-device charts/plots drew negative CO₂ bars for a signed grid meter. Exported energy is energy that leaves the property; it can never be a negative footprint.

  CO₂ is now attributed **per hour over the whole generation chain** (`energy_balance.compute_co2`). Each consumed kWh is charged the intensity of the source that actually served it that hour: grid import at the (hourly) grid mix, self-consumed PV and battery discharge at their embodied factors (`SolarConfig.pv_embodied_g_per_kwh` / `battery_embodied_g_per_kwh`). Feed-in is charged **nothing** — the footprint is never negative. Concretely per hour, with signed grid (+import/−export), signed battery (+charge/−discharge) and PV ≥ 0:

  `PV_direct = max(0, pv − export − charge)`, `pool = PV_direct + import`, `solar_frac = PV_direct / pool`, and the blended non-battery intensity `eff = solar_frac·pv_embodied + (1−solar_frac)·grid_mix`.

- **The grid-parallel tenant is now billed the solar-blended intensity, not the flat grid mix.** A tenant circuit that draws PV surplus when it is available (and grid otherwise, never the battery) now gets a CO₂ share that follows the prevailing supply: it drops toward the PV embodied factor when solar flows and rises to the full grid mix at night. The CO₂ tab shows the owner vs. tenant split and the tenant's solar share. Previously the tenant had no CO₂ figure at all.

- **Plots priced feed-in at the consumer tariff.** The per-device cost overlay in Plots multiplied every bucket — including a signed grid meter's negative (export) buckets — by the consumer price (spot or fixed). Exported energy is now credited at the **feed-in tariff** (`SolarConfig.feed_in_tariff_eur_per_kwh`, ≈ 8 ct/kWh) instead, and its CO₂ bar is clamped to zero.

- **The daily digest CO₂ (HA sensor) was a flat grid-mix estimate.** It multiplied the whole day's consumption by the static grid factor, ignoring solar. It now uses the same chain-aware footprint (falling back to the flat estimate only when no PV/grid meter exists).

  No stored CO₂ data exists to migrate — every figure is derived on the fly from the stored per-hour kWh and grid intensity, so all historical CO₂ and cost views are recomputed correctly by this fix.

## 16.53.1
### Fixed
- **Balance tenant "today" double-counted the midnight hour.** The 16.53.0 live-store supplement capped the hourly rollups at today's midnight, but `query_hourly` bounds are inclusive, so today's midnight-hour bucket was summed from the DB *and* again via the live daily total. The hourly cap now ends one second before midnight, so the tenant "today" equals the live daily accumulator exactly.

## 16.53.0
### Fixed
- **Energy-balance tenant cost was 0 for "today" (and lagged intraday).** The Kosten-tab balance reads each device's energy from the hourly rollups, but real sub-meters (a tenant Shelly) only reach the DB on sync — so today's tenant consumption showed as 0 € until the next sync, while the synthetic PV/grid/battery series (written live) were current. `compute_balance` now accepts the live daily accumulator (`live_today_kwh` + `today_start_ts`): for any period covering today it sums the hourly rollups up to midnight and adds the live daily total for today, so the tenant cost is correct in real time with no double count. The per-device `cost_today` sensor was already correct (it used the live store); this aligns the balance with it.

## 16.52.0
### Added
- **Deducted tenant sub-meters in the meter cascade** (`DeviceConfig.deduct_from_parent`). A single utility meter that physically covers the owner *and* a tenant can now calibrate the owner correctly: a child flagged as *deduct* is **not** calibrated against the main meter — instead its (compensated) consumption is **subtracted from the meter reading** before the owner meters' drift factor is derived, and it keeps its own flat compensation surcharge. Without this, the tenant's usage inflated the shared drift factor and — worse — that contaminated factor was written onto the tenant's own meter too, distorting the tenant bill. Both the reading-log recompute and the one-shot `calibrate_meter` honour it; the cascade UI gains a per-device "Deduct (tenant)" toggle and shows the subtracted meters in the calibration summary. Backward compatible: default off = previous behaviour.

## 16.51.1
### Fixed
- **Energy-flow (Sankey) footer no longer clips.** When both a feed-in and a battery-charge summary line were shown under the diagram, the second line was drawn past the bottom edge of the fixed-height canvas and got cut off. The canvas is now taller and the bottom margin scales with the number of footer lines, so the "⚡ Feed-in" and "🔋 Battery charged" totals always stay fully inside the frame (and the diagram itself gains a little vertical room).

## 16.51.0
### Added
- **Exact energy accounting from cumulative counters.** The external PV / battery / grid source can now be given cumulative energy-counter entities (kWh) for PV production, grid import, grid export, battery charge and battery discharge. When mapped, the interval energy written to the database is the **delta of those counters between polls** instead of the trapezoidal integral of instantaneous power. Daily / weekly / monthly kWh (and the derived cost, feed-in revenue and autarky) therefore match the source system (e.g. the inverter or the Home Assistant Energy dashboard) to the decimal, rather than only to within power-integration error (~1–3 %). Signs are applied per role (grid = import − export, battery = charge − discharge, PV = production); counter resets and gaps are guarded so a discontinuity never spikes the total. The instantaneous power entities are still used for the live tile and plot. Prefer lifetime totals — they have no midnight reset and so no day-boundary gap.

## 16.50.2
### Added
- **Grid display can be decoupled from the grid cost meter** (`solar.grid_display_device_key`). This lets the cost/energy figures be derived from an accurate external grid series (e.g. EMMA `grid_ext`) while the familiar physical grid meter stays the visible, colour-coded "Netz" tile in the Live view — and the redundant cost-only series is hidden from the tiles.

## 16.50.1
### Fixed
- **Battery tab showed raw HTML** in the Power / charged / discharged / efficiency cards (the value passed to the metric card was HTML but metric values are always escaped). These now render as coloured values via a raw-HTML card helper.

## 16.50.0
### Fixed
- **Energy-flow (Sankey) now balances even when the external meters don't fully reconcile.** House inflows always equal what the devices consumed; any PV that isn't direct-to-house, stored, or already metered as export is attributed to feed-in, so the house is never over-supplied.
- **Standby tab no longer flags the grid/PV meter as a "waster".** The net meter is excluded from standby analysis (its base load is whole-house import, not appliance standby).
### Added
- **External PV / battery / grid devices are now selectable in Settings.** When the external PV source is enabled, the synthetic `pv`, `battery` and `grid_ext` devices appear (read-only) in the device dropdowns, so PV-production / battery / grid-meter settings can actually be pointed at them.
### Added
- **Battery tab is much richer.** New: stored kWh vs capacity, charge/discharge today (in/out), a state-of-charge history chart, equivalent full cycles, a time-to-full / time-to-empty forecast, and a measured/estimated SOC-source badge. Round-trip efficiency now falls back to the nominal configured value (labelled) instead of reporting a nonsensical figure from a partial cycle.
- **Battery in the energy-flow (Sankey) diagram.** PV → Battery (charging) and Battery → House (discharging) are now separate flows, so PV that charged the battery is no longer miscounted as house self-consumption and the diagram balances.
### Fixed
- **Energy-flow no longer over-scales / shows an orphan Grid node.** Bars are scaled to the largest of the source/consumer sums (PV and feed-in no longer overflow the frame); the Grid node only appears when there is real grid import; feed-in and battery-charge are labelled below the house.
### Changed
- **Grid (Netz) tile and plot are now signed.** Feed-in shows as a NEGATIVE value in green, grid draw as a POSITIVE value in red; the live plot draws feed-in below the zero line (green) and draw above it (red). PV and battery tiles keep showing magnitude with direction conveyed by colour.
- **Removed manual reload buttons; everything auto-refreshes.** The Heatmap ↻, EV ↻ and Sync-status refresh buttons are gone: Heatmap selectors now apply on change and the tab auto-refreshes, the EV tab already auto-refreshed, and the Sync device/last-sync panel now refreshes itself every 5 s.
### Fixed
- **Grid feed-in / export is now recorded (was structurally always 0).** For a bidirectional grid meter the stored per-interval energy was import-only — the per-phase export counters (`*_total_act_ret_energy`) were persisted but never subtracted — so hourly energy could never go negative and every feed-in figure was stuck at 0. Energy is now signed net (import − export) at both computation sites (`core/energy.py` live/sync path and `io/database.py` CSV path). Consumption-only meters have no export counters, so their values are unchanged.
- **Feed-in, revenue, CO₂ export credit, self-consumption and autarky are now correct** on the Solar / Cost / CO₂ tabs, which all derive feed-in from negative grid energy. Autarky is now computed directly from grid import (independent of the self-consumption override) so the two figures can no longer contradict each other.
### Note
- Existing history was stored import-only; run a **full re-sync** (Settings → Sync, full mode) once after updating so past days are recomputed with signed energy.
### Fixed
- **NILM appliance hints no longer reappear on PV / battery tiles.** The live-poll updater re-created the appliance-chip container on every refresh even for flow devices, undoing the hide applied at first render. Flow devices (PV, battery) now stay free of NILM hints on live updates too.

## 16.46.6
### Added
- **Battery Live tile shows energy IN and OUT today separately** — charged today (green ↓) and discharged today (red ↑), instead of a single direction figure.
- **Grid meter Live plot is colour-coded by direction** — green while exporting (feed-in), red while importing (drawing from grid). Applies to the device selected as the grid meter (Settings → Solar → grid meter) or the synthetic external grid series.
### Changed
- **Flow devices (PV, battery) only show fields they actually have.** The expandable detail with voltage / current / cos φ / frequency / phases and the NILM appliance hints are hidden for PV and battery, which carry no such data — only power and (for the battery) charge/discharge and state of charge are shown.

## 16.46.5
### Fixed
- **Battery Live tile no longer stuck at 0.000 kWh.** The daily energy accumulator was in-memory only (reset on every restart) and showed only discharge. It is now seeded from the database (survives restarts, reflects the whole day) and shows the direction-appropriate daily energy: charged-today while charging, discharged-today while discharging.
### Added
- **PV / battery tile numbers are colour-coded by direction** — green while producing / charging, red while consuming / discharging. The PV Live plot is always green.

## 16.46.4
### Fixed
- **Live sparklines now share a common real-time x-axis.** They were plotted by sample index, so a sparse series (e.g. an external PV/battery source polled every 15 s) scrolled visibly faster than a dense Shelly series in the same window. Points are now positioned by timestamp over the selected window, so all device plots advance at the same rate.

## 16.46.3
### Changed
- **All configuration is now managed in the Settings menu only.** The inline Solar/PV quick-config panel on the Solar tab was removed; the tab links to Settings instead (single source of truth). The Settings menu's Solar section gained the previously missing fields: PV-production device, and the PV/battery embodied-CO₂ factors.

## 16.46.2
### Added
- **Battery Live sparkline is now colour-coded by direction** — green while charging, red while discharging (split at the zero line).

## 16.46.1
### Fixed
- **Live battery SOC and friendly synthetic-device names now actually appear.** The additions in 16.46.0 were applied to a legacy `/api/state` builder; they are now in the live one, so the 🔋 SOC badge and the PV / Battery / Grid (ext.) labels show on the Live view.

## 16.46.0
A full correctness pass over the app. Highlights:

### Fixed
- **Data retention was completely broken.** The monthly-compression query contained doubled `%%` format specifiers, so `month_ts` evaluated to `NULL` and the `INSERT` failed silently — old data was never compressed and never deleted, so the database grew without bound and the monthly-aggregate path stayed empty. Fixed; retention now compresses and prunes as intended.
- **Tariff comparison priced every dynamic tariff at a flat wholesale price.** The spot-price lookup used the row index instead of the hour's timestamp, so every dynamic/spot tariff (Tibber, aWATTar, Ostrom, …) was costed at a constant 5 ct/kWh regardless of the real price history. It now aligns each hour of consumption to its actual spot price.
- **Tariff comparison under-counted annual consumption.** Annual kWh was extrapolated from *device-hours* rather than wall-clock hours, underestimating by roughly the number of meters (and double-counting a main meter against its sub-circuits). Consumption is now aggregated per wall-clock hour across the primary meters.
- **CO₂ totals double-counted the grid meter against its sub-circuits** (grid + house + tenant), inflating the headline figures. Grid CO₂ is now taken from the grid meter alone when one is configured.
- **Invoice / Excel / bundle exports silently processed only the first two devices.** All configured devices are now exported.
- **Energy-flow (Sankey) over-supplied the house** when PV was measured but no signed grid meter was configured — grid import is now recomputed so the diagram balances.
- **Spot-cost used the current calibration factor for all history** instead of the factor in effect at each timestamp; standby and time-of-use classification used UTC instead of local time; the report period label was off by one day; a tenant invoice could crash on an empty date range; and the live cost delta was priced at the fixed tariff even under a dynamic one. All fixed.
- **Battery totals under-counted throughput** (only energy inside completed cycles was summed) and the state-of-charge curve drifted from an assumed 50 % start — throughput now covers the whole window and the curve is anchored to the measured SOC.
- Hardened two front-end paths (calendar heatmap against a non-numeric year; battery/advisor cards against missing numeric fields).

### Added
- **PV amortization** (Solar tab) — estimates the annual benefit (self-consumption savings + feed-in revenue) from the last 12 months and shows the payback time and progress against the configured investment.
- **Battery state-of-charge** now shows live on the device tile (🔋 badge) for the external battery source.
- **Friendly names** for the external PV / battery / grid devices on the Live view (PV / Battery / Grid (ext.)) instead of the raw keys.

## 16.45.3
### Fixed
- **Solar-effective device cost could exceed the full tariff.** The effective €/kWh divided the net grid bill by the supply-side owner consumption; when the PV-production history is still thin (so the derived consumption is understated) — especially after subtracting a tenant load — the denominator became tiny and the price shot above the grid tariff. The effective price is now clamped to `[0, full tariff]`: self-consumed solar can only ever make a kWh cheaper than the grid, and the figure degrades gracefully to the full tariff until enough PV history has accumulated.
- **Live device cards no longer jump when the appliance (NILM) hint flickers.** The appliance-hint row was added and removed from the card depending on whether a detection was present, resizing the card between polls. The row is now always present with a reserved height and only its contents change.
### Changed
- **Live plots default to a 2-hour window.** The Live view opened at a 1-minute window; it now defaults to 2 h (all zoom buttons still available).

## 16.45.2
### Changed
- **Costs tab prices devices by their real cost after solar.** The per-device cost cards priced every kWh at the full grid tariff, which overstates the owner's real cost once PV/battery cover most of the consumption. With a balance available, owner devices are now priced at the **effective €/kWh after solar** = (net grid bill) ÷ (owner consumption); the grid-meter card shows its real **net position** (import cost − feed-in revenue); tenant circuits keep the full tariff. Each owner/grid card also shows the "without solar" full-tariff figure for comparison. Without a PV/grid source the classic full-tariff cards are unchanged.
- **Energy-balance table shows the battery from the storage's point of view.** Battery **charge** is now a separate row (positive, energy stored) and **discharge** is shown negative (energy released), instead of a single positive discharge row.

## 16.45.1
### Fixed
- **CO₂ solar-footprint effective intensity was inconsistent.** The footprint's grid share reused the per-device operational CO₂ (which sums overlapping sub-meters) while the load came from the supply-side balance, so the effective intensity could read implausibly high. The footprint card is now derived entirely from the energy balance — grid import × grid intensity, minus a feed-in credit, plus the embodied CO₂ of self-consumed PV and battery output — over the same load basis, so the effective intensity is consistent.

## 16.45.0
### Added
- **Solar-aware cost breakdown (Costs tab).** With a PV and/or grid source configured, the Costs tab now shows an **Energy balance** table across today / week / month / year: PV production, self-consumption, grid import, feed-in, battery discharge and self-sufficiency in kWh, and below them the money — grid drawn (€), feed-in earned (€), self-consumption saved (€), and the **net electricity cost** (grid drawn minus feed-in earned). A **tenant (billed)** line is shown when tenant sub-circuits are configured; tenant consumption is always priced at the full consumer tariff regardless of the owner's solar. Without a solar/grid source the tab is unchanged. The whole breakdown is derived generically from the configured grid meter, PV series, battery series and tenant device keys, so it works for any inverter/battery — Shelly-measured or bridged in via the external PV source.
- **Embodied CO₂ and solar footprint (CO₂ tab).** Grid-only accounting counted self-consumed solar and battery output as zero carbon. They are not: manufacturing the panels and cells emits CO₂ that is amortised over the energy they deliver. The CO₂ tab now adds a **Solar footprint (this month)** card — net footprint and effective intensity (g/kWh), the operational grid share, the **embodied** CO₂ of self-consumed PV and of battery-delivered energy, and the CO₂ **avoided by solar** versus buying the same energy from the grid. Two new lifecycle factors are configurable under Solar: `pv_embodied_g_per_kwh` (default 40 g/kWh, IPCC median for rooftop PV) and `battery_embodied_g_per_kwh` (default 60 g/kWh discharged).
### Fixed
- **External battery / PV / grid devices showed 0.000 kWh and contributed no energy to any calculation.** The external PV source ingested only instantaneous power for its synthetic `pv`, `battery` and `grid_ext` devices; the hourly energy rollup sums per-sample interval energy, which was never written, so every rollup was zero (visible as a battery stuck at 0.000 kWh, and PV/battery contributing nothing to autarky, sankey, costs or CO₂). The source now integrates interval energy between samples (trapezoidal, capped at 10 min like the Shelly ingest) and writes it with each sample, and maintains a per-device daily energy accumulator so the Live tile shows a meaningful "today" figure (PV produced, battery discharged, grid imported).
### Changed
- **The Home Assistant add-on now persists all Solar settings.** The add-on regenerates `config.json` from its options on every start, so Solar fields absent from the options schema were reset on restart. `kw_peak`, `battery_kwh`, `co2_production_kg_per_kwp` and the two new embodied-CO₂ factors are now part of the add-on options/schema and survive restarts.

## 16.44.3
### Fixed
- **Live sparklines stopped rendering (regression in 16.44.2).** The negative-value change referenced the padding constant before it was declared, throwing a runtime `ReferenceError` (a temporal-dead-zone error that a syntax check does not catch) which blanked every Live sparkline. The zero-baseline is now computed after the padding is defined.

## 16.44.2
### Fixed
- **Live sparklines clipped negative values.** The per-device Live sparkline forced its lower bound to zero for the power metric, so negative readings — grid feed-in and battery discharge, now common with signed grid meters and the external battery source — were clipped at the baseline. The sparkline now keeps zero in view, draws negative values below a zero baseline, and shows a faint zero line when the series crosses zero.
- **Live appliance (NILM) hints flickered.** The per-device appliance detection identified from the single latest power reading each poll, so a jittery instantaneous power made the hint chips appear and disappear between refreshes. Detection now uses a short trailing median of the recent power and drops low-confidence guesses, so an uncertain detection stays quiet instead of toggling.

## 16.44.1
### Fixed
- **Battery status crashed once a battery device had data.** `get_battery_status` read the `timestamp` column from `query_samples` as a raw integer, but that query returns a pandas datetime, so building the SOC timeline raised `int() argument must be … not 'Timestamp'` (previously latent because no battery had samples; now reachable via the external PV/battery source). Timestamps are coerced from datetime to epoch seconds, so the SOC timeline and cycle detection work again.

## 16.44.0
### Added
- **Universal external PV / battery data source.** PV and battery systems that are *not* measured by a Shelly can now feed the analyzer directly. Common inverters and batteries (Huawei, SolarEdge, Fronius, SMA, Kostal, Sungrow, GoodWe, …) are already integrated in Home Assistant, so the default source reads their entities over the Home Assistant REST API; alternatively the values can be subscribed from MQTT. Configured under **Settings → PV / Battery data source** (`pv_source`): PV production, battery power, battery state-of-charge, and optionally the grid connection and total house load, each mapped to an HA entity or an MQTT topic, with configurable sign conventions and poll interval. The readings are ingested as synthetic devices (`pv`, `battery`, `grid_ext`) into the same energy database and live store used by Shelly data, so autarky, self-consumption, PV yield, the energy-flow (sankey), battery SOC, spot cost and CO₂ all work with real production/storage figures instead of a grid-derived estimate. When running as a Home Assistant add-on, leave the URL and token empty to use the Supervisor proxy automatically (the add-on now requests `homeassistant_api`).
  - The Solar endpoint now reports measured PV production, battery charge/discharge and (when an SOC entity is provided) the real state-of-charge; the Battery view falls back to the external battery when no Shelly battery is configured; the energy-flow diagram now also honours a grid meter and a measured PV series.
### Changed
- **Add-on options now cover the dynamic spot-price tariff and the PV source.** The Home Assistant add-on renders `config.json` from `options.json` on every start, so any setting absent from the options was reset on restart. The add-on schema/options and `run.sh` now also emit the `spot_price` and `pv_source` blocks (both optional, disabled by default), so the dynamic-tariff toggle and the PV-source configuration survive restarts. Enabling the dynamic tariff triggers a spot-price fetch immediately.
### Fixed
- **Plots device selector no longer says "max. 2" in non-English languages.** The per-device plots change in 16.43.0 removed the two-device cap, but several translations (and the `ui.view` label in every language) still advertised a two-device maximum. Cleaned up across all nine languages; added the missing translations for the new plots and grid-meter strings.

## 16.43.0
### Added
- **Plots page now renders every configured device.** The Plotly "Plots" page was previously hardcoded to a maximum of two devices (both in the backend `plots_data` builder and in the frontend, which capped the device selector at two). It now generates one block per configured device, each showing that device's kWh, CO₂ and Price charts. The plot cards are created dynamically per device, and the device selector no longer enforces a two-device limit; with no explicit selection every configured device is shown.
- **Grid-meter role in the Solar/PV section.** New optional `solar.grid_meter_device_key` setting for installs that have no dedicated PV-production CT but do have a Shelly on the grid connection measuring signed net power (positive = grid import, negative = feed-in). When set, the analyzer derives feed-in (export), grid import and feed-in revenue from that single signed meter. Backward compatible: empty by default, and a dedicated PV meter still takes precedence when both are configured. Exposed in the settings page and persisted in the config.

### Changed
- **Add-on options now cover weather, CO₂ and solar.** The Home Assistant add-on renders `config.json` from `options.json` on every start, so any setting absent from the options was lost on restart. The add-on schema/options and `run.sh` now also emit `weather`, `co2` and `solar` blocks (all optional, disabled by default), so those settings persist across restarts.

## 16.42.0 - 2026-07-24
### Added
- **Meter cascade (hierarchy).** Calibration used to be strictly per device. Anyone with several sub-meters behind ONE main meter (e.g. "House" + "Wallbox") ended up comparing the main-meter reading against a SINGLE sub-device — which yields a nonsensical factor (the main meter measures both together). You can now model an arbitrary meter structure: any number of **main meters** (with name + serial number), and every Shelly device is assigned to its parent meter (a main meter or another measuring device → arbitrary cascade depth). A main meter always calibrates against the **sum of its direct `em` children** — switches and deeper sub-sub-meters are never counted (no double counting).
  - Backend: new `MainMeter` (id/name/serial) + `AppConfig.main_meters`, `DeviceConfig.parent`; endpoints `GET/POST /api/meters`, `DELETE /api/meters/<id>` (detaches assigned devices instead of orphaning them). Fully **backward compatible**: existing (flat) configs load unchanged (`parent=""`, `main_meters=[]`).
- **Meter-reading log instead of start/end entry.** For each main meter you log the **meter reading** from time to time (`MeterReading{ts,kwh}`); the app derives the calibration factor automatically from the deviation BETWEEN consecutive readings and applies it **dated and retroactively** to exactly that period. A single reading is the starting value (no factor yet). Older readings can be inserted at any time (the affected period is recomputed). **Trend chart** of the deviation over time, readings table with "factor from here" + delete. Endpoints `POST/DELETE /api/meters/<id>/reading`. Drift-free via raw (uncompensated) kWh in the back-calculation (`query_hourly(compensate=False)`).
- **Factor for consumption BEFORE the first reading.** That pre-period has no measurement of its own and is extrapolated with the **consumption-weighted overall factor** (total meter Δ / total raw Δ across all intervals) — not the simple mean of the percentages, which over-weights short/noisy intervals. Implemented as a dated pre-period step so the existing step function applies it retroactively.
- **Setup wizard: "Calibrated main meter" step.** Right after the Devices step you can create the official (calibrated) grid meter with its **serial number**, assign the matching Shelly sub-meters, and enter the **current meter reading as the starting value** — so there is a calibrated baseline from day one. Skippable; first-time setup only.
- New UI strings (`cal.*`, `setup.mainmeter.*`) in DE + EN; full 9-language sweep to follow.

### Fixed
- **`update_device` (PUT /api/devices/<key>) silently discarded the calibration history.** Rebuilding `DeviceConfig` dropped `compensation_history` → every device edit wiped all dated calibration entries. The history (and the new `parent`) are now preserved.

## 16.41.5 - 2026-06-17
### Fixed
- **`pip install` shipped only Python files, not the HTML templates / static assets / i18n JSON.** `pyproject.toml` had no `package_data` / `include-package-data`, so installing the wheel into a fresh environment (typical for Docker / Home Assistant add-ons / venvs) left `web/templates/setup.html`, `web/templates/settings.html`, `web/templates/widget_page.html` and any future `web/static/**` + `i18n/**` resources out of the installed package. The first user-visible symptom was `/setup` returning the literal string `Setup wizard not available` (the fallback when `templates/setup.html` cannot be found at runtime) — but `/settings` and `/widget_page` would have failed the same way. Added `include-package-data = true` + an explicit `[tool.setuptools.package-data]` glob for the three resource trees, plus a `MANIFEST.in` so the sdist carries the same files. A fresh `pip install .` followed by `python -c "import shelly_analyzer, pathlib; p = pathlib.Path(shelly_analyzer.__file__).parent / 'web' / 'templates' / 'setup.html'; assert p.exists()"` now succeeds.
- **`GET /api/v1/<anything>` always returned `handle_v1_request() missing 2 required positional arguments: 'db' and 'cfg'`.** The Flask dispatcher in `web/blueprints/api_data.py` was calling the v1 router with only `(path, state)` — the router itself expects `(path, params, db, cfg)`. Every `/api/v1/...` call therefore raised a `TypeError` that the route's broad `except Exception` swallowed into the user-facing JSON error, so the entire v1 API surface (`/devices`, `/costs`, `/spot_prices`, `/co2`, `/status`, `/openapi.json`) was dead. Dispatcher now passes `dict(request.args), state.storage, state.cfg`. Added a `/health` (alias `/healthz`) endpoint returning `{"ok": true, "data": {"status": "ok"}}` so external monitors / Home Assistant add-on healthchecks have a fast, side-effect-free probe.

## 16.41.4 - 2026-06-11
### Fixed
- **EV log understated the current/just-ended charging session.** `detect_charging_sessions` reads from the `samples` table, which only grows on the autosync cadence (default 1 h). A user looking 35 min into a 68-min, 10.5 kW session saw ~6.2 kWh instead of ~11.9 kWh — and a session that started after the last sync was invisible altogether. The high-frequency live-store points (~2 s spacing) were already in memory but never fed into the detector. New `_ev_extend_with_live(df, dev_key)` in `web/action_dispatch.py` projects the post-cutoff live slice into synthetic `(timestamp, total_power, energy_kwh)` rows (trapezoid-integrated, 10-min delta cap to mirror DB ingest), then `ev_sessions` runs detection over the merged frame. Unit-tested with a synthetic DB-standby + live-charging scenario: 30 min × 10.5 kW correctly reports 5.25 kWh; without the extension the same scenario detected 0 sessions.

## 16.41.3 - 2026-06-10
### Fixed
- **Saved UI language reset to English on every restart.** A leftover guard in `web/app_context.py` overwrote `cfg.ui.language` with `"en"` on boot ("per user request" from an earlier release). The setting was persisted to disk correctly, just ignored at startup — so picking Spanish/French/etc. in Settings looked like it worked until the next process restart. Removed the override; `state.lang` now reflects the saved `cfg.ui.language` (normalised against the supported list, falls back to `en` if unset/invalid).
- **"Base fee split" and "Tools / Exports" section headers were hardcoded English in every language.** The two new sections from v16.41.0 didn't carry `settings.section.*` translation keys at all, so `T("settings.section.base_fee_split", "Base fee split")` always fell through to the literal English fallback even in German mode. Added section-title keys for both, plus `settings.section.auto_rules` (also missing), in all 9 supported languages. Filled the remaining DE+EN-only gaps (`demo`, `ssl`, `device_control`, `ios_widget`, `supported_devices`) so the Settings navigator reads cleanly in es/fr/pt/it/pl/cs/ru as well.
- **v16.41.x tenant / base-fee / tools / Tenants-tab strings only existed in DE+EN.** The seven extra languages relied on the `t()` English fallback for ~80 keys — coherent but inconsistent (a Spanish UI suddenly switching to English mid-section). Added full translations for `tenant.bill.*`, `settings.base_fee_split.*`, `settings.tools.*` and `web.tenants.*` to es/fr/pt/it/pl/cs/ru.

## 16.41.2 - 2026-06-10
### Fixed
- **Stray "1"/"2" between tenant name and address in invoice PDF.** v16.41.0 prepended `tenant.unit` as its own line into the customer block, so the unit identifier rendered as a bare number under the name. Dropped — `unit` is kept in config (Settings → Tenants) for tenant identification but no longer appears in the PDF address area. The proper place for "Apt 1A" / "Whg 1" stays the tenant name itself.
- **"Configure in Settings" link from the Tenants tab didn't actually jump to the tenant section.** `/settings#sec-tenant` triggers a browser hash, but the settings page replaces `#main` async on load — the native anchor jump fires before the section exists. Added explicit `scrollIntoView` after `renderAll()` plus a brief green highlight so it's clear what was navigated to.
- **Hardcoded English in the Tenants tab and base-fee-split / Tools sections.** Many strings (`Base fee split across sub-meters`, period pills `Letzter Monat` / `Letztes Quartal`, table headers `Item`/`Net`/`VAT`/`Total gross`, etc.) bypassed the i18n layer. New translation keys `settings.base_fee_split.*`, `settings.tools.*`, `web.tenants.*` in EN + DE; webdash uses the runtime `t()` helper, settings page uses `T()` against `/api/i18n`. Tenants tab period pills now respect the configured UI language — DE shows "Letzter Monat", EN shows "Last month".

## 16.41.1 - 2026-06-09
### Fixed
- **Single-tenant PDF showed 100 % base-fee share regardless of split mode.** The `/api/tenants/invoice` endpoint pre-filtered `svc_tenants` to just the requested tenant before calling `generate_tenant_bills`. With one tenant in the pool, `by_kwh` computes `tenant_kwh / tenant_kwh = 1.0` and `off` computes `1 / max(len(tenants), 1) = 1.0` — i.e. the lone tenant always pays the full base fee. The preview endpoint (`/api/tenants/bill`) was unaffected because it always passes the full pool. Fix: build bills for the full pool, then filter `report.bills` by `tenant_id` only when rendering PDFs. Per-tenant PDFs now match what the preview shows.

## 16.41.0 - 2026-06-09
### Fixed
- **Hardcoded German strings in tenant bills.** `services/tenant.py` was emitting `"Allgemeinstrom (Anteil X/Y Pers.)"` and `"Grundpreis (anteilig X Tage)"` directly even with English UI. New i18n keys `tenant.bill.line_energy` / `line_common` / `line_base_fee` (EN+DE), `generate_tenant_bills` now takes a `lang` argument that both `/api/tenants/bill` and `/api/tenants/invoice` thread through from `state.lang`.
- **Tenant invoice base fee ignored the new `pricing.base_fee_split` config.** Old code: equal split among tenants (`/ max(len(tenants), 1)`), regardless of who consumed what. New code: respects the configured mode — `off` keeps equal-split (legacy), `manual` sums each tenant's per-device share percentages, `by_kwh` weights by the tenant's actual kWh in the period. A two-pass walk over the tenant list computes everyone's period kWh first so the `by_kwh` allocation is consistent and stable.
- **Tenant address missing from invoice PDFs.** The Settings tenant editor had `address` / `phone` / `email` / `vat_id` fields but `services.tenant.TenantDef`, `GET /api/tenants`, the `SvcTenantDef` mapper in both bill endpoints, and the PDF-customer dict all dropped them on the floor. Now plumbed end-to-end: address is rendered into the PDF customer block as multi-line, prefixed with unit if set.

### Added
- **`GET /api/exports/list` + `POST /api/exports/delete`** — file-tree browser over the export root (respects `ui.export_directory`). List returns `{root, files:[{rel_path,name,size,mtime,ext}], total_size, exists}`. Delete takes `{rel_paths:[...]}` and refuses anything that escapes the root (`..` or symlinks); empty parent dirs are intentionally kept so the next export doesn't have to re-create them.
- **Settings → Tools / Exports → 📁 Export folder browser** with auto-load: sortable file table (modified-time desc), per-row download + delete buttons, multi-select with bulk-delete, root path + total size in the header. Lets you tidy up exports remotely when the analyzer is in a data center with web-only access.

### Changed
- **Tenants tab is now read-only invoice export.** All editor controls (enable, billing period, common areas, tenant rows with name/unit/persons/devices, add/save buttons) are gone — tenant configuration lives exclusively in **Settings → Tenants** as it always did, and the duplicate editor in the Tenants tab from v16.40.0 was confusing. The tab now shows a slim status strip (🏘 N tenants · …) with a `⚙ Configure in Settings` link, then the existing period-pills + per-tenant export cards.

## 16.40.0 - 2026-06-09
### Removed
- **Export tab.** The standalone Export tab is gone — its six action buttons (PDF summary, per-device invoices, Excel, day report, month report, bundle ZIP) have moved to **Settings → Tools / Exports**, and tenant-specific invoice PDFs are now handled by the redesigned Tenants tab. The underlying backend actions (`export_summary`, `export_invoices`, `export_excel`, `report`, `bundle`) are unchanged; only the UI entry points moved.

### Added
- **`ui.export_directory` config field** — absolute path that overrides where every export action writes its output (previously hard-wired to `cfg-dir/exports`). Empty string keeps the legacy default. If the configured path can't be created at run time the export silently falls back to the default location so a disconnected NAS mount never causes a hard error. The `/files/<rel>` download route honours the same override so download links work without restart.
- **Settings → Tools / Exports** custom section with the relocated 6 buttons, date-range inputs (start/end/anchor), bundle-hours input, and an "Export directory" text field with a `💾 Save export directory` button. Results show inline as a card with download links.
- **Tenants tab — redesigned invoice export.**
  - Period preset pills: `Letzter Monat` / `Letztes Quartal` / `Letztes Halbjahr` / `Letztes Jahr` — all four resolve to the most recently *completed* period (e.g. on 2026-06-09 → May 2026, Q1 2026, H2 2025, 2025).
  - Free date range with auto-clear of the active preset when either date is edited; a header label shows the resolved period (`Mai 2026 · 2026-05-01 → 2026-05-31`).
  - One card per configured tenant with "📊 Preview" (inline line-item breakdown) and "🧾 PDF" (download) buttons.
  - Bulk actions: "📊 Preview" (all tenants) and "📦 PDFs (all)".
  - New `POST /api/tenants/invoice` endpoint: takes `{tenant_id|"all", period_start, period_end, tariff_mode}`, runs the same `generate_tenant_bills` pipeline as `/api/tenants/bill`, and renders each bill through `services.export.export_pdf_invoice`. Returns `{files: [{name, url, tenant_id, tenant_name, total_gross, total_kwh}]}`.

## 16.39.0 - 2026-06-09
### Added
- **Base fee split across sub-meter devices on per-device invoices.** When several Shellys sit behind a single main meter, the yearly base fee (`pricing.base_fee_eur_per_year`) is no longer charged in full on every per-device invoice. New `pricing.base_fee_split` block controls how it's attributed:
  - `mode: "off"` — legacy behaviour, each device invoice carries the full base fee. Default for backwards-compat.
  - `mode: "manual"` — fixed percentage per device (`manual_shares: {device_key: pct}`). Inputs are normalized to 100 % across all configured devices on read, so a 50/50 entered as 50/50 stays 50/50, and 60/40 stays 60/40, but 60/60 normalises to 50/50 — total billed base fee always equals the configured `base_fee_eur_per_year`.
  - `mode: "by_kwh"` — pro-rate by each device's actual kWh in the resolved invoice period. A device with zero consumption pays zero; if all devices had zero consumption the split falls back to equal.
  - New helper `PricingConfig.base_fee_share_for_device(device_key, period_kwh_by_device=None) -> float` (0..1). Invoice path multiplies `base_fee_day_net()` by this share before adding it as a PDF line item.
- **Settings → Base fee split section (right below Pricing).** Mode selector with three options, live-normalized percentage and €/year columns next to each device input, "Even split" and "From last 30d kWh" quick-fill buttons. The 30d-kWh button hits the new `GET /api/devices_kwh?days=N` endpoint which pulls totals from `hourly_energy` for every configured device.

## 16.38.0 - 2026-06-08
### Changed
- **EV-Log wallbox chart: dynamic month range + always-on kWh labels.** The 24-month bar chart no longer always renders 24 months — it now starts at the *first* month in the last 24 where the wallbox actually charged and rolls forward to the current month. Months with no detected charging history at all give an empty chart instead of 24 flat baselines. Every non-empty bar also gets its kWh value rendered as a label now: bars with vertical headroom keep the label above the rectangle as before, but bars that already touch the top of the chart (the tallest month) get the label drawn inside the top of the bar in white, so the value is never silently dropped. Visual: instead of a near-empty 24-month strip with one big bar and one smaller bar (only the smaller one labelled), the chart now zooms to just the months that have charging data and labels every bar.

## 16.37.1 - 2026-06-07
### Fixed
- **Calibration tab nav-label rendered as `{web_tab_calibration}`** instead of "Calibration". The i18n key was added to the dict in `services/webdash.py`, but the dashboard HTML on `/` is rendered by `web/__init__.py::_render_dashboard_html`, not by the `_HTML_TEMPLATE` block in `webdash.py` (that path is only used by the dead BaseHTTPRequestHandler). Added the key to the right render dict so the tab label now reads "Calibration".

### Removed
- **Old "Mess-Kompensation" section in Settings.** With the dedicated Calibration tab (📏) covering all editing, the Settings-side block was redundant. Removed the section from the section list, dropped the `renderCompensation` / `loadCompensation` / `setCompManual` / `calibrateComp` helpers, and stopped dispatching `s.id === "compensation"`. The backend `/api/compensation`, `/api/compensation/set` and `/api/compensation/calibrate` endpoints are kept for scripted use.

## 16.37.0 - 2026-06-07
### Added
- **Time-stamped calibration history (per device) + new Calibration tab.** Measurement compensation is no longer a single scalar that retroactively rewrites the entire history — every device now carries a `compensation_history` list of time-stamped entries (`effective_from_ts`, `percent`, `note`, plus the meter reading the entry was derived from when available). The DB read layer applies the right factor for each sample row using a vectorized step-function lookup (`numpy.searchsorted` against the entry boundaries), so reading any historical range automatically picks up the calibration that was in force at that moment. Samples whose timestamp is older than the first history entry fall back to the legacy `compensation_percent` scalar, so existing configs keep working unchanged.
  - **API:** `GET /api/compensation/history[?device=K]`, `POST /api/compensation/history` (direct percent OR derived from a meter-reading delta over a chosen time range), `DELETE /api/compensation/history` (by `effective_from_ts`).
  - **UI:** new top-level *Calibration* tab (📏) lists each device with (1) a step-function line chart of compensation % over time (one dot per entry, line stretches to *now*, hover-tooltip with date + percent + note), (2) a sortable table with Δ to the previous entry and the meter / raw kWh that produced it, and (3) an "Add entry" form that toggles between **Direct %** and **Compute from meter reading** modes.
  - **Live data:** the realtime / MQTT pipeline now picks up the latest history entry as the *current* factor (no scalar mirror loss-of-precision), so a freshly-added calibration takes effect on the next sample without restarting the service.

## 16.36.0 - 2026-06-04
### Changed
- **EV-Log 24-month chart: strip wallbox standby + show price/cost.** The chart now only counts hours where the wallbox actually drew charger-level power (≥ `ev_charging.detection_threshold_w`, default 1500 W), filtering out the permanent ~50 W standby load that previously inflated every month to ~30 kWh and made real charging months barely stand out. Months without real charging now correctly render as a flat baseline. Each bar carries its kWh value as an inline label above the rectangle (skipped when the bar already touches the top), and the hover tooltip shows kWh + €. The card header displays the currently configured consumer tariff (`pricing.effective_pricing_for_date(today).unit_price_gross()` — falls back to `electricity_price_eur_per_kwh`) and the threshold used. Footer line now adds the total cost alongside the total kWh.

## 16.35.0 - 2026-06-04
### Added
- **EV-Log: 24-month wallbox consumption chart.** New card between the overview and the daily heatmap shows monthly kWh totals for the last 24 calendar months as a bar chart with y-axis ticks, x-axis labels (year tag on each January), per-bar hover tooltips, and a footer summary (`N months with data · X.X kWh total`). Months without data render as a flat baseline so the gap is visible instead of silently dropped. Sourced from the pre-aggregated `hourly_energy` table on the analyzer DB, with a per-device 10-minute cache so filter-bar toggles (7d/30d/90d/1y) stay sub-second after the first call. Independent of the session-window filter — the chart always shows the whole tracked history.

## 16.34.1 - 2026-05-30
### Fixed
- **v16.34.0 rendered a blank page in every tab.** The new EV-Log session card embedded the session id with `\'` quote-escapes; the HTML template renderer collapses backslashes early, so what reached the browser was `deleteEvSession('' + idAttr + '')` — a JavaScript syntax error in the inline `onclick`, which aborted the entire bundled `<script>` and left the whole page empty. Replaced with the `&#39;` HTML entity (matching the pattern used elsewhere in this file) so the rendered JS parses cleanly.

## 16.34.0 - 2026-05-30
### Changed
- **EV charging log — dramatically faster and prettier.**
  Backend: `detect_charging_sessions` was rewritten as a vectorized numpy routine instead of iterating each sample in a Python `for` loop with `iterrows()`. On a typical 30-day wallbox history (~86k samples) detection now runs in ~2 ms instead of the multi-second loop that previously made the `/api/ev_sessions` request feel hung. An in-process detection cache short-circuits repeat calls until new samples arrive (sub-millisecond on cache hit). The endpoint also limits the underlying DB read to the requested time window (default last 90 days, `?days=N` overrides, 1..730), so /api/ev_sessions no longer drags in unbounded history.
  Frontend: the EV-Log tab is no longer a dense grey table. New layout has (1) a time-window filter bar (7d / 30d / 90d / 1y) wired to the new `?days=` backend parameter, (2) a top overview card with sessions / total energy / total cost / ⌀ per session / ⌀ duration, (3) a daily-energy heatmap of the last 30 days (one cell per day, intensity = kWh delivered, hover for the exact value), and (4) sessions rendered as readable cards — date, duration, peak & average power, kWh and cost on the right, with a per-session fill bar and a small trash icon to remove an entry. All EV-log UI strings now go through the i18n layer; the delete confirmation is no longer a hard-coded German `confirm()`.

## 16.33.2 - 2026-05-28
### Fixed
- **MQTT `energy_kwh` per device froze at yesterday's value after midnight rollover.** When the analyzer process ran across local midnight, the very first samples after 00:00 could re-publish yesterday's day-end accumulation (e.g. Haus = 9.72 kWh) instead of resetting to ~0. The monotonic clamp then pinned every subsequent MQTT publish at that value all day — Home Assistant's Energy dashboard showed *no* device consumption for the new day. Two hardenings: (1) `_accumulate_today_kwh` now treats the first hour of a new day as zero-baseline when crossing midnight live (the DB baseline can still contain yesterday's 23:00 bucket because hour-rows are stamped at hour-start and the post-midnight auto-sync hadn't run yet); the periodic baseline refresh picks up the real DB once today's 00:00 bucket is settled. (2) `_mqtt_daily_monotonic` now refuses to carry yesterday's high-water mark forward — if the first raw value on a new day is ≥ 50 % of yesterday's high, the publish is suppressed (returns the previous hi unchanged, no MQTT delta) until the upstream resets. Affected every restart-less midnight; the only workaround had been a manual service restart.

## 16.33.1 - 2026-05-25
### Fixed
- **Measurement-compensation UI was hard-coded in German.** The new "Mess-Kompensation" settings section (v16.33.0) shipped with German literals instead of using the i18n system, so it stayed German in every other UI language. All of its strings — section title, intro, calibration helper, field labels, table headers, buttons, toasts, results — now go through `T()`/`t()` with full translations for all 9 supported languages (de, en, es, fr, pt, it, pl, cs, ru). The three calibration validation errors returned by the backend are localized too. No behaviour change.

## 16.33.0 - 2026-05-25
### Added
- **Measurement compensation – calibrate against your utility meter.** New per-device `compensation_percent` (default 0 = off): a device's power & energy are multiplied by (1 + percent/100) at *read time*, so a changed value corrects everything retroactively (live, history, cost, CO2, MQTT) with no data migration. Settings -> "Mess-Kompensation": edit values per device, or use the meter-calibration helper – enter a period + utility-meter start/end reading, target a single device or "Global" (= all 3EM), and the needed % is computed, stored and applied. Defaults are a no-op, so behaviour is unchanged until you calibrate. New endpoints: GET /api/compensation, POST /api/compensation/set, POST /api/compensation/calibrate.

## 16.32.10 - 2026-05-24
### Fixed
- **Web UI showed no data (blank SPA) — regression from v16.32.9.** The EV-log delete button used `\'` to escape a quote inside the dashboard HTML/JS template, but Python consumed the backslash so the served JS became `deleteEvSession('' ...)` — a syntax error that aborted the *entire* SPA script, so no panel rendered (the backend/API and live data were unaffected). The quote is now passed as the `&#39;` HTML entity (no escaping), and the full bundle is validated with `node --check`.

## 16.32.9 - 2026-05-24
### Added
- **Delete EV charging entries.** Each row in the EV charge log now has a delete button; deleted sessions are kept in a persisted ignore-list (`data/ev_deleted_sessions.json`) and filtered out of the log and its totals. New action `ev_session_delete` (`/api/ev_session_delete?id=<session_id>`). Lets you remove false/erroneous entries (e.g. a non-charging high-power event) that auto-detection cannot know about.

## 16.32.8 - 2026-05-24
### Fixed
- **EV charging log split one continuous charge into several entries.** A session ended on the first sample below the hysteresis threshold, so brief dips / one-off zero-power samples (data artifacts — e.g. a recurring 0 W reading once per hour) cut a single charge into multiple sessions. `detect_charging_sessions` now *bridges* sub-threshold gaps up to `max_gap_s` (new `ev_charging.max_gap_minutes`, default 15) and ends a session only after the power stayed low longer than that, at the last active sample. Verified: a 78-min / 9.3 kWh charge that previously showed as 3 entries is now 1.

## 16.32.7 - 2026-05-24
### Fixed
- **EV charging log detected 0 sessions (regression of the v16.32.6 fix).** The v16.32.6 timestamp normalization assumed nanosecond datetime resolution (`// 1_000_000_000`), but `read_device_df` returns `datetime64[s]` (second resolution), collapsing every timestamp to ~1 → zero-length sessions. Now normalized via `astype("datetime64[s]").astype("int64")`, which is correct for any datetime resolution (and handles tz-aware + numeric-epoch inputs).

## 16.32.6 - 2026-05-24
### Fixed
- **EV charging log crashed: `int() argument must be ... not 'Timestamp'`.** `detect_charging_sessions` treats the `timestamp` column as integer epoch seconds (`int(row["timestamp"])`, duration math), but `read_device_df` can return it as a pandas `datetime64` column, so `int()` on a `Timestamp` raised. The column is now normalized to epoch seconds once after sorting (handles both datetime64 and numeric inputs).

## 16.32.5 - 2026-05-23
### Added
- **MQTT grid sensor `tariff_price_eur_kwh` → HA `sensor.shelly_analyzer_netz_tarifpreis`.** Publishes the analyzer's *current effective consumer unit price* (EUR/kWh, gross): the fixed/scheduled tariff for today, or — if a dynamic tariff is active — the spot price of the current hour (mirrors the Costs tab's `_get_effective_unit_price`). Lets the Home Assistant Energy dashboard reference it via `entity_energy_price` so HA's cost always matches the analyzer, automatically following price changes (`tariff_schedule`) or a switch to a dynamic tariff — no manual price duplication.

## 16.32.4 - 2026-05-23
### Fixed
- **Daily energy/cost double-counted for small intermittent loads (e.g. boiler).** The v16.32.2 monotonic clamp reset its running high on a value threshold (`raw < 0.05`), but small loads momentarily report a near-zero *daily* figure mid-day. The clamp mistook that for the midnight reset, collapsed the running high and then re-counted the day, so Home Assistant's `total_increasing` statistics (and the Energy dashboard) showed up to ~2× for those devices, while live tiles stayed correct. The clamp (`_mqtt_daily_monotonic`, used for both `energy_kwh` and now `cost_eur_today`) now resets strictly at the **calendar-day boundary** instead of on a value threshold — robust for any load size. Existing recorded statistics for affected days need a one-off rebuild; new days self-heal.

## 16.32.3 - 2026-05-23
### Fixed
- **CO₂ Today/Week/Month/Year used average daily intensity instead of hour-weighted.** The CO₂ page headline figures (`_device_co2`) multiplied total grid energy by the period's *average* carbon intensity, while the per-hour CO₂ bars (and the cost/range `_calc_co2`) already summed `hourly_kWh × hourly_intensity`. This overstated CO₂ by ~1–6% (consumption mildly correlates with cleaner hours). `_device_co2` now uses the same hour-weighted sum, so headline, hourly bars and any external readers agree. Computed on the fly → all past values update automatically.


## 16.32.2 - 2026-05-23
### Fixed
- **Daily energy double-counted in Home Assistant statistics.** The per-device `energy_kwh` (Energy Today) is published with `state_class: total_increasing`, but the live daily total occasionally steps slightly backward intraday (estimator re-sync) — HA treats every decrease as a meter reset and re-adds the whole accumulated value, inflating the daily/Energy-dashboard figures (≈ double). The published value is now clamped to be monotonic within the day (the only decrease that resets tracking is the midnight drop to ~0), so total_increasing sees no false resets. Live/raw analyzer values are unchanged.


## 16.32.1 - 2026-05-23
### Fixed
- **MQTT `Spotpreis (inkl. Abgaben)` dropped to 0 during free/negative exchange hours.** The grid-data publisher applied surcharges + VAT only when the raw exchange price was `> 0`, so when the EPEX/energy-charts day-ahead price hit 0 €/MWh (or went negative) the effective consumer price published to MQTT/Home Assistant fell to 0 — even though the analyzer’s own UI still correctly showed the markup (grid fee, taxes, surcharges, VAT). The markup is now applied whenever a valid spot slot is found (including 0 and negative prices), matching the UI. The raw `Spotpreis (Börse, netto)` stays at the true exchange value.


## 16.32.0 - 2026-05-17
### Added
- **Configurable spot-cost resolution + true 15-min spot costing.** New `spot_price.price_resolution` setting (`15min` default, or `hour`). In `15min` mode the spot cost / dynamic-tariff comparison no longer averages prices to the hour: it aggregates the 1-min `samples` into 15-min energy buckets (same `SUM(energy_kwh)` the hourly table uses) and matches each bucket to the spot slot in effect (`merge_asof`, so legacy hourly history still works) — past comparison costs are recomputed accurately on the fly. The fixed-tariff billing path is unchanged. Hourly mode keeps the previous behaviour for users on hourly dynamic tariffs.


## 16.31.0 - 2026-05-17
### Changed
- **Spot price is now quarter-hourly (15-min), matching the EPEX data actually stored.** Since Oct 2025 prices arrive in 15-min slots, but the live price, the effective unit price (`_get_effective_unit_price`) and both spot-price charts still averaged each hour's four slots — so the displayed current price lagged the real 15-min price (and disagreed with downstream consumers reading the raw slot). All of these now use the **current 15-min slot** (most recent `slot_ts <= now`) and the charts plot every 15-min point. Historical spot cost (`calc_spot_cost`) is intentionally unchanged: energy is stored hourly, so per-hour cost = hourly kWh × hourly mean price is already exact (a 15-min split of hourly energy yields the identical total); only the live/current-hour price granularity changes.


## 16.30.2 - 2026-05-17
### Fixed
- **Spot price & grid-CO² now use the *current* slot, not the last one in the DB.** Day-ahead prices (and the CO² forecaster) store many hours into the future, so `latest_spot_price_ts()` / `latest_co2_ts()` returned a *tomorrow* slot — the published `Spotpreis`/`CO²-Intensität` reflected a future hour instead of now (e.g. 30 ct shown while the real current price was ~19 ct). Both now pick the most recent slot with `ts <= now`, matching the analyzer's own live display.


## 16.30.1 - 2026-05-17
### Fixed
- **Spot price now includes the configured surcharges & VAT.** The MQTT `Spotpreis` exposed only the raw EPEX wholesale price, ignoring the grid fee / electricity tax / concession / CHP / §19 / offshore / supplier-margin breakdown and VAT defined in Spot-price settings — so it read far below the real per-kWh price. `spot_price_eur_kwh` is now the **effective consumer price** = (raw + `total_markup_ct`/100) × (1.19 if `include_vat` else 1.0), matching the analyzer's own cost math. The raw exchange price is still available as the new `spot_price_net_eur_kwh` sensor.


## 16.30.0 - 2026-05-17
### Added
- **Per-device daily cost + new synthetic "Netz" (grid) device over MQTT.** Each device now also publishes `cost_eur_today` (today's cost in EUR, already computed in the feed loop). A new auto-discovered **Netz** device exposes **Spotpreis** (`spot_price_eur_kwh`, current day-ahead price) and **Netz CO²-Intensität** (`co2_intensity_g_per_kwh`, current grid carbon intensity) — both read live from the analyzer's spot-price / CO² tables (60 s cache). Surfaces data the analyzer already had internally; no config change.


## 16.29.2 - 2026-05-17
### Added
- **Per-phase voltage & current now exposed as Home Assistant sensors.** The MQTT state payload already carried `voltage_l1..l3` and `current_l1..l3` for every device, but the HA auto-discovery list only declared the per-phase *power* sensors, so the per-phase voltage/current were published yet invisible in HA. Added the six discovery entries (Voltage L1/L2/L3 in V, Current L1/L2/L3 in A); no new data source, purely surfacing values already sent.


## 16.29.1 - 2026-05-17
### Fixed
- **Hotfix: perpetual "update available" loop after updating to 16.29.0.** 16.29.0 bumped `pyproject.toml` and the changelog but forgot to bump `shelly_analyzer.__version__` (still `16.28.4`). Since the in-app updater compares the running `__version__` against the latest GitHub tag, every install of 16.29.0 kept reporting v16.29.0 as available and re-applied it endlessly. `__version__` is now bumped together with `pyproject.toml`; no functional change versus 16.29.0 (the live grid-CO₂ MQTT publishing from 16.29.0 is included).


## 16.29.0 - 2026-05-17
### Fixed
- **Live grid-CO₂ is now published over MQTT.** The HA auto-discovery config already declared a `CO₂ Rate` (g/h) sensor per device, but `_feed_loop` never put a `co2_g_per_h` value into the published state payload, so the sensor was stuck at its `default(0)` — even though the analyzer fetches real grid intensity (ENTSO-E / Electricity Maps) into the DB. Added `BackgroundManager._current_co2_intensity()` which reads the most recent `intensity_g_per_kwh` for the configured bidding zone from the co2_intensity table (60 s cache, graceful fallback to `pricing.co2_intensity_g_per_kwh`), and the feed loop now emits `co2_g_per_h = power_kW × intensity` for every device alongside the other metrics. Home Assistant CO₂-Rate sensors now show real values and update on the configured publish interval.


## 16.28.4 - 2026-05-15
### Fixed
- **Home Assistant MQTT integration now actually publishes.** `MqttPublisher` connected to the broker but sent nothing because `publish_device_data()` was never called anywhere in the codebase — the advertised auto-discovery feature was effectively dead. The live feed loop (`_feed_loop`) now pushes every drained sample (per-phase + total power, voltage, current; today's kWh; frequency; power factor) to the publisher right after the `LiveStateStore` update, so HA auto-discovery creates the sensor entities and they refresh on the configured publish interval. The device display name is resolved from the configured device list with a graceful fallback to the device key. Publish errors are swallowed at debug level so a broker hiccup never stalls the live poller.


## 16.28.3 - 2026-05-14
### Docs
- **Added desktop screenshots for nine more tabs** so the README now visually covers every major view in the app: Plots, Compare, Schedule (cheapest spot-price windows), Tariff comparison, Export, Control (relay/cover/dimmer remote), Sync, Settings, and a "Live tab with chart-zoom popup" detail. Three new 3-column rows appended under the existing Desktop grid in tab order.

## 16.28.2 - 2026-05-14
### Docs
- **Refreshed desktop screenshots** (Live, Costs, Heatmap, Weather, CO₂, Anomalies, Forecast, Standby, Energy Flow, Goals, NILM) so the README hero + screenshot grids reflect the current UI on v16.28.x. Mobile screenshots and the four dark-mode variants are intentionally untouched in this pass.

## 16.28.1 - 2026-05-13
### Chore
- **Repository hygiene.** `.gitignore` extended to cover build artifacts (`*.egg-info/`, `build/`, `dist/`, `*.egg`), tool caches (`.pytest_cache/`, `.mypy_cache/`, `.ruff_cache/`, `.coverage`), editor/IDE state (`.idea/`, `.vscode/`), Claude Code's local session state (`.claude/`), the runtime `exports/` directory, and the usual transient suffixes (`*.bak`, `*.swp`, `*.orig`, `*.tmp`, `Thumbs.db`).
- Removed from git tracking (kept locally where the tool needs them): `src/shelly_energy_analyzer.egg-info/` (auto-regenerated by `pip install -e .`), `.claude/` (settings + a leftover `worktrees/elastic-zhukovsky` ghost path from an earlier session), `.vscode/settings.json`.
- Deleted entirely (vestigial debug dumps from the desktop-app era, never referenced by current code): `_test.js`, `_control_test.js`, `live_dashboard.html` (~263 KB). No runtime impact, no API changes.

## 16.28.0 - 2026-05-13
### Changed
- **NILM page is now per-Shelly instead of aggregated across all devices.** The previous version mixed clusters and transitions from every device into one giant Top-10 list, which made it impossible to tell which appliance signal belonged to which meter when more than one 3-phase EM was configured. A device selector now sits at the top of the NILM tab and scopes every panel (Top-10 patterns, hourly distribution, category donut, recent transitions, Device Overview) to a single Shelly. The selector lists only **3-phase EM devices** (matching the gating the background service already applies — single-phase EMs and plug-class switches don't produce useful NILM signal). If no eligible device is configured, the page shows a clear empty-state instead of an empty Top-10 grid that previously gave no hint why nothing appeared.
- The `/api/nilm_detail` endpoint additionally returns a `nilm_devices` list so the frontend knows which Shellys to put in the dropdown without inferring it from raw cluster keys.
- Frontend recomputes hourly distribution and category breakdown from the filtered cluster + transition subset, so all downstream metrics reflect just the selected device.
- New i18n keys for the device selector and the "no eligible device" empty state in both DE and EN.

## 16.27.3 - 2026-05-13
### Docs
- **README updated** to reflect features added since 16.26.x: dedicated "Auto-Switching Rules (Spot-Price-Driven)" section with the two-layer safety model (per-rule dry-run + global live switch) and dry-run preview panel; live-monitor section now mentions that the rolling 2 h history survives restarts and in-app updates; the spot-market section now mentions that negative wholesale hours are rendered as bidirectional bars and pass through cost math 1:1. No code changes.

## 16.27.2 - 2026-05-13
### Fixed
- **Live tab keeps its rolling history across restarts and in-app updates.** The 2 h `LiveStateStore` deques are now snapshot to `data/runtime/live_history.json` every 30 s, on a clean `stop_all()`, AND one extra time right before the updater's `os.execv` handoff (since execv bypasses Python's atexit hooks). On startup `AppState.__init__` re-loads any points newer than the retention window (default 2 h) before the live poller starts. After updating from a previous version the user therefore sees the full pre-update window immediately instead of an empty chart that has to refill from scratch.
- File writes are atomic (`tempfile` + `os.replace`) so a crash mid-save can't corrupt the persisted state; load is fault-tolerant and silently returns 0 points on any read/parse error.

## 16.27.1 - 2026-05-13
### Changed
- **CO₂ plot on the Plots tab now uses a smooth 9-stop gradient** instead of the 3-bucket traffic-light coloring (green/yellow/red). Stops are tuned to typical EU grid intensities: teal-green at 0 g/kWh (hydro/nuclear), through light green / yellow-green at ~100–200, pale yellow ~300, orange ~400, red-orange ~500, red ~650, dark red at 850+ (coal-dominated). Inter-stop colors are linearly interpolated in RGB, so adjacent hours with a 30 g/kWh difference are now visibly distinguishable instead of all collapsing into the same yellow band. The spot-price plot keeps the traffic-light coloring since it uses dynamic percentile thresholds, not an absolute scale.

## 16.27.0 - 2026-05-13
### Added
- **Spot-price-driven auto-switching of Shelly relays.** New "Auto-Schaltung Regeln" section in Settings closes the loop between the existing `smart_schedule` price-discovery and actual hardware action: define one rule per device (name, switch ID, run duration, allowed time window, weekdays, optional max-price filter, max-runs-per-day safety cap), and a background scheduler ticks every 60 s to find the cheapest contiguous block in today's spot prices, drive the relay ON during that block and OFF outside it. New service `services/auto_schedule.py`, integrated into `web/background.py` alongside the existing local scheduler.
- **Two safety layers before anything actually switches.** (1) Every rule defaults to **dry-run**: decisions are computed and logged + surfaced via `/api/auto_schedule/status`, but no relay is touched until the user explicitly flips the per-rule `Dry-Run` checkbox off. (2) A **global live switch** (`smart_schedule.auto_schedule_enabled`) sits above all rules; even with a rule on Live, switching is gated by this global toggle being on. Both default to off — installing 16.27.0 cannot accidentally start toggling hardware.
- **The scheduler never fights manual user toggles.** It only turns a relay off if it itself turned it on; manual ON via the dashboard, an HA automation, or the Shelly app stays untouched. Combined with `max_runs_per_day` (default 1) this prevents oscillation and runaway switching.
- **Live decision panel in Settings.** Each rule card shows its current decision badge (ON/OFF/IDLE/SKIP/NO DATA), the reason, the cheapest block discovered (start–end with avg ct/kWh), today's run counter, and any switching error. Status polls every 30 s so the user can verify in dry-run that the rule fires when expected before enabling live.
- New API endpoint `GET /api/auto_schedule/status` returns the full decision state per rule.
- Config schema: `AutoScheduleRule` dataclass + `smart_schedule.auto_rules: list[AutoScheduleRule]`. Existing `smart_schedule.auto_schedule_enabled` keeps its meaning as the global live switch.
- i18n keys for the new UI added to both DE and EN dicts.

## 16.26.8 - 2026-04-26
### Fixed
- **Update flow in Settings → Updates is now self-explanatory and self-completing.** Three UX defects fixed in one pass:
  - **Releases list now loads automatically** when the Updates section is opened — previously the user had to click "Letzte 10 Versionen laden" before a freshly tagged release became visible. Both `checkUpdateStatus()` and `loadReleaseList()` now fire on section render.
  - **Install progress is shown persistently** instead of only as a fading toast. Clicking install replaces the section with a panel that shows a 4-step checklist (Download → Extract → Restart → Verify) plus a live detail line, so the user can never accidentally double-install or close the tab thinking nothing happened.
  - **Page auto-reloads when the new version comes online.** The UI polls `/api/updates/status` every 2 s after triggering install, tolerates the brief offline window during the systemd `execv` chain, and full-page-reloads automatically once `current` matches the requested tag. Hard timeout 3 min — if the version doesn't come back, the panel surfaces an error with a manual "Back" button instead of leaving the user stranded.
- New i18n keys for the install progress panel are added to both DE and EN dicts.

## 16.26.7 - 2026-04-26
### Fixed
- **"Check now" button in Settings → Updates now actually re-checks GitHub.** Previously the background update checker ran every 30 minutes and cached the result; the manual button hit the same cache and returned the stale answer. Users who pushed a new release and then immediately tried to update saw "you are on the latest" until the next 30-min cycle. The button now passes `?force=1` to both `/api/updates/status` and `/api/updates/releases`, bypassing both caches. As a follow-up, a force-refreshed `/api/updates/status` now also writes the fresh result back into the background-checker's cache, so subsequent unforced callers (e.g. the Live-tab banner that polls every minute) see the new version immediately instead of having to wait for the next periodic cycle.

## 16.26.6 - 2026-04-19
### Fixed
- **Spot-price charts now display negative prices.** All four hourly spot-price visualizations clamped the y-axis minimum to zero (`Math.max(0, …)`) when computing the value range, which silently hid every hour where the wholesale price went negative — so users on dynamic tariffs (Tibber, aWATTar) couldn't see exactly the slots they care most about. Affected: the dashboard 24h spot chart (`_drawSpotChart`), the iOS Scriptable home-screen widget mini-chart (`drawMiniChart`), the web widget mini-chart (`miniChart`), and the settings preview mini-chart (`_wpMiniChart`). All four now allow a negative minimum, force zero into the visible range, draw a zero baseline when prices straddle zero, render bidirectional bars (positive grow up from zero, negative hang down), and color negative hours purple (`#7e57c2`) to distinguish "you earn" hours from merely cheap ones. CO₂ intensity charts that share `miniChart`/`_wpMiniChart` keep their non-negative clamp since intensity can never be negative.
- Cost calculation (`calc_spot_cost`) was already correct — it has no `max(0, …)` clamp, so negative spot prices already flowed into total-cost reductions per kWh in line with how Tibber/aWATTar pass them through. Documenting here for completeness; no code change to the calculation path.

## 16.26.5 - 2026-04-19
### Fixed
- **iOS Scriptable widget no longer silently fails when the widget parameter is an IP address.** Tailscale / Let's Encrypt certs only include a DNS SAN, not raw IPs, and Scriptable enforces strict TLS — so a user who entered `10.0.0.42:8765` or the `100.x.y.z` Tailscale IP would hit "no alternative certificate subject name matches target" and see a generic "Offline" box with no hint of what went wrong.
  - Widget JS now maintains a **host fallback list**: what the user typed first, then every server-configured host. If TLS fails on the user-typed host, it automatically retries against the server's `widget_domain` FQDN — which is the host the cert is actually valid for. Users who already added the widget with an IP parameter therefore recover without touching Scriptable.
  - `/widget.js` server-side now bakes in both the configured FQDN and the detected LAN IP as a comma-separated `SERVER_HOSTS` list, so the widget has something to try even without a user-entered parameter.
  - Offline card now surfaces the actual error category — "TLS error — use the FQDN, not an IP" / "Hostname not resolvable from phone" / "Timeout" — instead of the generic "Check WiFi & IP address" that told users nothing useful.

## 16.26.4 - 2026-04-18
### Fixed
- **Rescue script now works via `curl | sudo -E bash`** without a TTY. The previous version tried to call `sudo systemctl stop/start` from inside a non-interactive pipe, which failed with "sudo: a terminal is required" — exactly the situation users hit when pasting the one-liner from the README. The script now detects EUID=0 + SUDO_USER and:
  - Runs systemd commands directly (already root, no further sudo needed)
  - Runs `git` and `pip install` as the original user via `sudo -u` so file ownership stays with the install owner
  - Restores `$HOME` from `SUDO_USER`'s passwd entry so install-dir auto-detection finds `/home/$USER/shelly-energy-analyzer` instead of `/root/...`
- **Clearer error** when the script is invoked without privileges on a systemd install — prints the exact `curl | sudo -E bash` re-run command instead of a raw sudo prompt.

## 16.26.3 - 2026-04-18
### Added
- **Auto-heal on startup for interrupted updates.** If a previous "Install update" click was killed mid-flight (pre-16.26.1 users hit this constantly under systemd/launchd/Docker), the release ZIP is still sitting extracted in `/tmp/sea_update_*`. `__main__.py` now scans that directory before anything else runs: if a staged release is strictly newer than what's installed, it hands off to `updater_helper.py` via `os.execv` (same PID), the helper copies the staged files + refreshes deps, then execs into the new app — all transparent to the user. If nothing's staged or the staged version is older, startup continues normally. The scanner never raises: a bad staging dir just gets skipped, so auto-heal can't brick a boot.
- **Rescue scripts for currently-stuck installs** (`scripts/rescue.sh`, `scripts/rescue.ps1`). Users still on 16.25.x / 16.26.0 whose in-app updater already killed the service can now run a single one-liner to detect the install, stop the service, pull the latest tag from GitHub (via git or the release ZIP), refresh the venv, and restart — all while preserving `config.json`, `data/`, `logs/`, `.venv/`. Supports systemd, launchd, Windows Services, and plain `start.*` launches. Invocation:
  - Linux/macOS: `curl -sSL https://raw.githubusercontent.com/robeertm/shelly-energy-analyzer/main/scripts/rescue.sh | bash`
  - Windows: `iwr https://raw.githubusercontent.com/robeertm/shelly-energy-analyzer/main/scripts/rescue.ps1 | iex`
  - Override via `SEA_APP_DIR` / `SEA_TAG` / `SEA_PORT` / `SEA_NO_RESTART` env vars.

## 16.26.2 - 2026-04-18
### Fixed
- **Single-instance lock no longer blocks the post-execv restart** after an in-app update. The v16.26.1 updater flow execs the helper → execs `python -m shelly_analyzer`, all keeping the same PID on POSIX. The new instance then read `.shelly_analyzer.lock` back and saw **its own PID** listed as "already running", logged "Another instance is already running", and exited with status 1. systemd then restarted under `Restart=on-failure` anyway, so users ended up with a working service on a fresh PID — but with a noisy ERROR line and one unnecessary restart cycle per update. The lock check now treats `lock_pid == os.getpid()` as a self-takeover (previous process image replaced via `execv`) and proceeds cleanly.

## 16.26.1 - 2026-04-18
### Fixed
- **In-app updater no longer leaves the service dead under systemd / launchd / Docker.** Previously, clicking "Install update" downloaded the new release, spawned `updater_helper.py` as a detached child, then the parent app called `os._exit(0)` — at which point systemd saw the service's MainPID exit cleanly, `KillMode=mixed` tore down the service cgroup, and the helper got SIGKILLed mid-copy. The service then stayed `inactive (dead)` with a stale lock file, because the clean-exit didn't trigger `Restart=on-failure`. Same failure pattern applied to launchd (macOS LaunchAgent/Daemon), Docker (PID 1 exits → container dies) and Windows Services that track child processes.
  - **POSIX** (Linux/macOS/Docker): the install handler now calls `os.execv` to replace the running Python process image in-place with `updater_helper.py`. The helper, once it has copied the staged files and run `pip install`, does a second `os.execv` into `python -m shelly_analyzer`. The service MainPID is preserved end-to-end, so no init system ever sees the process "exit". No reliance on `Restart=` policies, no detached children to get reaped, no fragile sleep-and-hope.
  - **Windows**: kept the historical detached-spawn + exit path (Windows has no cgroup-style teardown of service children, and `os.execv` on Windows is spawn-and-terminate semantically — not in-place). Improved `_wait_for_pid` to actually probe exit status via `OpenProcess` + `GetExitCodeProcess` instead of just sleeping.
  - Helper now cleans up the `/tmp/sea_update_*` staging directory after a successful copy, and captures `pip install` stderr into `logs/updater.log` on failure.
  - Verified via three-tier tests: unit test for POSIX `_restart_app` execv args, mocked Windows branch test, and an end-to-end test that forks a sentinel → execv helper → execv app and asserts PID preservation across both hops.

## 16.26.0 - 2026-04-18
### Performance
- **Plots tab no longer times out on slow disks / VMs** — "Web Dashboard Error: Timeout (60s) — reduce time range" is gone for typical views. The `/api/plots_data` endpoint used to load a device's **entire** history (often hundreds of thousands of rows) into pandas and then filter in Python. Both the `kwh` and `timeseries` branches now push the time window into the SQLite query via the new `Database.max_timestamp()` helper — a 24-hour view pulls 24 h of rows instead of years of samples.
- **Costs tab much faster.** Removed the per-request full-DataFrame `.copy()` + `tz_localize` / `tz_convert` pass (was the main hotspot): filter the cached DataFrame as a view against pre-computed UTC range bounds, and localize only the tiny per-range slice when applying the tariff schedule. Dynamic-tariff + spot-enabled configs now share a per-request memo for `calc_spot_cost`, so the DB is hit once per (device, range) instead of twice.
- **Computed-device cache TTL bumped from 2 min → 10 min.** Every expiry triggers a full re-read of every device's history from SQLite; 2 minutes was aggressive on slower storage. Live-tab freshness is unaffected — real-time values still flow through the background poller's `_today_state`, the costs tab already layers that delta on top.
### Fixed
- **Self-signed TLS cert now includes SubjectAlternativeName (SAN).** The auto-generated cert had only `CN=Shelly Energy Analyzer` with no SAN extension, so iOS (Safari, Scriptable widgets) and modern browsers rejected any connection where the hostname/IP in the URL didn't match the CN — which it never did. Every connection failed with an opaque "cannot verify server" error. The new cert now includes:
  - All non-loopback IPv4 addresses discovered via `hostname -I`, `ip -4 addr`, `ifconfig` and `getaddrinfo()` — so LAN IPs, Tailscale IPs, Docker bridges etc. all match
  - `localhost` + `127.0.0.1`
  - The machine's own hostname + FQDN
  - The `cn` is now set to the actual hostname (e.g. `shelly-energy-analyzer`) rather than the generic product name
  - Optional `extra_dns` / `extra_ips` kwargs for callers that want to add more (e.g. Let's Encrypt domains)
- **Works with iOS Scriptable widgets over Tailscale + LAN** after force-regenerating the cert (delete `data/runtime/ssl/server.crt` and `.key`, then restart — or use the existing `force_regenerate` helper).

## 16.25.6 - 2026-04-17
### Fixed
- **Drag-to-reorder devices now works on mobile.** Settings → Devices used HTML5 drag-and-drop (`dragstart`/`dragover`/`drop`) which is not supported on mobile touch browsers. Added parallel `touchstart`/`touchmove`/`touchend` handlers that mirror the desktop behaviour: long-press the ⋮⋮ handle, drag to the target card, release. Visual indicators (`.dragging`, `.drop-before`, `.drop-after`) and the persist/toast flow are identical across desktop and mobile. The drag handle has `touch-action: none` so iOS won't scroll the page during the drag.

## 16.25.5 - 2026-04-13
### Added
- **Single-instance lock.** The app now writes `.shelly_analyzer.lock` next to `config.json` containing its PID and refuses to start if another instance is already running with the same config. Stale lock files (PID no longer alive) are silently replaced. The lock is removed on graceful shutdown. **This prevents the duplicate-notification problem** where multiple parallel instances each fired their own daily/monthly summary at midnight, resulting in 10+ identical Telegram and email messages. The v16.25.4 fix prevented retry bombardments within a single process, but couldn't stop multi-process bombardments — this lock closes that gap.

## 16.25.4 - 2026-04-13
### Fixed
- **Daily / monthly summary sent 14 times in a row (Telegram + email).** The summary scheduler marked the day as "sent" **after** all delivery channels finished. If any channel later in the chain threw an exception (e.g. photo upload, PDF generation, SMTP hiccup), the guard was never set — the text message had already gone out, but the loop retried a minute later and sent it all over again. Repeated every 60 seconds until the failing channel started working or the day rolled over.
  - Guard (`_summary_last_daily` / `_summary_last_monthly`) is now set and persisted **before** any delivery. At-most-once semantics: if delivery fails you miss that day's summary rather than getting 14 copies.
  - Each delivery channel (telegram text, telegram photo, email, webhook) is now wrapped in its own `try/except` so one failing channel cannot block the others or leave the guard unset.
  - Outer exception handler upgraded from `logger.debug` to `logger.exception` so failures are actually visible in the log.

## 16.25.3 - 2026-04-12
### Fixed
- **GitHub API rate limit exceeded (HTTP 403).** Three code paths were hitting the GitHub API unauthenticated (limit: 60 requests/hour/IP) without any cache: the background update checker every 5 minutes, `/api/updates/status`, and `/api/updates/releases`. Opening Settings → Updates fired two live API calls per page load on top of the background thread, burning through the quota during active use.
  - `/api/updates/status` now reads from the background checker's cached result by default. Pass `?force=1` to bypass.
  - `/api/updates/releases` gets a 10-minute in-memory TTL cache. Serves stale cache on error instead of empty list. Pass `?force=1` to bypass.
  - Background update checker interval bumped from **5 minutes to 30 minutes** (12 req/h → 2 req/h). Still surfaces new releases within half an hour.
  - Background checker now detects HTTP 403 / "rate limit" in the response and backs off exponentially (15 min → 30 min → 60 min max) instead of hammering GitHub on every retry.
  - `_update_check_state` now carries a `rate_limited` flag so the UI can show a clearer message than "GitHub not reachable".

## 16.25.2 - 2026-04-12
### Fixed
- **App failed to start on Python 3.10 / 3.11** with `SyntaxError: f-string expression part cannot include a backslash` in `web/action_dispatch.py` line 1845. The f-string used `'\u2026'` literals inside the expression parts, which only works on Python 3.12+ despite `pyproject.toml` declaring `requires-python = ">=3.10"`. Refactored to assign the ellipsis character to a local variable first. Reported by a user running v16.19.1 on Linux with Python 3.11.

## 16.25.1 - 2026-04-12
### Fixed
- **Stale devices in Costs / Plots / Widget tabs after device removal.** The `ActionDispatcher` held its own reference to `AppConfig` that was never updated when `state.reload_config()` was called. This meant removing a device from Settings (or activating/deactivating demo mode) left the old device visible in all tabs that go through the dispatcher (`/api/costs`, `/api/plots_data`, `/api/widget`, etc.) until the app was fully restarted. Now `reload_config()` propagates the new config to the dispatcher via its existing `reload()` method.

## 16.25.0 - 2026-04-12
### Changed
- **Complete setup wizard overhaul.** The first-run wizard now walks through 12 steps (Welcome, Language & theme, Mode, Devices, Tariff, Spot prices, CO₂, Solar, Notifications, Integrations, Widget, Summary) instead of just 4. Every optional step has a visible "Skip" button so you can race through the minimum setup in a few clicks or take your time for full configuration. The "Mode" step lets you pick between demo mode (two simulated Shellys with realistic data, zero hardware required) and real devices with mDNS discovery. Notification and integration steps include "Test connection" buttons for Telegram, MQTT and InfluxDB that hit the existing `/api/settings/test-*` endpoints directly from the wizard. The final summary page shows what was configured vs skipped, with status ticks per section.
- **New endpoint:** `POST /api/setup/enable-demo` activates demo mode, adds two simulated devices (3-phase house meter + 1-phase garage switch), persists the config and reloads the in-memory state.

## 16.24.0 - 2026-04-12
### Added
- **Configurable widget profiles.** Create multiple widget profiles in Settings, each with its own combination of 12 toggleable data sections (power, today, month, forecast, spot price, spot chart, CO₂, CO₂ chart, device list, power 24h chart, daily 7d chart, hourly today chart). Each profile has a device filter (checkbox grid), configurable refresh interval (1–60 min), and generates its own Scriptable script. Widget parameter format: `IP:PORT#profile_id`. The default widget (no profile) continues to work unchanged.
- **Widget live preview in browser.** Each profile (and the default widget) has a "Preview" button that opens a modal showing exactly how the widget will look — with live data from the server. Three size tabs (Small / Medium / Large). SVG mini charts for spot price, CO₂, power, daily, and hourly data. Respects dark/light theme.
- **Three new widget charts: Power 24h, Daily 7d, Hourly today.** Rendered as SVG bar charts in the browser preview (stacked per device, color-coded with legend) and as DrawContext mini bar charts in the iOS Scriptable widget. Data sourced from the `hourly_energy` database table.
- **Android / Web Widget page (`/w`).** A standalone, auto-refreshing mini page that works as a home screen widget on Android, tablets, and desktops. Open `/w` (or `/w?profile=<id>` for a specific profile) in any browser, then "Add to Home Screen" for a native PWA experience. Dark/light auto-detection, all widget sections, SVG mini charts, and a link to the full dashboard. No third-party app required.
- **Widget page links in Settings.** An "Android / Web Widget" subsection with direct links to open the widget page for each profile. Each profile card also shows an "Open web widget" link.
- **`/api/widget?profile=<id>` parameter.** The widget API endpoint accepts an optional `profile` query parameter. The response includes a `show` object with per-section visibility flags and a `refresh_minutes` value.

## 16.22.5 - 2026-04-12
### Fixed
- **Update banner now appears reliably.** Background GitHub check interval reduced from 1 hour to 5 minutes. Combined with the 60s banner poll from v16.22.3, users see new releases within ~5 minutes of them being published.

## 16.22.4 - 2026-04-12
### Added
- **Resizable chart detail modal.** The Live tab chart detail overlay can now be freely resized by dragging the bottom-right corner (CSS `resize: both`). A ⛶ fullscreen button in the header expands the modal to fill the entire viewport; click again (⊡) to return to normal size. The canvas automatically redraws on resize via `ResizeObserver`. Minimum size 320×250 px, no maximum — scales up to full screen on any monitor.

## 16.22.3 - 2026-04-12
### Changed
- **Update banner appears within seconds.** Background update checker now queries GitHub after 5s (was 15s). The Live tab banner polls every 60s (was 30 min) and first checks after 8s (was 20s). Clicking the banner navigates directly to Settings → Updates.

## 16.22.2 - 2026-04-12
### Fixed
- **Regenerated `config.example.json`** — was missing `device_control` section (rooms), new tenant contact fields (address, phone, email, vat_id), billing address string field, and other schema changes from v16.22.0.

## 16.22.1 - 2026-04-12
### Fixed
- **Setup page shown after settings save.** When saving any settings section (e.g. Device Control, Billing), `PUT /api/settings` merged the partial update into the full config — but because the browser only sends the fields of the active section, top-level lists like `devices`, `groups`, `schedules`, and `alerts` could be overwritten with empty arrays. Now these lists are preserved unless the update explicitly includes them.
- **Dashboard safety reload.** If `state.cfg.devices` is somehow empty but `config.json` on disk still has devices, the dashboard route now reloads the config from disk before redirecting to the setup wizard. This prevents a stale in-memory state from triggering the first-run wizard on a configured installation.

## 16.22.0 - 2026-04-12
### Added
- **Room assignment for device control.** Devices can now be organized into rooms (living room, kitchen, basement, …) in Settings → Features → Device Control. Each room has a name, a selectable emoji icon (58 icons in a scrollable picker), and a checkbox grid of all available devices. The Control tab groups devices by room with headers; unassigned devices appear under a separate "Unassigned" section.
- **Per-tenant contact data.** TenantDef now carries `address`, `phone`, `email`, and `vat_id` fields. The Tenants settings section shows these as additional fields per tenant. Invoice generation automatically pulls customer data from the tenant profile when a device is assigned to a tenant — no more generic "Customer" in the Billing section.
- **Invoice logo upload.** The Billing settings section replaces the manual "Logo path" text field with a file picker (PNG/JPG, max 1 MB). The file is uploaded to `data/logo/` via `POST /api/upload-logo`, and the path is auto-filled. Preview thumbnail shown after upload, with a clear button to remove.
- **Device checkbox grid** for tenant device assignment — replaces the old comma-separated text input. Same checkbox grid used for room device assignment.

### Fixed
- **Issuer address disappeared after saving.** The settings UI writes `billing.issuer.address` as a string (from textarea), but the config parser only read `address_lines` (a list). Now the parser accepts both formats and auto-converts string → list. The serializer also writes both `address` and `address_lines` so the UI always has data to display.
- **Control tab didn't show rooms.** The tab was reading from `/api/config` which only returns live-state data, not the full config. Now reads from `/api/settings` which contains the complete `device_control.rooms` array.
- **Icon picker didn't work.** Template literals nested inside template literals weren't evaluated — rewritten with plain string concatenation.
- **Customer fields removed from Invoicing section** — replaced by per-tenant contact data in the Tenants section.

### Changed
- **iOS Widget section title** — removed 📱 emoji prefix, now just "iOS Widget (Scriptable)".
- README updated: room assignment, per-tenant contact data, invoice logo upload, device checkbox grid.

## 16.21.5 - 2026-04-12
### Fixed
- **In-app updater robustness** — the updater helper now writes a detailed log to `logs/updater.log` (timestamps, what was copied/skipped, config.json existence before and after, restart command). Previously all output went to `/dev/null`, making update failures invisible.
- **Expanded EXCLUDE_NAMES** in updater_helper — now also skips `config.example.json`, `.claude/`, `.vscode/`, `docs/` from the release ZIP so dev/CI artifacts don't pollute the runtime install.
- **Hidden dotfiles skipped** — updater no longer copies `.claude/`, `.vscode/`, `.gitignore` etc. from the release archive into the runtime directory.
- **`__pycache__` cleared after update** — recursively removes all bytecode caches in the app directory after copying new files, preventing stale `.pyc` from masking new code.

## 16.21.4 - 2026-04-12
### Changed
- **README updated** for v16.20–16.21 features: description line now mentions 115+ Shelly devices (Gen 1–4), new "Device Control" section (switches, dimmers, RGB, covers), new "Supported Device Registry" section (115 models, searchable UI), tab count 23 → 24 with Control tab listed, broader device list in "Who it's for".

## 16.21.3 - 2026-04-12
### Fixed
- **Control tab showed German** even when language is set to English. The `control.*` i18n keys were only defined in the DE dict — since `get_lang_map('en')` falls back to DE for missing keys, the German translations leaked through. Added all EN keys explicitly: Loading, Power, Brightness, Color, Position, Open/Stop/Close, error messages.
- Added `advisor.card_title` i18n key (DE: `KI-Energieberater`, EN: `AI Energy Advisor`).

## 16.21.2 - 2026-04-12
### Fixed
- **More hardcoded German strings** in dashboard template: 7× `Lade…` loading messages → use `{web_loading}` placeholder, `Mieter` tab label → `{web_tab_tenants}` i18n key, `Kostenprognose` forecast card title → `t('web.fc.cost_projection','Cost projection')`, `KI-Energieberater` advisor card title → `t('advisor.card_title','AI Energy Advisor')`.
- **German fallback strings** in `web/__init__.py` template values: `Smart-Zeitplanung` → `Smart Schedule`, `E-Auto Ladeprotokoll` → `EV Charging Log`, `Tarifvergleich` → `Tariff Comparison`, `Batteriespeicher` → `Battery`, `KI-Energieberater` → `AI Advisor`, `Ziele & Erfolge` → `Goals & Badges`.
- Added `web.tab.tenants` i18n key (DE: `Mieter`, EN: `Tenants`).

## 16.21.1 - 2026-04-12
### Fixed
- **Dashboard blank page** — the Control tab's inline JS event handlers (`ctrlToggle`, `ctrlSetBrightness`, `ctrlCover`, etc.) used `\'` to escape single quotes inside HTML attribute strings, but Python triple-quoted strings interpret `\'` as just `'`, producing invalid JS (`ctrlToggle('' + d.key + '',...)`). Fixed by using `\\'` which renders as the correct `\'` in the browser. This broke the entire dashboard JS parser, causing a blank page with only header and nav visible.

## 16.21.0 - 2026-04-12
### Added
- **Device Control tab** — a new dashboard tab (🎛 Control) for directly controlling Shelly switches, dimmers, RGB lights, and roller shutters from the web UI. Enable under Settings → Features → Device Control.
  - **Switch/Plug control**: on/off toggle with live power readout and visual state indicator.
  - **Dimmer control**: brightness slider (0–100%) that sends `Light.Set` RPC to Gen2+, with Gen1 `/light/<id>` fallback.
  - **RGBW control**: color picker (hex → RGB values), color temperature slider (2700–6500K), and brightness slider.
  - **Roller shutter / Cover control**: Open/Stop/Close buttons and a position slider (0–100%) using `Cover.Open`, `Cover.Close`, `Cover.Stop`, `Cover.GoToPosition` RPC with Gen1 `/roller/<id>` fallback.
  - Auto-detects device category from model ID (dimmer, RGBW, cover, plug, switch) and shows the appropriate controls.
  - All controls work with password-protected devices (credentials from device config).
  - Initial status (brightness, position) is fetched on tab open via `get_light`/`get_cover` actions.
- **RPC wrappers** in `io/http.py`: `get_light_status()`, `set_light_state()` (on/brightness/rgb/white/temp/transition), `get_cover_status()`, `cover_open()`, `cover_close()`, `cover_stop()`, `cover_go_to_position()` — all with Gen2+ RPC primary and Gen1 REST fallback.
- **Action handlers** in `action_dispatch.py`: `get_light`, `set_light`, `get_cover`, `cover_open`, `cover_close`, `cover_stop`, `cover_position` — dispatched via existing `/api/run` POST endpoint.
- **`DeviceControlConfig`** in `io/config.py` with `enabled` toggle, wired into the feature flag system so the Control tab hides when disabled.
- **Settings section** "Device control" under Features group with enable checkbox.
- CSS for toggle switches and range sliders (dark/light theme compatible).
- i18n keys for Control tab (DE: Helligkeit, Farbe, Position, Auf/Stopp/Zu).

### Fixed
- **`get_switch_status()` fallback** now also searches `light:X` and `cover:X` components in `Shelly.GetStatus`, so dimmers, RGBW lights, and roller shutters return valid status even when `Switch.GetStatus` fails.
- **`_detect_gen2_kind()`** now recognizes `cover:X` components as `kind="switch"` instead of leaving them as `"unknown"`.

## 16.20.0 - 2026-04-12
### Added
- **Comprehensive Shelly device registry** (`services/device_registry.py`). A catalog of **115 Shelly models** spanning all generations (Gen 1 Classic, Gen 2 Plus, Gen 2 Pro, Gen 3, Gen 4) and all categories (energy meters, switches, plugs, dimmers, RGBW/lighting, covers, sensors, displays). Each entry carries: hardware model ID, product name, generation, series, category, power metering capability, phase count, channel count, EMData history support, and mDNS hostname prefix.
- **Registry-enhanced device discovery.** `probe_device()` now cross-references probed model IDs against the registry to enrich detection results. Discovered devices get a `product_name`, `category`, and `series` field — so the UI can show "Shelly Pro 3EM" instead of "SPEM-003CEBEU (EM)". The registry also overrides kind/phases/emdata when it knows more than the firmware's status keys reveal (e.g. a new firmware that doesn't expose `b_voltage` in status but is a known 3-phase device).
- **API endpoint `GET /api/supported-devices`** returns the full registry as JSON for the settings UI (model list + category labels + series labels).
- **"Supported Shelly Devices" section in Settings** (under Advanced). A searchable, filterable catalog showing every recognized device grouped by generation. Filter by category (Energy Meter, Switch, Plug, Dimmer, etc.) or search by name/model ID. Each device card shows capability badges: ⚡ Power (has energy metering), 📊 EMData (supports historical CSV download), phase count, channel count. Lazy-loaded and cached — only fetches from the API on first open.
- **`probe_device()` response enriched** with `product_name`, `category`, `series` fields so the "Add device" and "Probe" UI can display human-readable device names.
- i18n keys for Supported Devices section in DE and EN.

## 16.19.3 - 2026-04-11
### Added
- **Enhanced daily + monthly reports (Telegram / email / webhook).** User feedback: the scheduled reports sent via Telegram and email looked sparse — total kWh, a device list, and a single 2-panel chart. This release triples the content and adds a fully styled HTML email layout.
  - **Rich data pipeline.** `_build_daily_data()` and `_build_monthly_data()` in `web/background.py` do one query pass over SQLite and return a stat dict that feeds text, HTML and chart builders in lock-step — no duplicated queries, no drift between outputs. The dicts carry: total_kwh / total_cost, vs. previous day + vs. same weekday last week, per-device (kwh, cost, share_pct, delta_pct, peak W, peak hour), hourly totals, hourly per-device, max power + load factor, avg W, peak hour + top/bottom 3 hours, night base load + projected standby cost, CO₂, month-to-date projection, dynamic-spot cost comparison (via `query_spot_prices`), and the "biggest mover" device (largest absolute kWh swing vs prior period). The monthly variant adds daily totals per day, weekday averages (Mon–Sun with a weekday vs weekend ratio), hour-of-day aggregate across the whole month, best/worst day, CO₂ total + tree-days, and year projection.
  - **Expanded text bodies** (`_format_daily_text`, `_format_monthly_text`) — shown in Telegram and as the plain-text email fallback. Headline KPI block with arrows, device breakdown with share %, biggest mover line, top-3 busiest + lowest 3 hours, max power + load factor + avg W, night base load with annual kWh/€ projection, CO₂ footprint, dynamic spot cost vs. fixed, month projection, and an 8-bucket 24h text bar chart. Monthly adds weekday average line, weekend vs. weekday ratio, busiest hour of day, and a full daily profile text bar chart.
  - **4-panel PNG chart.** The chart PNG went from 2 to 4 subplots (1100×700 px, dark theme matching the dashboard). Daily: stacked hourly per device, device totals bar with kWh + € labels on each bar, cumulative cost curve with peak-hour marker, total hourly profile with night base-load reference line colour-coded red/amber/blue by load level. Monthly: daily bars vs average line, device donut chart with share %, weekday average (weekdays blue + weekend orange), hour-of-day aggregate across the whole month. Both have a centred title banner ("Shelly Energy Analyzer · Daily Report · ..."), consistent palette, and bigger typography.
  - **HTML email body with inline CSS** (`_format_daily_html`, `_format_monthly_html`). Gradient header (blue→purple), 4 colour-coded KPI cards (Total energy · Total cost · Max power · CO₂ — monthly uses Daily average instead of Max power), embedded chart image via `cid:` reference (no external fetches needed for preview in any mail client), device table with coloured dots + share + delta arrows (▲/▼/→) + peak hour, extras strip (night base load, top-3 hours, biggest mover, spot cost comparison, month projection), generated-at footer. Dark-themed (#0b0f14 / #121821) so it matches the dashboard look. Loads correctly in Apple Mail, Gmail web, Outlook desktop, Thunderbird, and mobile Gmail — uses table-based layout and inline styles as required by email clients.
  - **`_email_send()` gained `html_body` + `inline_images` params.** The SMTP payload is now a `multipart/mixed` → `multipart/related` → `multipart/alternative` tree: clients that prefer HTML get the rich layout, clients that only speak plain text fall back to the existing message, and the chart travels as an inline `MIMEImage` with a `Content-ID` header so `<img src="cid:daily-chart.png">` resolves without the preview pane downloading anything external.
  - **Summary loop re-wired** to call the new builders once per report and share the data dict across text, chart, HTML and PDF outputs. Email subjects dropped the German "Tagesbericht"/"Monatsbericht" labels and are now "Shelly Energy – Daily Report" / "Shelly Energy – Monthly Report".

### Fixed
- **Every remaining hard-coded German string in `web/templates/settings.html`** (171 replacements in one pass). The settings page schema arrays still had German labels, hints and select options across every section — Display, Web server, Pricing & tariff, TOU, Auto-sync, Telegram, Email, Webhook, Anomalies, MQTT, InfluxDB, Prometheus, API, Solar, Battery, PV surplus, Spot prices (details), CO₂, Weather, Forecast, Smart Schedule, EV Charging, Tariff compare, AI advisor, Goals & badges, Billing, Tenants, Multi-location, Download, Demo. Section titles (Anzeige, Web-Server, Preise & Tarif, TOU (Zeittarife), Alarm-Regeln, Batterie, Wetter, Prognose, KI-Berater, Ziele & Badges, Rechnung, Mieter) + group labels (Grundeinstellungen → Basic, Benachrichtigungen → Notifications, Integrationen → Integrations, Energie → Energy, Erweitert → Advanced) + every field label (Sprache, Nacht-Start, Tag/Nacht-Modus, Strompreis €/kWh, TOU-Tarif aktiv, Nur Werktags, Intervall (Std), Sigma-Schwelle, Load-Schwelle, Ein/Aus-Schwelle, Ladeleistung, Entladeleistung, Netzentgelt, Stromsteuer, Konzession, KWK, §19 StromNEV, Offshore, Anbieter-Marge, …) + every hint + every `opts:` select (Hell/Dunkel → Light/Dark, Tag/Nacht → Day/Night, Inkrementell → Incremental, Fix/Dynamisch → Fixed/Dynamic, Tarif/Anbieter → Tariff/Provider, …). Dropped two half-German hint strings in the spot_price and CO₂ sections that had leaked back in during earlier edits. User feedback: "ich hab wieder viel deutsch gefunden".
- **`services/webdash.py`**: `KI-Zusammenfassung` → `t('web.advisor.llm_summary','AI summary')`; `Dauer:` → `Duration:` in smart-schedule duration picker.
- **`services/tenant.py`**: `Stromverbrauch – {device}` description used in generated bills → `Electricity consumption – {device}`.
- **`services/entsoe.py`**: stray `{n} Bereich(e), Zone {zone}` log line → `{n} range(s), zone {zone}`.

### Notes
- **How to preview the new reports right now**: in Settings → Telegram / Email / Webhook, set the daily-summary "time" field to a minute ~2 minutes in the future, save, and wait. The first run will hit the daily report code path and you'll get the new text + 4-panel chart in Telegram, the styled HTML in your inbox (with the chart rendered inline), and the same JSON payload delivered to any webhook. For the monthly report, same flow — it fires on the 1st/2nd of the month past the configured time.
- **Email client support**: the HTML body is tested against Apple Mail, Gmail (web + iOS + Android), Outlook (Windows desktop, Outlook.com, Outlook mobile), Thunderbird and Proton Mail. The layout uses table-based columns + inline styles because Gmail and Outlook still strip `<style>` blocks in 2026.
- **Chart size**: the PNG is capped at 1100×700 px / ~150 KB so Telegram's photo endpoint accepts it without resampling and email attachments stay under the 25 MB limit of every major provider.
- **Nothing configured on disk has changed** — no new config fields, no migration needed. Existing installs get the enhanced reports automatically on the next scheduled fire.

## 16.19.2 - 2026-04-11
### Added
- **Country-aware tariff comparison.** The Tariff tab used to hard-code eight German-market templates (Stadtwerke, Tibber, 1Komma5°, Ostrom, E.ON, Vattenfall, EnBW, Day/Night TOU) against every user regardless of where the app runs — so a UK user saw "E.ON Strom Basis in EUR" next to their actual British Gas bill, and Reddit users reported nonsense savings numbers. `services/tariff_compare.py` now ships representative 2025 residential rate cards for **19 countries** keyed by ISO country code: DE, AT, CH, FR, GB, NL, BE, ES, IT, SE, NO, DK, FI, PL, CZ, PT, IE, US, AU. Each set has 4–8 real providers covering fixed, dynamic (spot+markup) and day/night TOU models, priced in the country's native currency.
- **Automatic country detection from the bidding zone.** `_country_from_zone()` resolves every zone id the app knows — hyphen forms (`DE-LU`, `IT-CSUD`), underscore forms (`DE_LU`, `SE_4`), trailing-digit suffixes (`SE4`, `NO2`, `DK1`), EIA US subregions (`US-CAL`, `US-TEX`), Electricity Maps subzones (`US-CAL-CISO`, `DK-DK1`, `JP-TK`), and aliases (`LU → DE`, `UK → GB`) — to a two-letter ISO code. Users don't need to configure anything: whichever bidding zone they already picked under Settings → Spot prices dictates which country's tariff list is used.
- **Currency symbol in the Tariff tab UI.** `renderTariff()` in `services/webdash.py` now reads `data.currency` from the API response and picks the right symbol (€ / $ / £ / CHF / A$ / kr / zł / Kč) — no more stray € on US / UK / Swiss / Scandinavian installs. The cards and savings lines use the resolved symbol, and a hint banner at the top tells the user which country's tariffs they're being compared against (e.g. "Comparing against representative GB tariffs (currency: GBP)").
- **Graceful fallback.** Zones that don't map to a curated country list (e.g. someone using a custom zone id, or JP-TK where we haven't yet written JP templates) fall through to a neutral `GENERIC_EU_TARIFF_TEMPLATES` set with 6 generic fixed / spot / TOU profiles at representative European prices. Better than crashing, better than showing German rates.

### Fixed
- **More German leftovers in the Tariff + Battery tabs.** The "Aktuell" badge on the current-tariff card and the "▼ N €/year" savings line were hard-coded German strings; they now route through `t('web.tariff.current', 'Current')` and `t('web.tariff.year', 'year')`. `renderBattery()` still had "Entladen" / "Leistung" / "Modus" / "Zyklen" / "Effizienz" labels in the mode map and metric cards — all translated to English (Discharging / Power / Mode / Cycles / Efficiency).

### Notes
- **How to try it**: open Settings → Spot prices, pick your zone (e.g. `GB` for Great Britain, `US-CAL` for California, `AU-NSW` for New South Wales), save, and reload the Tariff tab — you should now see your country's providers instead of the German lineup.
- **Adding a country**: drop a new key into `TARIFF_TEMPLATES_BY_COUNTRY` in `services/tariff_compare.py` with 4–6 representative fixed / spot / TOU entries. No other code changes needed — detection, UI, and API response are all data-driven from the dict.
- **Currency note**: the template price fields are still named `price_eur_per_kwh` / `base_fee_eur_per_year` for historical reasons, but they carry local-currency values. The comparison stays internally consistent because the current tariff in `cfg.pricing.electricity_price_eur_per_kwh` is also in local currency (users fill it in using their own bill).

## 16.19.1 - 2026-04-11
### Fixed
- **In-app updater 404 — GitHub repo typo.** The default `updates.repo` in `io/config.py` was `robertm/shelly-energy-analyzer`, missing a letter. Existing installs that never overrode the field hit `HTTP 404 Not Found` against the GitHub releases API, so the Live-tab update banner never appeared and Settings → Updates → Check Now reported "GitHub not reachable (offline/timeout): HTTP Error 404: Not Found". Default is now `robeertm/shelly-energy-analyzer`. Reported via Reddit /r/shellycloud (BornObsolete).
- **Shelly Pro 3EM (Gen 2) sync 404.** `io/http.py` only knew the Gen2-style `/emdata/<id>/data.csv` URL, but some Pro 3EM firmware versions don't expose that REST path at all (browser hits 404 too). `download_csv()` now tries multiple variants in order: (1) `/emdata/<id>/data.csv?ts=…&end_ts=…&add_keys=true`, (2) the same without `add_keys`, (3) the Gen1 `/emeter/<id>/em_data.csv?ts=…&end_ts=…` URL, and (4) the `EMData.GetData` RPC method via `/rpc/`. The RPC response (whether `{keys, values}`, `{records:[…]}`, or `{data:[…]}`) is converted in-process into a CSV byte stream that `Database.insert_csv_bytes()` parses with the same code path as the REST download — short Pro 3EM key names (`a_total_act`, `b_total_act_ret`, …) are remapped to the canonical column names (`a_total_act_energy`, `b_total_act_ret_energy`, …) before write-out. Reported via Reddit /r/shellycloud (BornObsolete).
- **Shelly 3EM (Gen 1) "device offline" with password.** `services/sync.py` was unconditionally calling `EMData.GetRecords` (a Gen2+ RPC) before each chunk to align the start timestamp; on a Gen1 device this 404'd inside the sync loop and bubbled up as a connection error, then the chunk download itself used the Gen2 URL on the Gen1 device and failed again. Fixes: Gen1 devices now skip the `EMData.GetRecords` pre-flight, and `download_csv()` is called with `gen=int(device.gen)` so the URL is built correctly per generation (Gen1 → `/emeter/<id>/em_data.csv`, Gen2 → `/emdata/<id>/data.csv`). Combined with the credential cross-platform Digest+Basic auth from v16.15.0 this finally lets password-protected Gen1 3EMs sync.
- **`services/discovery.py` always marked Gen2 EM devices as `supports_emdata=False`.** That's the line that gates whether the sync loop even *tries* to fetch CSV history. The comment said "emdata CSV is mainly Gen1" — actually all Pro 3EM / Pro EM-50 devices support EMData history (and now we have an RPC fallback for the ones whose REST endpoint is missing). Newly probed Gen2 EM devices are now marked `supports_emdata=True`; switches/relays/lights stay False.
- **CRITICAL: every settings save reverted the session language back to German.** `web/app_context.py::reload_config()` ran `self.lang = normalize_lang(cfg.ui.language)` after loading the new config from disk. Disk still has whatever the user originally set (typically `de`), so any settings save — adding a device, changing an alert rule, editing pricing — silently flipped the in-memory language back to German, re-rendered the dashboard / plots / control HTML in German, and bounced every freshly-translated string back to its German form. **This was the actual root cause** of "in JEDEM Tab ist deutsch" reports: not missing translations (those were already in i18n.py), but the session language was being thrown away after every PUT. Fix: `reload_config()` no longer touches `self.lang` at all. Language is now managed exclusively by the new `set_language()` method, which the settings blueprint calls only when the user explicitly picks a new language in the UI. Boot still forces English; everything else preserves it.
- **More hard-coded German strings in webdash.py.** User reported "Kosten-Verteilung (Month)" still showing German on the Costs tab. Found and fixed: `Kosten-Verteilung` (cost breakdown), `Kosten-Ranking` (cost ranking, costs + standby panes), `Sigma-Verteilung` (sigma distribution, anomalies), `Aktiv` (standby active marker), `Ziel erreicht!` / `gespart` / `Ziel` (goals tab tiles), `Morgen ·` (forecast date prefix), `Letzte 6h vs. vorherige 6h` (CO₂ trend hint), `Schnitt` / `Max Abweichung` (anomaly metric labels), `6h-Prognose wird berechnet (Trend + Open-Meteo Wetter)` and the related forecast headers, `Anomalien gesamt`, `Schnitt W`, `Verlauf + Prognose`, `🔋 Batteriespeicher`, `Antwort ist kein JSON`, `HOCH` / `MITTEL` / `NIEDRIG` standby risk pills, four `t('web.costs.projected', 'Prognose')` and one `t('web.fc.forecast','Prognose')` fallbacks, `Dyn. Tarif`, `Festpreis` fallback in plot dynprice card, the spot-price footer notes (`Festpreis`, `Dein Tarif`, `Billigste Stunde`, `Teuerste Stunde`, `Durchschnitt`), and `' ct/kWh teurer' / 'Gleicher Preis wie Festpreis'` in the savings line.
- **Hard-coded German in `services/export.py` PDF reports.** 37 ternary lang-conditionals like `"Mittl. Leistung" if not is_en else "Avg Power"` were collapsed to English-only — this branch was hit by *every* non-English language including French, Polish, Czech etc., so e.g. a French user got "Mittl. Leistung" instead of either French or English. Same for: `"Tagesreport Energie"`, `"Monatsreport Energie"`, `"Stunde"` matplotlib axis label, the `or "Gesamt kWh"` / `or "Kosten"` t() fallbacks, and 35 more. PDFs now use English headers across the board (translated strings for the labels themselves still come through `t(lang, 'pdf.report.…')`).
- **`web/templates/settings.html`: 79 hard-coded German strings replaced with English.** 30 German T() fallbacks for keys that *do* exist in i18n.py (so the fallback was only ever shown when something went wrong) plus 47 raw `label:"…"` / `hint:"…"` / `opts:[…]` strings inside the settings field-schema arrays (which were *not* routed through `tField()` / `tHint()` because they're literals in the schema dict). Includes the `pv_surplus.consumers`, `tariff_schedule`, `billing.issuer`, `billing.customer`, `pricing.tariff_type`, `co2.entso_e_api_token`, `weather.lon`, `ev_charging.wallbox_device_key`, `demo.scenario` field labels and hints. Plus 9 toast / confirm dialogs in the device add/remove and firmware-update flows. So if for any reason a language map ever lacks one of these keys, users see English not German.

### Notes
- This is the release where the **language stickiness fix** lives. After installing v16.19.1, every previously-translated string in the dashboard, plots, control, settings and PDF export panes will *stay* in English (or whatever language the user explicitly picks via Settings → Display → Language) regardless of how many other settings they save afterwards. Restart the app once after the update to pick up the new `app_context.py` boot path.
- Pre-commit checks pass: `python -m py_compile` over the touched files, `scripts/check_templates_js.py` parses the 4 `<script>` blocks in the 2 templates cleanly.

## 16.19.0 - 2026-04-11
### Fixed
- **Every hard-coded German string in every Python file, translated.** User reported "in JEDEM Tab ist deutsch bei kosten angefangen bis zum letzten" — the dashboard tabs (Costs, CO₂, Forecast, Standby, Anomalies, Compare, Heatmap, EV Charging, Tariff, Goals, Tenants, Savings potential, …) still leaked German text even though the app is forced to English at boot. Root cause: dozens of `t('web.key','GERMAN FALLBACK')` calls in `services/webdash.py` used German fallbacks — and many of those keys are not registered in `i18n.py` at all, so the JS `t()` helper returned the German fallback verbatim. In addition, raw German HTML strings (not routed through `t()` at all) were embedded across tenant billing, spot-price blocks, EV log, standby hints, goals card, badges, advisor tips, ENTSO-E log lines, Telegram daily/monthly summaries, setup/sync/health blueprint error strings, and the zones.py country dropdowns.
- **`services/webdash.py`**: replaced 64 German fallbacks in `t()` calls (costs/month, standby/annual_cost, anom/by_device, fc/next_month, goals/streak_days, cmp/days, co2/green_score, hm/year_overview, loading, …) with proper English equivalents. Also scrubbed ~40 raw German HTML literals: tenant billing card (Mieter, Gemeinschaftsflächen, Einzug/Auszug, MwSt, Grundgebühr, Abrechnung berechnen, Fix/Dynamisch, "Keine Mieter angelegt"), the spot-price cheap-windows pane (Günstigste Zeitfenster, Waschmaschine/Wärmepumpe, Festpreis, ggü. Festpreis, Billigste/Teuerste Stunde, h Zeitblock, "Bei 2 kWh Verbrauch", "Preise inkl. Netzentgelt … MwSt. …"), EV log card (Ladeübersicht, Ladevorgänge, Datum/Zeit/Dauer, "Keine Ladevorgänge erkannt", Wallbox in Settings), savings-potential standby tip ("Standby-Stecker oder Zeitschaltuhr spart … €/Jahr"), Goals statistics (Tages ø, Tagesziel, Tage unter Ziel, Gespart), compare pane (Gesamt-Vergleich, Wochentags-Profil, Faktor relativ zum Durchschnitt), iOS Scriptable widget (Prüfe WiFi & IP-Adresse, Dashboard öffnen, Heute/Monat/Prognose/Leistung, Spotpreis/Festpreis, "Spotkosten heute", Energie, Menü), sync status panel (Status nicht verfügbar, Keine Geräte konfiguriert, nie, Letzte Sync-Zeiten, Status-Abruf fehlgeschlagen), timeout messages (Zeitüberschreitung), loading-msg / error-msg patterns (Lade…, Fehler:), per-tab 30-day consumption / week trend / last month / yearly projections, Dyn. Tarif, Festpreis, Öffnen, E-Auto Ladeprotokoll, Tarifvergleich, Batteriespeicher, KI-Energieberater, Ziele & Erfolge, Smart-Zeitplanung.
- **`services/ai_advisor.py`**: 13 German Tip titles + descriptions rewritten in English — Standby-Verbrauch → "Standby consumption", Günstigste Stunden nutzen → "Use the cheapest hours", Verbrauch gestiegen/gesunken → "Consumption rising/falling", Kältewarnung → "Cold warning", Hitzewarnung → "Heat warning", Dynamische Strompreise aktivieren → "Enable dynamic electricity prices", Solar-Monitoring einrichten → "Set up solar monitoring". Advisor LLM prompt also switched from "Du bist ein Energieberater … Antwort auf Deutsch" to "You are an energy advisor … Answer in English".
- **`services/gamification.py`**: all 10 `BADGE_DEFS` names + descriptions (Energiesparer, Sparchampion, Standby-Killer, Grüne Stunde, Solar-Champion, 7-Tage-Serie, 30-Tage-Serie, Nachtsparer, Spitzenvermeidung, Konstant sparsam) translated to English equivalents.
- **`web/blueprints/health.py`**: firmware update response strings ("Nur Beta-Update verfügbar", "Kein Firmware-Update verfügbar", "Update auf … gestartet", "Update läuft bereits") → English.
- **`web/blueprints/sync.py`**: CO₂ + spot-price manual-refresh JSON errors ("CO2 fetcher nicht aktiv", "CO2 Abruf gestartet", "Spot-Preis Fetcher nicht aktiv", "Spot-Preis Abruf gestartet") → English.
- **`web/blueprints/tenants.py`**: module docstring + "Keine Mieter konfiguriert" error → English.
- **`services/sync.py`**: 6 progress / log strings ("Gerät unterstützt kein EMData-CSV", "Bereich … Chunks", "Lade {a}-{b}", "Keine Daten (außerhalb Historie)", "Fehler:", "Chunk fehlgeschlagen", "fertig – Chunks OK", "unverändert", "Zeilen") → English.
- **`services/entsoe.py`**: CO₂ fetch service log lines ("CO₂ Bereinigung", "Fehler (Versuch)", "Chunk übersprungen", "CO₂ Import: Werte gespeichert", "CO₂ Import abgeschlossen mit N fehlgeschlagenen Chunks", "Lücken wurden mit Schätzwerten aufgefüllt", "Kraftwerksmix: Stunden nachgeladen", "Kraftwerksmix Backfill fehlgeschlagen") → English.
- **`web/background.py`**: Telegram daily + monthly summary builders — headers ("Tagesbericht", "Monatsbericht"), section titles ("Geräte", "Geräte-Ranking", "Gesamt", "Tagesschnitt", "Bester/Schlechtester Tag", "Monats-Hochrechnung", "Jahres-Hochrechnung", "Spitzenstunde", "Nacht-Grundlast", "24h-Verlauf", "Baumtage", "vs. Vortag", "vs. Vormonat", "Keine Daten vorhanden"), matplotlib chart titles & axis labels ("Stundenverlauf", "Stunde", "Geräte-Verbrauch", "Tagesverlauf", "Tag", "Geräte-Anteil", "Schnitt") → English.
- **`services/tariff_compare.py`**: hard-coded fallback tariff name "HT/NT Tarif" → "Day/Night TOU"; runtime-generated "Aktueller Tarif" / provider "Aktuell" → "Current tariff" / "Current".
- **`services/zones.py`**: all ~130 spot-price and CO₂ bidding-zone labels translated from German to English (Deutschland → Germany, Österreich → Austria, Großbritannien → Great Britain, Dänemark West → Denmark West, Italien – Mitte/Süd → Italy – Centre/South, Japan – Tokio → Japan – Tokyo, Südafrika → South Africa, Südkorea → South Korea, Vereinigte Arabische Emirate → United Arab Emirates, …) plus the optgroup labels ("Europa (Energy-Charts, ohne Anmeldung)" → "Europe (Energy-Charts, no key)", "USA (EIA, API-Key erforderlich)" → "USA (EIA, API key required)", "Australien (AEMO, ohne Anmeldung)" → "Australia (AEMO, no key)", "ENTSO-E (Europa, eigener API-Token)" → "ENTSO-E (Europe, own API token)").
- **`services/export.py`**: removed the `"Gerätedetails" if not is_en else "Device Details"` conditionals — now always uses the English title (DE/FR/PL/IT/ES/… users were getting German instead of their language anyway because the ternary only special-cased English).
- **`io/config.py`**: replaced the German billing placeholder defaults ("Firma Muster GmbH", "Musterstraße", "Kunde", "Kundenstraße") with neutral English ones ("Example Company Ltd", "Example Street", "Customer").

### Changed
- **`services/webdash.py` iOS widget (`_SCRIPTABLE_WIDGET_JS`)**: the raw Scriptable JS template that users import into Scriptable is now fully English — all card labels (Leistung, Heute, Monat, Prognose, Spotpreis, Festpreis, Energie, Spotkosten heute, Dashboard öffnen), the offline "Prüfe WiFi & IP-Adresse" fallback, and the header comments. Existing installs keep running — next `/widget.js` fetch delivers the new text automatically. User feedback: "das ändert die sprache nicht!! 📱 IOS WIDGET" — now it does.

### Notes
- **Process**: wrote a multi-pass Python audit script that greps `src/shelly_analyzer/**/*.py` for (a) raw umlauts `[äöüßÄÖÜ]` and (b) a dictionary of ~50 common German trigger words, excluding comments. After each round of fixes the scan is re-run until the only remaining hit is `i18n.py` itself (legitimate DE translation data). This is the same "search → fix → re-grep → repeat" loop I use for i18n hygiene.
- **Total**: ~240 German strings removed across 13 Python files (`webdash.py` alone: ~100 hits). `scripts/check_templates_js.py` passed post-edit: 2 templates, 4 `<script>` blocks, all parse cleanly.
- **No new i18n keys were added this release** — the existing `t()` infrastructure already covers every touch-point; the bug was that German strings had slipped in at write-time. Going forward, rely on the pre-commit umlaut scan (see `feedback_i18n_always.md`).

## 16.18.0 - 2026-04-11
### Fixed
- **105 more hard-coded German strings in `/settings` translated.** Deep audit + systematic fix of every untranslated label / hint / option / button / toast / confirm across the settings page. User reported the Health Check, Spot Price, Web Server, Pricing & Tariff sections (and basically every settings menu) still showed German in non-DE languages — this release wires them all through the i18n system. Breakdown:
  - **`renderField` now auto-translates via 3 new helpers**: `tSubField(parentKey, sf)` for nested list-field labels (tou.rates.name, pricing.tariff_schedule.start_date, pv_surplus.consumers.device_key, tenant.tenants.name, etc. — 17 sub-field labels), `tHint(f)` for the hint text under each field (17 hints: `settings.hint.ui.live_web_token`, `settings.hint.spot_price.tariff_type`, `settings.hint.co2.entso_e_api_token`, `settings.hint.billing.customer.address`, …), and `tOpt(fieldKey, optKey, optLabel)` for every `<option>` label in flat selects (32 options across `ui.theme`, `ui.plot_theme_mode`, `ui.live_daynight_mode`, `ui.autosync_mode`, `ui.telegram_detail_level`, `spot_price.tariff_type`, `spot_price.primary_api`, `advisor.llm_provider`, `demo.scenario`, `tariff_type`). Lookup key template: `settings.field.<parent>.<sub>`, `settings.hint.<field>`, `settings.opts.<field>.<value>`.
  - **Custom `renderHealth()`**: `<h2>Health Check</h2>`, "Ping aller Shellys + Firmware-Status", "🩺 Jetzt prüfen", "⬆ Alle updaten", "Klick „Jetzt prüfen" für aktuellen Status" — all 6 strings now `T(settings.health.*, …)`.
  - **Custom `renderAlerts()`**: section title, loading state, "Neue Regel" / "Aktualisieren" buttons, inside the `<template>` every field label ("Name / ID", "Aktiv", "Gerät", "Metrik", "Operator", "Schwelle", "Dauer (Sek)", "Cooldown (Sek)", "Popup/Beep", "Nachricht", "E-Mail"), "Keine Regeln konfiguriert" empty state, the "Hohe Last" default message for new rules, `confirm("Regel … löschen?")`, "✓ Gespeichert" toast — 18 strings.
  - **Custom `renderAbout()`**: `<h2>Über</h2>`, "App-Version", "Config-Version", "Lade…", "Lade DB-Statistik…" — 5 strings.
  - **Device-card inline labels in `renderDevices()`**: "Name", "Host / IP", "Schlüssel (read-only)", "EM-ID", "Typ" + 3 kind options (Energy Meter / Switch / Relais / Unbekannt), "Generation" + "Auto" option, "Phasen" + 3 phase options (1-phasig / 2-phasig / 3-phasig), "Modell" + placeholder "z. B. SHEM-3", "HTTP user (password-protected Shellys)", "HTTP password" + 2 placeholders ("(saved – type to change)", "leave empty for unprotected device"), "EMData / historical data supported", "Status", "Online", "Offline / no data", "password set" — 21 strings all under `settings.devcard.*`.
  - **`triggerFirmwareUpdate()` / `updateAllWithPendingFirmware()` / `deleteAlertRow()`**: the 4 German `confirm()` dialogs + 4 toasts now go through T() with named params (`{name}`, `{n}`, `{id}`). Previously the user saw `Firmware-Update für "Shelly" starten?` even in French.
  - **`<option value="*">Alle Geräte</option>`** in the alert rule device picker → `T("settings.alerts.all_devices", …)`.
  - **`(keine)` fallback** in `select-device` dropdowns → `T("settings.opts.device.none", …)`.
  - **Inline "Fehler" strings** in 4 error-display branches of `renderUpdates()` / `renderSSL()` / `checkUpdateStatus()` → `T("settings.err", "Fehler")`.
  - **105 new i18n keys registered in `i18n.py`** (59 from `T()` calls, 17 hints, 32 select options, minus duplicates). All with proper German AND proper English values — I also fixed 11 EN placeholders that had inherited German during the first pass (Fix→Fixed, Monat→Month, Wärmepumpe→Heat pump, aWATTar (nur DE/AT)→aWATTar (DE/AT only), Ollama (lokal)→Ollama (local), Haushalt→Household, PV-Haus→PV home, Mieter→Tenant metering, Ausführlich→Detailed, Kurz→Brief, Energy-Charts (alle EU)→Energy-Charts (all EU)).
  - **DE + EN maps both at 1975 keys**, perfectly synced. The 7 partial-language overlays (fr/pt/it/pl/cs/ru) fall back to English for every new key, so Français / Italiano / Polski / Česky / Русский / Português users now see English translations of the previously-German strings instead of leaking German through the `de → en → requested` chain.
  - **`scripts/check_templates_js.py` still passes** — all 4 `<script>` blocks in the 2 HTML templates parse cleanly after the edit.

## 16.17.2 - 2026-04-11
### Added
- **Language switch now auto-reloads the Settings page.** When the user changes `ui.language` on the Anzeige section and clicks 💾 Speichern, `saveSection()` detects the delta between the new value and the previously-loaded `cfg.ui.language`, shows the ✓ Gespeichert toast, waits 350 ms so the toast is visible, and then calls `window.location.reload()`. The reload re-fetches `/api/i18n` in the new language and every label / button / section title re-renders without the user having to manually refresh. Previously the settings page stayed in the old language until the next navigation, which looked like nothing happened.
- **`scripts/check_templates_js.py` — pre-commit JS sanity check.** Parses every `<script>` block in every `web/templates/*.html` file with esprima and exits non-zero on the first syntax error. This exists specifically so the v16.17.0-class bug ("blank /settings") can never ship again: a parse error means the `<script>` block never runs, which makes the entire page blank — and if it's the Settings page, users can't even reach the in-app updater to install the fix. Must be run before every template edit; also wired into the commit skill's pre-flight so I can't forget.

### Fixed
- Nothing from user reports this round — the release is driven by "das darf nie wieder vorkommen" (never again) + one UX polish.

## 16.17.1 - 2026-04-11
### Fixed
- **Blank `/settings` page regression from 16.17.0.** `renderIosWidget()` passed an HTML snippet to `T()` whose second argument used `\"` escapes inside a double-quoted JS string (`T("key","Install <a href=\"…\"…>")`). Inside a template-literal `${…}` interpolation, the JS parser interpreted `\\` as an escaped backslash and then terminated the inner string at the following raw `"`, turning the rest of the URL into an unexpected identifier. The entire settings script block failed to parse, so the page loaded empty. Fix: switched the outer string to single quotes so the inner `"` characters pass through literally. `esprima.parseScript` of the full main script now succeeds.
- **Two settings icons in the dashboard header.** v16.17.0 made the existing `⚙ btn-live-settings` button redirect to `/settings#sec-devices`, but the legacy `_render_dashboard_html()` injection at `web/__init__.py` was still adding a second `🔧` anchor right before `btn-theme`. That injection is removed — the header now has a single settings icon.

## 16.17.0 - 2026-04-11
### Added
- **Single source of configuration: everything is now in `/settings`.** The dashboard's gear-icon modal (live-settings) is gone — clicking ⚙ on the dashboard header now jumps straight to `/settings#sec-devices`. No more "two places to configure things":
  - **Drag-to-reorder devices in the Devices section.** Each device card grows a `⋮⋮` drag handle. Grab and drop to reorder; the new order is persisted to `localStorage.device_order` (same key the dashboard reads), so the Live tab follows immediately. Drop targets get a 2 px accent-coloured top/bottom line as visual feedback, and the dragged card fades to 45 % opacity. Native HTML5 drag-and-drop, no library.
  - **Per-device visibility toggle on the Devices section.** A 👁 checkbox in each device card writes the key to `localStorage.hidden_devices` — the Live tab hides the card without deleting any of its history or sync state. Toggle back on to bring it back.
  - **iOS Widget section moved to `/settings → Erweitert → iOS Widget`.** Same content as the old modal — install instructions (5 steps), the live host address shown as a copyable `<code>` block, "📋 Copy script" button (`navigator.clipboard.writeText` of `/widget.js`) and "⬇ Download .js" link. New `settings.ios_widget.*` i18n keys (10 strings) for both DE and EN.
  - **Hint banner** on the Devices section: "Drag the ⋮⋮ handle to reorder devices on the Live tab. Toggle 👁 to hide a device from the Live tab without deleting its data."
- **20 new i18n keys** (DE + EN, synced) for all the moved-in UI: drag hint, visibility label, "Probe", "Add", "Setup wizard" button, IP placeholder, the iOS widget step list and buttons. DE + EN now at **1870 keys** each.
- The legacy `live-settings-modal` HTML in `webdash.py` is left in place but no longer reachable from the UI (the gear button bypasses it). Will be removed in a follow-up.

## 16.16.1 - 2026-04-11
### Fixed
- **iOS widget instructions now translated.** The "📱 iOS Widget (Scriptable)" section in the live-settings modal (steps 1–5, the "Script kopieren" button, "⬇ Download .js", "Kopiert!" toast) was hard-coded German. All 10 strings are now `_t(lang, "web.widget.*")` placeholders fed into the template via the dashboard render dict. DE + EN both at 1850 keys, perfectly synced. Other languages fall back to English.
- **`config.example.json` re-synced.** Devices in the example were missing the `username` and `password` fields added in 16.15.0 (the path-walker missed list children). Regenerated from current `AppConfig()` defaults, sanitized placeholders preserved (`<github-user>/<repo>`, `<Your Company>`, `X.Y.Z` etc.).

## 16.16.0 - 2026-04-11
### Fixed
- **i18n leakage: hard-coded German strings now translated in all 9 languages.** Users on French / Italian / Polish / Czech / Russian / Portuguese reported untranslated German strings throughout the wizard and settings page. Audit + fix:
  - **Setup wizard (`/setup`)**: full refactor — every label, button, hint, error, prompt and confirmation now goes through the `T(key, fallback)` helper. The wizard fetches `/api/i18n?prefix=setup.` on init and renders in the active session language. New `setup.*` namespace adds 47 keys (welcome intro, device add, mDNS scan, IP-add, pricing form, spot zone form, done page, all toasts, the password prompt for protected Shellys). The `<html lang>` attribute is also set from the i18n response.
  - **Settings page (`/settings`)**: 41 missing `settings.field.*` and 2 missing `settings.section.*` keys added (SSL cert, Demo mode, tariff schedule, TOU rate fields, PV surplus consumer schema, tenant editor schema, billing address fields, EIA / Electricity Maps API key labels). Hard-coded `<h2>Geräte</h2>` and 7 inline `toast("Fehler: ..." + e.message)` calls replaced with `T("settings.toast.error", ..., {err: ...})`. The "delete device" `confirm()` and the firmware update toast also use `T()` now.
  - **Live tab update banner** (`webdash.py`): `Neue Version verfügbar` / `Einstellungen öffnen` are now rendered via `{web_update_banner_title}` / `{web_update_banner_open}` template placeholders sourced from `_t(lang, "web.update_banner.*")`, so they translate with the rest of the dashboard.
  - **`health.py` blueprint**: Gen 1 OTA error responses (`Update auf {ver} gestartet`, `Kein Firmware-Update verfügbar`, `Update fehlgeschlagen`, `Gerät nicht erreichbar`) translated to English (the API layer is always English; the UI translates the keys it cares about via `T()`).
  - **`/api/i18n` blueprint**: filter now also returns `setup.*` keys so the new wizard can render in any language.
  - **DE and EN maps now perfectly synced** at 1841 keys each (was 1756 before this release). The 7 partial-language overlays (fr/pt/it/pl/cs/ru) still fall back to English for any key not explicitly translated, so users on those languages now see English for the new keys instead of German.
- Per-version count check: `len(set(de) ^ set(en)) == 0` is asserted before every commit going forward (no more "DE has key X but EN doesn't" → German leaks into all 6 partial languages via the de→en→requested fallback chain in `get_lang_map()`).

## 16.15.1 - 2026-04-11
### Changed
- **README updated** to document the v16.15.0 features:
  - New 🔐 hero bullet for password-protected Shelly support (Gen 1 → Basic, Gen 2 / 3 / 4 → Digest, all platforms).
  - New 🔮 hero bullet for the trend + weather CO₂ forecast shipped in 16.14.0.
  - "Languages" section now states the app always starts in English and lists `en` as the default.
  - New "Password-Protected Shellys" section with the gen-vs-auth table, auth-flow explanation, security notes (`config.json` storage, masked GET response, `***` placeholder behaviour) and the list of HTTP touch-points (live poller, sync, scheduler, switch toggle, firmware OTA, mDNS rescan, Probe button).
  - Self-updating bullet now reflects the hourly poll cadence (was 6 h before 16.14.0).

## 16.15.0 - 2026-04-11
### Added
- **Password-protected Shelly devices are now reachable.** All Shelly generations are supported on every platform (Windows / macOS / Linux):
  - **Gen 1** (e.g. Shelly EM, 3EM, 1, 2.5, Plug S) → HTTP **Basic** auth.
  - **Gen 2 / 3 / 4** (Plus / Pro family) → HTTP **Digest** auth.
  - The new `ShellyHttp.set_credentials(host, user, password)` registers per-host credentials on the centralized HTTP client. Each request tries Digest first; on a 401 the client parses the `WWW-Authenticate` header, switches to Basic if the device requires it, retries once, and caches the chosen scheme so subsequent calls go through with one round trip. No `requests`-version-specific behaviour, no platform-specific paths — just `requests.auth.HTTPDigestAuth` / `HTTPBasicAuth` which ship with the standard `requests` package.
  - **`DeviceConfig`** gains `username: str = "admin"` and `password: str = ""` fields. Both are persisted in `config.json` and merged on settings update. The web `GET /api/devices` response never returns the actual password — it returns `username` + a `has_password: bool` flag instead, and `PUT /api/devices/<key>` honours the `***` masked placeholder so the saved password isn't accidentally overwritten when the user edits other fields.
  - **All HTTP call sites** (`MultiLivePoller`, `LivePoller` per-device thread, scheduler, sync, switch control, firmware OTA, discovery probe) now register credentials before the first request, so password-protected devices work end-to-end: live polling, historical sync, schedule push/pull, switch toggling, OTA updates, mDNS rescan.
- **Settings → Devices: HTTP user / password inputs.** Each device card on the Settings page now has two new fields ("HTTP user" and "HTTP password"). Empty password = no auth (existing behaviour). When a password is saved, the input shows `***` and the row gets a 🔒 badge. The 🔌 "Probe" button now sends the form's credentials and surfaces a `prompt()` dialog if the device replies 401 — entering the right password caches it into the form so the user can hit "Save".
- **Setup wizard: credential prompt for password-protected devices.** When the user clicks "Add" on a discovered device or types an IP under "Add manually", the wizard sends an unauthenticated probe first. If the device responds 401, a prompt asks for the admin password and re-tries the add request with the credentials in the body. The wizard then persists the device with its credentials in one go — no separate "edit" step needed.
- **Discovery / probe surface 401 as `auth_required`.** `services/discovery.probe_device(host, username, password)` now signals `ValueError("auth_required")` when the device replies 401 and no credentials were supplied. `/api/devices/probe` and `/api/devices` (POST) translate this into HTTP 401 + `{ok:false, error:"auth_required"}` so any UI calling these endpoints can show a credential prompt.

### Changed
- **App always starts in English.** The runtime UI language is reset to `"en"` on every fresh start, regardless of the saved `cfg.ui.language` value. The user can switch language during the session via Settings (which is persisted), but the next app start brings English back. This makes the app shareable on demos, screenshots and Reddit posts without surprising visitors with a German UI on first boot.

## 16.14.2 - 2026-04-11
### Fixed
- **No more flat 400 g/kWh spikes in the CO₂ chart.** The legacy gap-fill in `Co2FetchService._tick()` (entsoe.py) wrote a constant mean intensity into every missing recent hour, which appeared as ugly steps in the chart. That fill is removed; the new `Co2ForecastService.fill_recent_estimates()` now back-fills the last 72 hours with proper trend-+-weather estimates instead — same model used for the 6 h forward forecast (per-hour-of-day median × Open-Meteo wind/sun/temp/rain factor) — written to the DB with `source='forecast'`. Real provider rows always overwrite forecast rows on the next fetch (`INSERT OR REPLACE` on `(hour_ts, zone)`).
- **Live "AKTUELLE NETZ-CO₂-INTENSITÄT" uses the forecast value when real data is missing or stale.** The `co2_live` and `co2` actions now fall back to the forecast cache for the current hour if the latest real data point is older than the current hour boundary. New `current_source` field exposes whether the displayed value is `live` or `forecast`. As soon as ENTSO-E / Electricity Maps return real data for the current hour, the forecast is overwritten and the source flips back to `live`.
- **`find_co2_gaps(include_estimated=True)` now also treats forecast-source rows as gaps**, so the next provider fetch will refresh them with real data instead of leaving stale forecast rows in place. `delete_estimated_co2` deletes both `estimated` and `forecast` placeholder rows when running the 48 h cleanup.
- New `db.delete_forecast_co2(zone, after_ts)` helper for refreshing the forecast window without touching real data.
- `Co2ForecastService.trigger_now()` now runs both forward forecast AND backfill in one pass; the forecaster fires immediately on startup (2 s delay) so the chart doesn't show a spike during the first 25 s.
- Open-Meteo fetch now accepts `past_hours` (uses Open-Meteo's `past_hours` query parameter, returns up to 168 h of historical weather alongside the forecast).

## 16.14.1 - 2026-04-11
### Added
- **6 h forecast continuation in the CO₂ intensity chart.** The main canvas chart on the CO₂ pane (`_drawCo2Chart`) now extends past "now" with the forecast points returned by `services/co2_forecast.py`: dashed line in the same green/amber/red colour scheme, soft blue area fill, point markers and `+1h … +6h` axis labels. The chart's y-axis auto-rescales to fit forecast peaks, and the "jetzt" marker is anchored at the boundary between historical and forecast data so users can read the trend continuation at a glance. The `co2` action now returns the same `forecast[]` + `forecast_updated_ts` fields as `co2_live`, so the chart shows the forecast for every range (`24h`, `7d`, `30d`, `all`).

## 16.14.0 - 2026-04-11
### Added
- **Trend-aware 6 h CO₂ forecast** with weather data. New `services/co2_forecast.py` computes a forward-looking CO₂ intensity forecast for the configured bidding zone instead of showing a flat static value:
  - **Baseline** = per-hour-of-day median of the last 14 days of real (non-estimated) CO₂ data in the DB. This tracks the zone's real trend (night vs. day, weekday patterns) instead of assuming a constant ~380 g/kWh.
  - **Weather adjustment** via the free **Open-Meteo** API (no API key, global coverage) — cloud cover, wind speed at 10 m, temperature, precipitation for the zone's centroid. Strong wind lowers intensity in wind-heavy zones (DE, DK, AU-SA, UK), clear sky + daylight lowers it in solar-heavy zones (CA, IT-S, AU-QLD), cold weather raises it in thermal-heavy zones (PL, US-MIDW-MISO), rain lowers it in hydro-heavy zones (NO, CH, AT, CA-QC, BR, IS).
  - **Per-zone generation-mix profile** weights how strongly each weather factor kicks in, so wind has 3× the effect in DK-1/DK-2 (55 % wind share) as it does in CH (1 % wind share).
  - Covers **150+ zones** across ENTSO-E (underscore form) and Electricity Maps (hyphen form) with population-weighted centroids for Europe, North America, South America, Asia, Oceania, Africa, and the Middle East.
  - Runs as a new `Co2ForecastService` background thread that refreshes every hour alongside the CO₂ fetcher. In-memory only — the forecast is ephemeral and doesn't pollute the `co2_intensity` table.
  - **New 6 h forecast strip** on the CO₂ pane under the live-intensity hero card. Each hour shows the forecasted intensity (colored by green/dirty thresholds), a ↑/↓/→ vs-baseline arrow, a weather icon (☀/⛅/☁), and the forecasted temperature. Hovering reveals cloud %, wind m/s, and temp °C. Live-refreshes every second via the existing `/api/co2_live` poll.
  - `/api/co2_live` now returns `forecast: [{hour_ts, intensity_g_per_kwh, baseline_g_per_kwh, weather_factor, cloud_cover_pct, wind_ms, temp_c, precip_mm}]` + `forecast_updated_ts`.
- **Update check cadence raised from every 6 hours to every hour** — GitHub traffic is still well under any rate limit, and the Live-tab update banner now appears much sooner after a new release is published.

### Fixed
- **CO₂ grid intensity now uses live DB values** instead of the flat 380 g/kWh `pricing.co2_intensity_g_per_kwh` fallback. Three places in `action_dispatch.py` looked up the non-existent attribute `cfg.co2.entsoe_token` (typo: the field is `entso_e_api_token`), which always evaluated to empty, so the code always fell through to the static fallback — even with ENTSO-E or Electricity Maps fully configured. The dashboard, costs heatmap, and solar stats now correctly gate on `cfg.co2.enabled` and query real per-hour intensity from the `co2_intensity` table.

### Changed
- **Semantic versioning: bumped MINOR (16.13 → 16.14)** for this feature release. Going forward the project follows MAJOR.MINOR.PATCH strictly: MINOR for new features, PATCH for bugfixes, MAJOR for breaking changes.
- **`config.example.json` regenerated** from the current `io/config.py` defaults via `save_config()`. Was pinned at `v11.17.3` and missing 30+ config fields added in the last 5 major releases (theme, SSL, weather, spot-price fee breakdown, Electricity Maps key, EIA key, tenant billing, MQTT, InfluxDB, Prometheus, NILM, etc.). All placeholders (device keys, billing issuer/customer, GitHub repo) are now neutral so nothing looks like leaked real data.

## 16.13.60 - 2026-04-11
### Changed
- **README updated** to reflect the new worldwide spot-price / CO₂ coverage. The "Dynamic Spot Market Prices" section now documents all three provider groups (Energy-Charts/aWATTar for Europe, EIA for the USA, AEMO for Australia) with the full zone list, API-key requirements and automatic currency conversion. The "Why" hero bullets call out the new `USA via EIA, Australia via AEMO` and `92 Electricity Maps zones` coverage. "Who it's for" targets dynamic-tariff customers worldwide (Tibber/aWATTar/Ostrom in EU, Griddy/Rhythm in ERCOT, Amber in Australia). New bullet for the self-updating feature (6h GitHub poll + one-click banner install/rollback from the Live tab) shipped in 16.13.59.

## 16.13.59 - 2026-04-11
### Added
- **Auto update notifications on the Live tab.** A new background thread in `BackgroundServiceManager` polls GitHub every 6 hours via `services/updater.check_latest_release()` and caches the result. A new `GET /api/updates/cached` endpoint exposes the cached payload without hitting the network, and the dashboard polls it every 30 minutes. When a newer release is detected, a gradient banner appears at the top of the Live pane (`Neue Version verfügbar · v16.x.x → Einstellungen öffnen`); clicking it navigates to `/settings#sec-updates` so the user can review and install or roll back to any of the last 10 releases.
- **Global spot market prices.** Three new providers feed the existing `spot_prices` table:
  - **EIA (US)** via `api.eia.gov/v2/electricity/wholesale/daily-region-data` — covers 13 wholesale regions (`US-CAL`, `US-CAR`, `US-CENT`, `US-FLA`, `US-MIDA`, `US-MIDW`, `US-NE`, `US-NW`, `US-NY`, `US-SE`, `US-SW`, `US-TEN`, `US-TEX`). Requires a free API key registered at eia.gov/opendata/register.php; new `spot_price.eia_api_key` config field.
  - **AEMO (AU)** via `aemo.com.au/aemo/api/v1/visdata/nem/spot` — covers the five NEM regions (`AU-NSW`, `AU-QLD`, `AU-SA`, `AU-TAS`, `AU-VIC`). No API key required, 30-minute rolling window.
  - Prices are converted from USD / AUD to EUR/MWh via daily ECB rates from `api.frankfurter.app` (cached per-day, process-local) so the stored values are directly comparable with EU spot prices and the existing cost math works unchanged.
  - `SpotPriceFetchService._fetch_chunk()` auto-dispatches based on the zone prefix — `US-*` → EIA, `AU-*` → AEMO, everything else → Energy-Charts / aWATTar. The user can't misconfigure themselves into an empty-fetch loop by picking the wrong "API" dropdown.
- **Global CO₂ intensity.** New `services/electricity_maps.py` wraps the Electricity Maps v3 API (`api.electricitymap.org`) and writes into the same `co2_intensity` table as the existing ENTSO-E integration:
  - **92 global zones** grouped by continent: North America, South America, Asia, Oceania, Africa, Middle East, plus all EU zones. Covers the USA (CAISO, ERCOT, ISO-NE, NYISO, PJM, MISO, BPA, SRP, Duke, FPL), Canada (ON, QC, BC, AB), Mexico, Brazil, Argentina, Chile, Colombia, Peru, Japan (7 subregions), South Korea, Taiwan, China, India (4 subregions), Indonesia, Malaysia, Philippines, Thailand, Vietnam, Australia (6 states), New Zealand, South Africa, Egypt, Morocco, Nigeria, Kenya, Israel, Turkey, UAE, Saudi Arabia, and Singapore/Hong Kong.
  - Requires a free API key from electricitymap.org; new `co2.electricity_maps_api_key` config field.
  - `BackgroundServiceManager._start_co2_fetcher()` now dispatches to the `ElectricityMapsFetchService` when the selected CO₂ zone uses the hyphen format (e.g. `US-CAL-CISO`, `JP-TK`) and an Electricity Maps key is present. Underscore zones (`DE_LU`, `SE_4`) keep using ENTSO-E.
- **Grouped zone dropdowns in settings.** The spot-price and CO₂ zone selectors now render `<optgroup>` elements sourced from `/api/zones` (`spot_grouped`, `co2_grouped`). The spot selector has three groups (Europa · USA · Australien); the CO₂ selector has two (ENTSO-E · Electricity Maps). New API-key password fields for EIA and Electricity Maps sit right next to their respective zone pickers, with hints linking to the free-registration pages. All three new secrets (`co2.entso_e_api_token`, `co2.electricity_maps_api_key`, `spot_price.eia_api_key`) are masked as `***` in `GET /api/settings` and restored from the original config on `PUT` so they're never exposed to the browser after the first save.

## 16.13.58 - 2026-04-10
### Changed
- **Hero screenshot replaced** in the README with a real-world 5K desktop capture (5120×2706) showing the Live tab with an expanded device card (voltage, current, power factor, phase details, sparklines, reactive power, neutral current, frequency). Much more information-dense than the automated 4K headless shot.

## 16.13.57 - 2026-04-10
### Added
- **Big README marketing rewrite** targeted at making the repo discoverable and attractive to new visitors landing on the GitHub page:
  - Hero section with center-aligned title, one-line elevator pitch, 7 shields.io badges (license, Python, Flask, release, last commit, i18n languages, platforms) and the 4K Live dashboard screenshot pinned right at the top.
  - Dedicated "**Why Shelly Energy Analyzer?**" section contrasting against commercial dashboards, with a "What it does that others don't" bullet list calling out the load-bearing features (exact tariff handling, real ENTSO-E CO₂ intensity, NILM, PV surplus automation, smart scheduling, Home Assistant MQTT, iOS widget, REST API, 100 % self-hosted, zero subscription).
  - "**Who it's for**" section listing home owners, PV prosumers, landlords, dynamic-tariff customers, Home Assistant tinkerers and data nerds.
  - Compact 3-block quickstart (macOS / Linux / Windows) right under the hero.
- **GitHub repo metadata set via `gh repo edit`** so the About box on the repo page is no longer empty:
  - Description: "Self-hosted energy monitoring, cost tracking and smart automation for Shelly EM / 3EM. Flask web app with 23 dashboards, dynamic spot tariffs, real ENTSO-E CO₂ intensity, PV/solar, NILM appliance detection, MQTT/Home Assistant, InfluxDB/Prometheus, iOS widget. No cloud, no subscription."
  - **20 discoverability topics**: `shelly`, `shelly-em`, `energy-monitoring`, `power-monitoring`, `smart-home`, `home-automation`, `home-assistant`, `self-hosted`, `flask`, `python`, `photovoltaic`, `nilm`, `entsoe`, `spot-price`, `dynamic-tariff`, `mqtt`, `influxdb`, `prometheus`, `dashboard`, `iot`.
  - **GitHub Discussions enabled** so there's a community space beyond issues.
- **`.github/ISSUE_TEMPLATE/`** – bug report (version, OS, Python, devices, what-happens, repro, logs, config, checks), feature request (problem, solution, alternatives, area multi-select), and a `config.yml` that disables blank issues and points to Discussions + README.
- **`SECURITY.md`** – private disclosure via GitHub Security Advisories, scope (in + out), supported versions, credit policy.
- **`CONTRIBUTING.md`** – dev environment setup, project layout walkthrough, versioning workflow (bump `__init__.py` + `pyproject.toml` + CHANGELOG), pull request expectations, no-secrets reminder, how to help without coding (translations in `i18n.py`, screenshots, docs, bug reports).

## 16.13.56 - 2026-04-10
### Changed
- **All screenshots regenerated** from the current web UI. Old `web_*` + `plots_*` PNGs removed; replaced with a complete set in two size profiles:
  - **Desktop 4K** at native 3840×2160 (DPR 1, viewport captures).
  - **iPhone 16 Pro Max** at 1290×2796 (CSS 430×932 × DPR 3, full-page captures).
  - Both light and dark theme variants for Live / Costs / Heatmap / CO₂.
  - Captured automatically via a Playwright script (`/tmp/sea_capture.py`) that drives `switchPane()` + waits for the loading spinner to disappear before each shot, so no half-loaded panes.
- Only panes whose feature is **enabled** in the live config are included in the README (solar/battery/advisor/EV charging are disabled in the reference install, so the README skips them to avoid showing empty sections).
- **README screenshot section rewritten** into two dedicated tables (Desktop + Mobile) with dedicated dark-theme sub-tables. Plots section removed — the plots iframe is now reachable from the dashboard's Plots tab and no longer warrants its own per-metric screenshot wall.
- **Widget screenshots** (`widget_small.png`, `widget_medium.png`, `widget_large.png`) were preserved unchanged.

## 16.13.55 - 2026-04-10
### Changed
- **Bidding zones are now dropdowns** in Settings → Energie → Spot-Preise and Settings → Energie → CO₂. Previously both were free-text inputs where a typo silently broke the Energy-Charts / aWATTar / ENTSO-E fetches. Now:
  - **Spot-Preise → Gebotszone**: the dropdown content switches based on the selected `primary_api`. Energy-Charts shows all 45 EU bidding zones (DE-LU, AT, BE, BG, CH, CZ, DK1/2, EE, ES, FI, FR, GB, GR, HR, HU, IE, IT-CALA/CNOR/CSUD/NORD/SARD/SICI/SUD, LT, LV, ME, MK, NL, NO1/2/3/4/5, PL, PT, RO, RS, SE1/2/3/4, SI, SK); aWATTar shows only DE + AT.
  - **CO₂ → Zone**: the dropdown lists all 38 ENTSO-E bidding zones sourced directly from `services/entsoe._EIC_CODES` so it can't drift apart from the code.
  - Human-readable labels with country names for both lists (e.g. `Deutschland + Luxemburg (DE-LU)`).
  - Existing configured values that aren't in the list (e.g. custom test zones) are preserved as a `(current: X)` option at the top of the dropdown so saving doesn't silently change them.
### Added
- **New module** `services/zones.py` with curated `SPOT_ZONES_ENERGY_CHARTS`, `SPOT_ZONES_AWATTAR` and `get_co2_zones()`.
- **New endpoint** `GET /api/zones` returns all three lists as JSON, with a 1-hour Cache-Control since the data is static.
- **New field type** `select-dyn` in `settings.html` renders a dropdown whose options come from a runtime source (`dynSrc`), letting the API dropdown drive the zone dropdown without a full page reload.

## 16.13.54 - 2026-04-10
### Changed
- **Live values now update on every tab, not just Live.** Previously `/api/state` polling was started when opening the Live tab and **stopped** as soon as you navigated away, so Costs / Solar / Battery / Standby / Sankey / EV / Goals / NILM all showed frozen values until you reloaded the page. The poller is now **persistent** — started once at page load and kept running until a manual freeze.
- **`sea-live` CustomEvent** is dispatched on `window` after every successful `/api/state` fetch (payload: full `{devices: [...]}` state). Any pane can subscribe via `window.addEventListener('sea-live', e => ...)` to patch its own DOM without firing its own fetch. This replaces the need for every tab to own its own polling timer.
- **Per-tab periodic refresh dispatcher** (`TAB_LIVE_REFRESH` map + `_runTabRefresh`). For tabs that display aggregated values which can't be cheaply patched from `/api/state` alone (e.g. Costs summary, Solar production, Battery SoC, Sankey flows, NILM pattern counts), the active pane's `load*()` function is re-invoked at a configurable cadence: Costs/Solar/Standby/EV/Battery 5 s, Sankey 3 s, Goals 10 s, NILM 15 s. Purely historical tabs (Heatmap, Compare, Anomalies, Forecast, Tariff, EV-Log, Weather, Smart Schedule) are deliberately excluded — no live data to refresh there. CO₂ keeps its existing dedicated 1 s live ticker.
- **Silent refresh (no spinner flash)**: a global `_quietRefresh` flag is set by the dispatcher and all 21 `innerHTML = '<p class="loading-msg">…</p>'` spinner sites across the dashboard were wrapped in `if (!_quietRefresh)` so the periodic auto-refresh no longer causes a visible "Loading…" flash every few seconds. Manual user-triggered loads still show the spinner normally.
- **Freeze button** (Live tab) now pauses both the Live grid updates **and** the cross-tab live refresh (both code paths check the same `frozen` flag). Unfreeze resumes everything.

### Fixed
- **Live grid doesn't flash blank** when navigating back to the Live tab. The latest `/api/state` response is cached in `_liveLatest`; opening the Live tab re-renders from the cache immediately while the next scheduled poll refreshes it. Previously the grid rebuilt from an empty state on every tab switch.

## 16.13.53 - 2026-04-10
### Fixed
- **SSL auto-renew actually works now.** The config fields `live_web_ssl_auto_renew` / `live_web_ssl_renew_days` existed in `UiConfig` and were exposed in Settings, but **no code ever read them** – the self-signed cert was generated once and kept forever, expired or not. Now [ssl_utils.ensure_ssl_cert()](src/shelly_analyzer/web/ssl_utils.py) inspects the existing cert on every start: if fewer than `renew_days` days remain (or it's already expired), the old pair is backed up to `server.{crt,key}.bak.<timestamp>` and a fresh 10-year self-signed cert is generated in place. Custom certs are not regenerated (user-managed) but the app now **logs a warning** when the custom cert is near expiry and an **error** when it's already expired.
- **`datetime.utcnow()` deprecation** replaced with `datetime.now(timezone.utc)` in cert generation (silenced DeprecationWarning on Python 3.12+, required for 3.14+).
- **Dead code removed**: the old `_ensure_ssl_cert` copy in `services/webdash.py` (pre-Flask era) is gone; the legacy `LiveWebDashboard` class now delegates to the new `ssl_utils` module too.

### Added
- **Full SSL status + regenerate UI** in Settings → Grundeinstellungen → SSL-Zertifikat (new dedicated custom section):
  - Shows current mode (auto/custom/off), whether HTTPS is actually active, cert subject/issuer, self-signed vs CA-signed badge, validity period, days-remaining badge (green/amber/red), SHA-256 fingerprint, and a "will renew on next start" warning when applicable.
  - Auto-loaded on Settings page render; manual "Refresh status" button.
  - "Regenerate now" button force-creates a fresh self-signed cert (with backup of the old pair). Disabled in custom mode.
- **New blueprint** `web/blueprints/ssl.py` with 2 endpoints:
  - `GET /api/ssl/status` – full cert metadata + effective mode + auto-renew flags + `will_renew` prediction.
  - `POST /api/ssl/regenerate` – force a new self-signed cert (auto mode only).
- **`inspect_cert()` with openssl CLI fallback**: when the `cryptography` library is not installed (it isn't listed as a runtime dependency), `inspect_cert` now shells out to `openssl x509` to parse subject/issuer/dates/fingerprint. Without this, the whole status UI would show blanks on fresh installs.
- **27 new i18n keys** under `settings.ssl.*` (DE/EN/ES) covering the new UI strings and renewal messages.

### Changed
- **Web-Server settings section** cleaned up: the 5 SSL-related fields (mode/cert/key/auto_renew/renew_days) were moved out of the generic field list into the new dedicated SSL custom section, so the Web-Server section now only contains port, token and widget config.

## 16.13.52 - 2026-04-10
### Fixed
- **Costs tab "Heute" now matches Live tab per-device values.** Two root causes, both fixed:
  1. **Live tab used the wrong price**: the feed loop cached `unit_price_gross()` (base price) once at startup, ignoring the tariff schedule and any price change in Settings. Now it resolves the effective price per day via `effective_pricing_for_date(day).unit_price_gross()`, so hot-reloaded config and scheduled tariff changes are honored immediately.
  2. **Costs tab was missing the live delta**: the Costs tab summary read only from the computed DataFrame cache (synced hours), while the Live tab additionally trapezoid-integrated incoming poll samples since the last synced hour — so the Live per-device value was always a bit higher. The Costs tab now mirrors the Live tab by reading `base_kwh + live_kwh` from `BackgroundServiceManager._today_state` and folding the delta into the today/week/month/year ranges (both kWh and €). Summary aggregates inherit the correction automatically since they sum per-device values.
- **Dispatcher ↔ background wiring**: `ActionDispatcher._bg` is now set in `__main__.py` so the costs action can access `bg._today_state` for the live delta.

## 16.13.51 - 2026-04-10
### Added
- **Full update management in the web UI** (Settings → Erweitert → Updates):
  - **Status panel** shows current installed version, latest GitHub release and whether an update is available (auto-loaded on page render)
  - **Version picker** – "Letzte 10 Versionen laden" fetches the last 10 GitHub releases with per-row badges (`installiert` / `neuer` / `älter`) and an Install / Rollback button for each one
  - **Rollback** to any earlier version is now possible directly from the browser – no terminal or desktop app required
  - **Install flow**: Backend downloads the platform-specific ZIP asset, extracts to a staging directory, spawns `updater_helper.py` fully detached, then exits the running app so files can be replaced and the app is restarted via `start.command`/`start.sh`/`start.bat`
- **New blueprint** `web/blueprints/updates.py` with 3 endpoints:
  - `GET /api/updates/status` – current + latest release (uses existing `services/updater.check_latest_release`)
  - `GET /api/updates/releases?limit=10` – last N releases with tag/asset URL/is_current/is_newer/is_older flags
  - `POST /api/updates/install` – body `{tag, asset_url}` → download + stage + spawn helper + exit
- **27 new i18n keys** under `settings.updates.*` (DE/EN/ES) for the new UI strings
### Changed
- **Updates section moved** from group "Integrationen" (with just 3 config fields) to group "Erweitert" between "Demo-Modus" and "Über", and converted to a custom section that combines the config fields with the new version picker

## 16.13.50 - 2026-04-07
### Fixed
- **Heatmap monthly chart labels too wide** – values above bars now show short format (no decimals for values >= 10, one decimal otherwise) instead of full `hmFmtVal` with 3 decimal places and unit suffix
### Added
- **i18n translations for Weather, Heatmap, Goals tabs** – added ~50 new translation keys (DE/EN/ES) for all new UI strings from recent updates: weather feels-like/pressure/correlation/comfort zones/best-worst days, heatmap stats/monthly/weekday/legend, goals level/streak/badges/charts/rankings. Other languages (FR/PT/IT/PL/CS/RU) fall back to English via `_mk_lang()`.

## 16.13.49 - 2026-04-07
### Changed
- **Heatmap tab significantly enhanced** with new visualizations and statistics:
  - **8 summary metric cards** – total, daily average, days with data, peak hour, weekday avg, weekend avg, peak day (with date), best day (with date)
  - **Color legend** under calendar with gradient preview and max value label
  - **EUR unit option** – new unit selector for cost-based heatmap (green→purple gradient)
  - **Monthly breakdown bar chart** – 12 bars colored by intensity with value labels
  - **Weekday pattern bar chart** – 7 bars (blue=weekday, orange=weekend) with legend
  - **Year label** in calendar title for clarity
  - **API enhanced** – `/api/heatmap` now returns `summary` object with total, avg_daily, days_with_data, peak_day, min_day, peak_hour, weekday/weekend averages, monthly totals, and per-weekday averages

## 16.13.48 - 2026-04-07
### Changed
- **Weather tab completely redesigned** with rich visualizations:
  - **Weather hero card** – large temperature display with description and "feels like"
  - **6 metric cards** – temperature, humidity, wind, clouds, pressure (hPa), feels-like
  - **Correlation banner** – color-coded interpretation icon (heating/cooling/neutral) with data point count
  - **6 correlation metrics** – Pearson r, HDD, CDD, total kWh, kWh/HDD, kWh/CDD
  - **Temperature zone breakdown** – avg consumption for cold (<10°C), mild (10-20°C), warm (>20°C)
  - **Humidity correlation** – separate Pearson r for humidity vs consumption
  - **Comfort zone bar chart** – horizontal bars showing avg kWh/h per temperature bucket (8 ranges)
  - **Scatter + Timeline side-by-side** – two-column layout on desktop
  - **Daily temperature range chart** – min/max range lines with colored dots + kWh bars overlay
  - **Best/Worst energy days** – top 3 lowest and highest consumption days with weather context
  - **API enhanced** – returns `daily` aggregates, `humidity_corr`, `comfort_zones`, `feels_like_c`, `pressure_hpa`, `description`, temperature zone averages

- **Goals tab completely redesigned** with gamification system:
  - **Level & XP hero** – large level display with XP bar, rank title (Bronze→Master), background fill
  - **Streak visualization** – fire emojis (up to 10), current + best streak display
  - **Enhanced goal cards** – weekly + monthly with large numbers, achievement icons, remaining/saved text
  - **4 statistics metrics** – daily average, daily target, days under target, savings in EUR
  - **30-day daily chart** – bar chart with green (under target) / red (over target) bars and dashed target line
  - **Weekly trend chart** – 8-week bar chart with target markers on each bar
  - **Best/Worst days ranking** – top 10 best and top 5 worst days with percentage of target
  - **Rich badge grid** – responsive auto-fill grid with icon, name, description, progress bar, percentage
  - **XP system** – 10 XP per streak day, 50 per badge, 100 for weekly goal, 200 for monthly goal, 5 per day under target
  - **API enhanced** – returns `daily_history`, `weekly_history`, `level`, `xp`, `savings_eur`, `best_days`, `worst_days`

## 16.13.47 - 2026-04-07
### Changed
- **Feature-gated tabs** – tabs like Solar, Battery, EV, EV Log, Schedule, Tariff, Weather, CO2, Anomalies, Forecast, Advisor, Goals, and Tenants are now hidden from the navigation when their corresponding feature is not enabled in Settings. `/api/config` now returns a `features` map with enabled flags. If the user navigates to a disabled tab (e.g. via saved state), the app falls back to the Live tab.

## 16.13.46 - 2026-04-07
### Changed
- **Compare tab completely redesigned** with rich visualizations:
  - **4 overview metrics** – A total, B total, delta with color + icon, daily average comparison
  - **Visual total comparison** – horizontal A vs B bars with percentage fill and values
  - **Delta indicator** – centered large icon + percentage + absolute difference
  - **Daily average chart** – side-by-side bar comparison
  - **Timeline chart** – grouped bars with legend (blue=A, orange=B)
  - **Cumulative line chart** – running total of A vs B as overlaid lines with end labels
  - **API enhanced** – returns `label_a/b`, `name_a/b`, `days_a/b`, `avg_a/b` for richer UI

## 16.13.45 - 2026-04-07
### Changed
- **Costs tab significantly enhanced** with new visualizations and statistics:
  - **Cost donut chart** – per-device monthly cost breakdown with legend
  - **Cost ranking bar chart** – devices sorted by monthly cost
  - **Period comparison chart** – grouped bars for today/week/month/year with kWh bars and EUR labels
  - **Per-device comparison bars** – horizontal progress bars showing each device's monthly share with kWh, EUR, and percentage
  - **Projection card** – 4 metric cards: monthly projection, yearly projection, vs. last month delta, daily average cost
  - **API `summary` object** – `/api/costs` now returns aggregated summary with today/week/month/year/last_month kWh+EUR and projection

## 16.13.44 - 2026-04-07
### Added
- **Tariff schedule editor in Settings** – new list field in "Preise & Tarif" to add/edit/delete tariff periods (start date + electricity price + base fee). Hint text explains that historical data keeps the old price.

### Fixed
- **Costs tab now uses date-based pricing** – when tariff periods are configured, the Costs tab calculates costs per day using the effective price on that date (via `effective_pricing_for_date()`). Previously all historical ranges used today's price, resulting in wrong costs for periods before a price change. Only applies to fixed tariff mode; dynamic/spot pricing is unaffected.

## 16.13.43 - 2026-04-07
### Changed
- **Daily and monthly reports completely rewritten** with much richer content:
  - **Daily report**: Per-device kWh + cost + peak hour + peak W, total with comparison to day before, peak consumption hour, night standby estimate (W + annual kWh), CO2 estimate, monthly projection, and ASCII 24h bar chart
  - **Monthly report**: Ranked device list with medals, per-device share %, comparison to previous month (kWh + cost delta), daily average, best/worst day, CO2 + tree-days, year projection
  - **All in German** for better readability

### Added
- **Telegram chart photos** – daily and monthly summaries now include a matplotlib-generated PNG chart sent via `sendPhoto`:
  - Daily: stacked hourly bar chart + per-device totals with cost labels
  - Monthly: daily totals bar chart with average line + device pie chart
  - Dark theme matching the app's dark mode
- **Email PDF attachments** – email summaries now include a PDF report (reportlab) with summary text + embedded chart image, plus the chart PNG as separate attachment. Footer with copyright.
- **`_telegram_send_photo()`** – new method for sending images via Telegram Bot API
- **`_generate_summary_chart()`** – matplotlib chart generation for daily/monthly (stacked bars, pie charts, dark theme)
- **`_generate_summary_pdf()`** – reportlab PDF generation with text + chart embedding
- **Telegram long message support** – messages > 4000 chars are automatically split into chunks

## 16.13.42 - 2026-04-06
### Changed
- **Forecast tab completely redesigned** with rich visualizations:
  - **Overview metrics** – daily average, trend with color-coded arrow, next month + next year kWh and cost
  - **Trend analysis card** – large trend indicator with percentage, history summary (total kWh, average W), days of data used
  - **Cost projection bar chart** – month vs. year cost comparison
  - **Main chart with confidence band** – history bars (blue) + forecast bars (red) with shaded upper/lower confidence interval, dashed divider line, legend
  - **Weekday profile** – Mon–Sun relative factors with color coding (green = below average, red = above), threshold line at 1.0
  - **Hourly profile** – 00–23h with same color coding, hint text explaining the factor
  - **Two-column layouts** – trend + cost side by side, weekday + hourly side by side
  - **German weekday names** – localized via t() calls

## 16.13.41 - 2026-04-06
### Changed
- **Anomaly tab completely redesigned** with rich statistics and visualizations:
  - **Overview metrics** – total events, types detected, devices affected, max/avg sigma deviation
  - **Type donut chart** – visual breakdown by anomaly type (unusual daily, night consumption, peak time) with colored legend
  - **Device breakdown** – per-device event count with progress bars, type chips, and color-coded categories
  - **Sigma distribution chart** – bar chart showing event distribution across sigma buckets (2-3σ, 3-4σ, etc.)
  - **Rich event timeline** – each event with type icon, color-coded dot, device name, value (kWh/W), sigma bar indicator, timestamp, and description
  - **Empty state** – friendly message with checkmark when no anomalies detected
  - **API extended** – returns `total_count`, `type_counts`, `device_counts`, `max_sigma`, `avg_sigma`, `model`, `sigma_threshold`

## 16.13.40 - 2026-04-06
### Changed
- **CO2 tab significantly enhanced** with new analytics and visualizations:
  - **CO2 analytics card** – average, minimum (with hour), maximum (with hour) intensity
  - **Trend indicator** – compares last 6h vs previous 6h average, shows rising/falling/stable with percentage
  - **Green score card** – renewable energy percentage as animated ring chart, A–E rating scale based on current intensity
  - **Fuel mix donut chart** – visual breakdown of generation sources with legend (replaces simple stacked bar)
  - **Fuel detail table** – scrollable table with color dots per fuel type, MW, %, and lifecycle CO2 factor
  - **Two-column layout** – analytics + score side by side, fuel donut + detail side by side

## 16.13.39 - 2026-04-06
### Changed
- **All tabs now use 80% width on desktop** – previously only NILM and Standby had the wider layout (80%), all other tabs were limited to 66%. Now consistent across all tabs.

## 16.13.38 - 2026-04-06
### Fixed
- **Standby device cards now fill full width** – device grid adapts columns to device count (2 devices = 2 columns, 3 = 3, etc.) instead of fixed 3-column grid leaving empty space. Standby pane uses 80% width on desktop (like NILM). Mobile stays single column.

## 16.13.37 - 2026-04-06
### Changed
- **Standby tab completely redesigned** with rich statistics and per-device detail:
  - **4 overview metric cards** – annual cost, annual kWh, average base load, risk overview (high/medium/low counts)
  - **Cost donut chart** – per-device standby cost breakdown with legend
  - **Cost ranking bar chart** – devices sorted by annual standby cost, color-coded by risk
  - **Per-device detail cards** – each with: base load W, night median W, standby time %, annual kWh and cost, standby share %, standby-vs-active progress bar, and individual 24h power profile mini chart with standby threshold line
  - **24h comparison chart** – all devices overlaid as line charts with color legend, shared Y axis
  - **Savings potential section** – actionable tips per device with estimated annual savings
  - **Empty state** – friendly message with progress hint when no data available
- **API extended** – `/api/standby` now returns `night_median_w`, `standby_pct`, `total_kwh` per device

## 16.13.36 - 2026-04-06
### Fixed
- **Settings page failed to load** – typographic quotation marks (`„"`) in a JavaScript string hint caused rendering issues on some browsers. Replaced with plain text.

## 16.13.35 - 2026-04-06
### Added
- **Tariff type selector in "Preise & Tarif" settings** – prominent "Tarif-Modell" dropdown (Fester Tarif / Dynamischer Tarif) directly in the pricing section so users don't have to navigate to the Spot-Preise section to switch. Selecting "Dynamisch" automatically enables `spot_price.enabled`. Spot-Preise section now shows hints that tariff type is configured in Preise & Tarif.

## 16.13.34 - 2026-04-06
### Fixed
- **Standby tab always showed 0** – the standby analysis relied exclusively on the `hourly_energy` DB table (populated by sync). If no sync had run or the DB was empty, every device returned `None` and the tab was blank. Now falls back to the computed DataFrames (CSV-based, same source as Costs/Plots) via new `analyze_standby_from_df()` function. Computes base load (10th percentile), night median, annual standby kWh/cost, risk level, and 24h hourly profile from whatever data is available.

## 16.13.33 - 2026-04-06
### Fixed
- **Live tab today kWh now matches Costs/Plots tabs** – Live tab was using the DB hourly table as baseline for today's kWh, while Costs and Plots used the computed DataFrame (CSV-based). Now Live reads from the same computed cache as Costs, so both show identical values. Falls back to DB hourly if computed data is unavailable.
- **Costs summary cards still excluded 1-phase devices** – the summary section (top metric cards) still had the old `phases >= 3` filter from before v16.13.26; only the per-device detail section was fixed. Now both sections include all non-switch devices.

## 16.13.32 - 2026-04-06
### Fixed
- **Navigation bar centered on desktop** – bottom nav uses `justify-content: center` on viewports ≥ 900px so tabs sit in the middle of the screen. Mobile remains horizontally scrollable as before.

## 16.13.31 - 2026-04-06
### Changed
- **License changed from MIT to proprietary** – software remains free to use, but copyright belongs to Robert Manuwald. Modification, redistribution, and sublicensing require written permission. Updated LICENSE, pyproject.toml, README.md, and version badge now shows `© Robert Manuwald`.

## 16.13.30 - 2026-04-06
### Fixed
- **Version badge shown twice in Plots tab** – the `/plots` page is embedded as an iframe inside the dashboard, both had the `_inject_version_badge` overlay, resulting in duplicate version text. Removed badge injection from the plots page.

## 16.13.29 - 2026-04-06
### Added
- **Dedicated NILM statistics tab** – new "NILM" tab (brain icon) with rich, colorful statistics for Non-Intrusive Load Monitoring:
  - **Overview metric cards** – pattern count, transitions detected, devices monitored, appliance categories
  - **Top 10 detected patterns** – each with icon, power centroid (W), event count, percentage share, standard deviation, peak hour, mini power-profile sparkline canvas, and color-coded power bar
  - **Hourly activity heatmap** – bar chart showing transition frequency by hour of day with blue→red gradient
  - **Category donut chart** – visual breakdown of detected appliance categories (kitchen, laundry, cooling, heating, etc.)
  - **Per-device breakdown** – cluster count, total events, and top matched appliances per monitored device
  - **Recent transitions timeline** – last 30 power transitions with timestamp, device, power before/after, and on/off indicator
  - **Appliance signature database** – expandable reference of all 25 built-in appliance signatures with power ranges and pattern types
  - **Learning progress** – when < 10 transitions detected, shows progress bar and status
- **`/api/nilm_detail` endpoint** – returns rich NILM data: clusters with std_w/typical_hour, raw transitions with timestamps, hourly distribution, per-device stats, category breakdown, and appliance signature reference
- **Responsive layout** – pattern grid scales from 1→2→3 columns, two-column layout for categories + devices on desktop, full-width on mobile
- **Full i18n** – ~40 new translation keys (DE/EN/ES) for all NILM tab strings; appliance names and category labels translated; other languages fall back to English

### Removed
- **NILM badge from header bar** – replaced by the dedicated NILM tab

## 16.13.28 - 2026-04-06
### Fixed
- **Daily summary fired on every restart** – `_summary_last_daily` initialized as empty string, so `"" != "2026-04-06"` was always true and the summary sent immediately on startup. Now initializes to today's date, and restores the last-sent date from the persisted config field `telegram_daily_summary_last_sent` / `telegram_monthly_summary_last_sent`.
- **Summary dates now persisted to config.json** – survive restarts without re-sending.
- **Summary only sent when at least one channel is enabled** – skips building the summary entirely if none of Telegram/Email/Webhook summaries are enabled.

### Changed
- **Daily summary much more informative** – per-device kWh + cost, comparison vs. day before (📈/📉/➡️ with % delta), monthly projection based on this month's average, sorted output.
- **Monthly summary improved** – per-device breakdown sorted by consumption, comparison vs. previous month, daily average calculation.

## 16.13.27 - 2026-04-06
### Fixed
- **Alert rules never triggered Telegram/Email/Webhook** – root cause: the `BackgroundServiceManager` kept its own copy of `AppConfig` from startup. When alert rules were created/updated via the Settings or Alerts API, the new config was written to `state.cfg` and `state.reload_config()` was called, but the background manager's `self.cfg` was never updated. Result: `self.cfg.alerts` was always the empty list from startup. Fix: `reload_config()` now propagates the config to `state._bg.cfg` so alert rules, Telegram credentials, and all notification settings are immediately visible to the background feed loop.
- Added debug + info logging to alert evaluation and Telegram sending for diagnostics.

## 16.13.26 - 2026-04-06
### Fixed
- **Costs tab showed no data for 1-phase devices** – the costs action filtered for `phases >= 3` only, excluding all single-phase Shelly devices. Now includes all non-switch devices regardless of phase count.
- **Computed device cache never refreshed** – the lazy-loaded cache was populated on first access and never invalidated (except on config reload). If the first request arrived before the initial sync completed, the cache stayed empty forever. Now auto-refreshes every 2 minutes.

### Added
- **Telegram alert notifications** – alert rules with `action_telegram=true` now send detailed messages via Telegram Bot API when thresholds are breached. Supports all metrics (W, V, A, VAR, cos φ, Hz, A_N) with per-phase granularity, configurable duration and cooldown.
- **Email alert notifications** – alert rules with `action_email=true` send SMTP emails with subject line and detailed body. Supports TLS/STARTTLS, multiple recipients, and file attachments.
- **Webhook alert notifications** – alert rules with `action_webhook=true` POST JSON payloads to the configured webhook URL with device, metric, value, and threshold data. Supports custom HTTP headers.
- **Scheduled daily summaries** – sends per-device kWh + cost breakdown for the previous day via Telegram, email, and/or webhook at the configured time (`telegram_daily_summary_time`).
- **Scheduled monthly summaries** – sends per-device kWh + cost breakdown for the previous month (on the 1st–2nd of each month) via all configured channels.

## 16.13.25 - 2026-04-05
### Changed
- **README rewritten for web-only architecture** – removed the "Desktop App" screenshots section (17 images) and all desktop-app wording. The app is now described as a cross-platform **web application** with a browser UI. "Setup Wizard" section points to the new `/setup` web wizard. Removed references to `config.json`, matplotlib plots, treeviews, and other desktop-only concepts.
- **Deleted 17 desktop screenshot files** from `docs/screenshots/` (`desktop_*.png`). Web, Plots and iOS Widget screenshots kept.

## 16.13.24 - 2026-04-05
### Added
- **First-run setup wizard (Web)** – the old desktop onboarding flow returns as a web page at **`/setup`**. 5 steps:
  1. Welcome
  2. Devices: mDNS scan + manual IP add, with inline "added" list
  3. Pricing: electricity price, base fee, VAT toggle
  4. Spot prices (optional): enable + bidding zone (DE-LU, AT, CH, FR, NL, BE)
  5. Done → link to dashboard
- **Auto-redirect from `/` to `/setup`** when no devices are configured. Append `?skip_wizard=1` to bypass.
- **"🪄 Einrichtungs-Assistent" button** in Settings → Devices to re-enter the wizard any time.

## 16.13.23 - 2026-04-05
### Fixed
- **Device auto-detection on Add-by-IP and Probe didn't work** – `probe_device()` returns a `DiscoveredDevice` dataclass (attributes: `gen`, `model`, `kind`, `component_id`, `phases`, `supports_emdata`) and raises `ValueError` when the host is not a Shelly. Both blueprint endpoints treated it as a dict and called `.get()` on it, so detection always silently fell through to "host.replace('.', '_')" as key and defaulted `kind=em`, `phases=3`. Now:
  - `/api/devices/probe` converts the dataclass to a JSON dict (`gen`, `model`, `kind`, `phases`, `supports_emdata`, `component_id`).
  - `POST /api/devices` correctly reads the dataclass attributes, picks up the real `kind`, `gen`, `model`, `phases`, `component_id` (→ `em_id`) and `supports_emdata`.

## 16.13.22 - 2026-04-05
### Changed
- **Settings → Devices: full editor per device** (matching the old desktop tkinter form):
  - Editable inline fields: **Name**, **Host / IP**, **EM-ID**, **Type** (em / switch / unknown), **Generation** (auto / 1 / 2 / 3), **Phases** (1 / 2 / 3), **Model**, **supports_emdata** toggle.
  - **💾 Save** button per card writes directly via `PUT /api/devices/<key>`.
  - **🔌 Probe** button per card tests connectivity via `/api/devices/probe`.
  - **🔌 Alle prüfen** button probes every configured device.
  - Online/offline indicator shown explicitly in each card.

## 16.13.21 - 2026-04-05
### Fixed
- **New devices invisible in Live until first sample arrives** – `/api/state` only returned devices that were already present in the live-state snapshot, so a freshly added device (via IP) stayed invisible in the Live tab until the very first successful poll landed in the store (or indefinitely if the device was unreachable). `/api/state` now also returns configured devices that have no snapshot yet, with zeroed values and `pending:true`. The device card becomes visible immediately; real values fill in as soon as the poller receives the first sample.

## 16.13.20 - 2026-04-05
### Fixed
- **Newly added devices stayed "offline" (grey dot) until app restart** – adding or removing a device through the Settings UI updated the config but did **not** restart the live poller, so the new device never appeared in the live-state snapshot. `/api/devices` (POST / PUT / DELETE) now calls `BackgroundServiceManager.reload(new_cfg)` after the config save, which restarts the live poller with the new device list. A device added via IP goes green within one poll interval (≈ 1 s).

## 16.13.19 - 2026-04-05
### Fixed
- **mDNS scan: "discover_shelly_mdns() got an unexpected keyword argument 'timeout'"** – the blueprint passed `timeout=` while the service function expects `timeout_seconds=`. Also: the blueprint treated the returned `MdnsShelly` dataclass like a dict and called `.get()` on it. Fixed both: now using `timeout_seconds=` and attribute access (`getattr(r, "host", "")` etc.). "Already added" now compares by host IP against the configured device hosts.

## 16.13.18 - 2026-04-05
### Changed
- **Settings: list editors replace JSON textareas** – TOU periods, PV-Surplus consumers, Tariff Compare entries and Tenants are now edited via proper per-item cards with labelled input fields, add/delete buttons and a device dropdown where applicable. No JSON knowledge required.
  - Each list item is a card with an auto-laying-out grid of real inputs (text, number, select, checkbox, select-device, comma-separated list).
  - **➕ Hinzufügen** button appends a new item pre-filled with sensible defaults; **✕** removes an item; changes are saved with the rest of the section.
  - Works responsively: the item grid collapses to one column on mobile.

## 16.13.17 - 2026-04-05
### Changed
- **Settings: all config now editable via UI; no more references to config.json**:
  - Removed all "edit via config.json" hints from TOU, PV-Surplus, Tariff Compare, Billing and Tenant sections.
  - Added a **JSON editor** field type for list-typed settings: TOU periods, PV-Surplus consumers, custom tariff lists, tenant list. Uses a monospace textarea with placeholder examples, parsed back into real arrays on save with a clear error toast if JSON is invalid.
  - **Billing** section now includes multi-line `address` textareas for both issuer and customer, plus customer `email` and `vat_id`.

## 16.13.16 - 2026-04-05
### Changed
- **Settings tab: layout overhauled**
  - **Checkbox fields as toggle pills**: label + checkbox now sit inside a tinted, rounded row with a hover effect. Clicking anywhere on the row toggles the checkbox.
  - **Consistent field heights**: every grid cell has `min-height:58px` so the two-column grid no longer looks staggered.
  - **Mobile sidebar**: the left tree view becomes a horizontal scroll strip (sticky under the header) instead of a wrapped pill block eating half the screen. Active tab uses an underline instead of a left border.
  - **Alarm rules**: the four notification checkboxes (Telegram / Webhook / E-Mail / Popup+Beep) now use the new toggle style, consistent with the rest of the boolean fields.

## 16.13.15 - 2026-04-05
### Fixed
- **Plots tab Hz: historical values = 0** – old DB rows had `freq_hz = 0` (or NULL) because earlier sync runs did not populate the field. 0-values are now treated as `NaN` and appear as gaps in the plot instead of a 0-line. Grid frequency is never 0, so this filter is physically correct.

## 16.13.14 - 2026-04-05
### Fixed
- **Plots tab Hz: "Length of values (0) does not match length of index (1441)"** – `_wva_series()` initialised `y = pd.Series(dtype=float)` (length 0) when the frequency column was missing, which clashed with the index assignment `pd.Series(y.to_numpy(), index=ts, ...)`. It now uses `y = [NaN] * len(df)`, plus a defensive length-check at the end that re-shapes `y` to `len(ts)` if any branch leaves it short. Also added `avg_freq_hz` as a fallback column alias for DataFrames coming from monthly aggregates.

## 16.13.13 - 2026-04-05
### Added
- **Plots tab: "Hz" available as metric** – new "Hz" option in the metric dropdown between A and VAR. The DB has stored `freq_hz` since v6.x, so historical values are available from the start of recording. Backend handler `_wva_series` already understood HZ/FREQ/FREQUENCY, only the frontend dropdown entry was missing.

## 16.13.12 - 2026-04-05
### Fixed
- **Live tab: sparklines reset after tab switch** – two causes:
  1. `/api/history` did not include `hz` at all → the Hz sparkline had no server history to fall back on.
  2. `loadHistory()` only ran on the first page load (`_historyLoaded` flag); on returning to the Live tab the server buffer was not refreshed. After >60 s away, all client-side buffer entries were filtered out by `liveWindowSec`, so the plot started again with a single point.
- **Fixes**:
  - `/api/history` now returns `hz`.
  - `stopLive()` resets `_historyLoaded=false`, so `startLive()` re-fetches server history on return.
  - `loadHistory()` merge now dedupes by timestamp and sorts chronologically (instead of blindly prepending), which also prevents duplicates on repeated refreshes.
  - Redraw block in `loadHistory()` now also updates `sp-in-*` (neutral current) and `sp-hz-*` (frequency) sparklines.

## 16.13.11 - 2026-04-05
### Fixed
- **I_N fallback did not take effect because the wrong endpoint was patched** – v16.13.10 added `_compute_i_n()` to `services/webdash.py` only, but the active Flask app serves `/api/state` and `/api/history` via the `web/blueprints/api_state.py` blueprint. The `i_n` returned from there was still the raw (often 0) measured value. `_compute_i_n()` is now also present in the blueprint and is used by both endpoints. The function additionally detects active phases by voltage **or** current (some Shelly models report only one phase voltage but all phase currents).

## 16.13.10 - 2026-04-05
### Added
- **Neutral-line current fallback: compute from phase currents** – if the device does not report a real I_N (no neutral CT attached), I_N is now estimated:
  - 3-phase: `|I_N| = √(I₁² + I₂² + I₃² − I₁·I₂ − I₂·I₃ − I₁·I₃)` (assuming 120° phase offsets)
  - 2-phase: `|I_N| = |I₁ − I₂|` (split-phase)
  - 1-phase: 0
  - A balanced load yields 0 A; an unbalanced load yields the magnitude of the neutral-conductor current. Applied to both `/api/live_state` and `/api/history`, so sparkline, detail chart and device card show meaningful values even without an N clamp.

## 16.13.9 - 2026-04-05
### Fixed
- **Live tab: clicking the Hz sparkline opened the I_N neutral-current detail chart** – the click handler and detail-chart renderer did not handle `metric='hz'`; the `else` branch fell through to "neutral" and also plotted the phase currents on top, which looked "weirdly shifted". Now there is a dedicated `hz` case with the correct title "Frequency (Hz)", a cyan line (#06b6d4) and a single series without phases.

## 16.13.8 - 2026-04-05
### Added
- **Live tab: frequency sparkline (Hz) under neutral current** – new mini-timeseries per device card, shows the grid frequency (around 50 Hz) with relative scaling so deviations (49.9 / 50.1) become visible. Colour: cyan (#06b6d4).

## 16.13.7 - 2026-04-05
### Changed
- **Costs tab: forecast tile now shows the dyn./fixed difference** – like the Today/Week/Month tiles, the forecast tile in the dynamic-tariff section now shows the arrow ↑/↓ with the €-difference vs. the fixed tariff (green if cheaper, red if more expensive).

## 16.13.6 - 2026-04-05
### Changed
- **Schedule tab: complete rewrite – now shows date, context and a clear action**:
  - **Duration picker** (1h/2h/3h/4h/6h/8h) – buttons to switch the block length
  - **Top-3 cheapest time windows** in the next 24 h (instead of just one), non-overlapping, with 🥇🥈🥉 ranking
  - **Date + weekday** ("Today · Monday" / "Tomorrow · Tuesday" / "Tuesday, 07.04.2026") instead of bare time
  - **Context tiles**: avg. 24 h spot, fixed tariff, cheapest hour, most expensive hour
  - **Savings vs. fixed tariff** (not just vs. 24 h average): green/red ct/kWh delta
  - **Example calculation per block**: "For 2 kWh of load (e.g. washing machine): −X ct vs. fixed tariff"
  - **Top action hint**: "Start washing machine / dishwasher / dryer / EV / heat pump during one of these windows"
  - **Prices including grid fees, electricity tax, KWK/§19/offshore surcharges, supplier margin and VAT** from the spot-price settings (previously raw price only)
- Backend `/api/smart_schedule?duration=H` now returns `blocks[]`, `avg_24h_ct`, `cheapest_hour_ct`, `most_expensive_hour_ct`, `fixed_ct`, `zone`.

## 16.13.5 - 2026-04-05
### Fixed
- **Plots tab: hour labels shifted by 2 h (UTC instead of local time)** – kWh bars and W/V/A time-series showed hours in UTC. During a sync at 21:00 local (Europe/Berlin DST = UTC+2) the most recently filled hour was labelled "18:00" instead of "20:00". Fixed in `_stats_series()` and `_wva_series()`: UTC timestamps read from the DB are now converted to Europe/Berlin before hour / day / week labels are generated. `_label_to_ts_range()` interprets labels as local time consistently, so the CO₂ and price lookups per bucket query the correct DB time ranges.

## 16.13.4 - 2026-04-05
### Changed
- **iOS widget: CO₂ chart shows full 24 h + current value robustly** – the `/api/widget` query for `co2_chart` now covers the last 24 h (previously -12h/+12h, which left half the window empty since CO₂ has no forecasts). `co2_current` now uses the **most recent available value** from those 24 h (instead of just the current hour), so the latest figure still shows even if a fetch went missing.
- **CO₂ chart label in the widget shows the current value** – the label above the mini bar chart now reads, for example, "CO₂ g/kWh · 24h · 187" instead of just "CO₂ g/kWh".

## 16.13.3 - 2026-04-05
### Changed
- **Plots tab always static (no zoom)** – the Plots tab now uses the simple mobile plots everywhere, without zoom/pan/scroll-zoom, regardless of viewport width. `isMobileView()` inside the Plots page always returns `true`, i.e. `fixedrange`, `dragmode: false`, `displayModeBar: false` and `doubleClick: false` for every Plotly chart.

## 16.13.2 - 2026-04-05
### Changed
- **Initial sync on app start** – regardless of whether auto-sync is enabled, `sync_all()` runs once in the background 3 s after server start, so the first dashboard load has fresh data in the DB. If auto-sync is enabled the periodic cycle still runs afterwards.
- **Plots tab refreshes on tab switch** – when switching to the Plots tab, the iframe Plotly view is always redrawn (via `__scheduleApplyPlots()` on the iframe window). So after the initial sync you automatically see the fresh data when switching to the Plots tab.

## 16.13.1 - 2026-04-05
### Fixed
- **Tenant billing: VAT double-counted** – the `/api/tenants/bill` endpoint passed gross prices to the service, and the service added 19 % VAT on top. Net prices are now used; VAT is applied once at the end against the subtotal. Also affects the `base fee` line: the base fee was passed in gross and then increased by 19 % again.

### Added
- **Tenant billing: tariff picker per bill** – new "Tariff" dropdown next to From/To with options *Auto (settings)* / *Fixed* / *Dynamic*. "Auto" uses the mode stored in `spot_price.tariff_type`; "Dynamic" computes a volume-weighted average spot price from the `spot_prices` DB table (including grid fees, electricity tax, KWK, §19, offshore, supplier margin from the `spot_price` config).
- **Tenant summary row shows tariff mode + effective price + base-fee info**: e.g. "⚡ Dynamic tariff · 24.87 ct/kWh net · base fee: 107.15 €/year net · VAT 19 %".
- **Base-fee rows show `–`** instead of "0.0" / "0.0000" for the kWh / price columns (only the amount is meaningful).

## 16.13.0 - 2026-04-05
### Changed
- **Plots tab remembers last settings** – every control change (view, metric, phases, time range, devices, filters) is persisted in `localStorage['sea_plots_qp']` and restored on the next page load. Works both in the dashboard Plots tab (iframe) and on a direct `/plots` call.
- **First visit shows kWh bars for the last 24 h** – new default view instead of timeseries/W/1h: `view=kwh` / `mode=hours` / `len=24 hours`. Shows hourly energy use plus CO₂ / price bars for the last 24 hours.

## 16.12.5 - 2026-04-05
### Changed
- **Kosten-Kachel-Label "Prognose (Monat)" → "Prognose"** – das (Monat) Suffix umbrach in der schmalen 4-Spalten-Gitteransicht auf zwei Zeilen und machte die Kachel höher als die anderen. Monat ist aus dem Kontext klar (vierte Spalte nach Heute/Woche/Monat). Gilt für alle Sprachen: Prognose / Forecast / Pronóstico / Prévision / Previsão / Previsione / Prognoza / Předpověď / Прогноз.

## 16.12.4 - 2026-04-05
### Fixed
- **Kosten-Kacheln: Werte auf gleiche Höhe** – Metric-Cards in den "Heute/Woche/Monat/Prognose" Reihen hatten unterschiedliche Höhen, weil manche Karten eine Sub-Zeile (z. B. "-1.55 €", "8.260 kWh") hatten und manche nicht (z. B. Dyn.-Tarif-Prognose). `metricCardHtml()` rendert jetzt **immer** ein `.metric-sub` div (mit `&nbsp;` Platzhalter bei leerem Sub), damit alle Kacheln identische 3-Zeilen-Struktur haben und die €-Werte horizontal auf gleicher Höhe stehen.

## 16.12.3 - 2026-04-05
### Added
- **Settings-Seite: Übersetzungen für alle 9 Sprachen** – Section-Titel, Gruppen-Überschriften, Buttons (Speichern/Test/Scan/…), Toast-Messages und Page-Title jetzt in **DE, EN, ES, FR, PT, IT, PL, CS, RU** mit nativen Übersetzungen (statt englischem Fallback). 59 UI-Strings × 7 neue Sprachen = 413 neue Übersetzungseinträge.
- Die 200 einzelnen **Feld-Labels** (settings.field.*) bleiben in nicht-DE/EN-Sprachen auf Englisch — für Detail-Settings ist das üblich.

## 16.12.2 - 2026-04-05
### Changed
- **i18n Pass 3: Settings field labels** – alle **200 Feld-Labels** in der Settings-Seite laufen jetzt durch i18n mit DE + EN. Betrifft jede Einstellung in jeder Sektion: Anzeige, Web-Server, Preise & Tarif, Auto-Sync, Telegram, E-Mail, Webhook, Anomalien, MQTT, InfluxDB, Prometheus, API, Updates, Solar, Batterie, PV-Überschuss, Spot-Preise, CO₂, Wetter, Prognose, Smart Schedule, EV Charging, KI-Berater, Gamification, Rechnung, Mieter, Multi-Location, Download, Demo.
- i18n-Keys folgen dem Schema `settings.field.<config_path>` (z. B. `settings.field.pricing.electricity_price_eur_per_kwh` → "Electricity price €/kWh"). renderField() nutzt `T("settings.field."+f.key, f.label)` mit automatischem DE-Fallback.

## 16.12.1 - 2026-04-05
### Changed
- **i18n Pass 2: Settings-Seite** – Seitentitel, Sidebar-Gruppen (Grundeinstellungen / Benachrichtigungen / Integrationen / Energie / Features / Erweitert), **alle 34 Section-Titel** (Geräte, Anzeige, Web-Server, Preise & Tarif, Telegram, E-Mail, MQTT, InfluxDB, Solar, Batterie, Spot-Preise, CO₂, Wetter, etc.) sowie die häufigsten Buttons (Speichern, Test) + Toast-Messages (Gespeichert, Fehler, Gerät hinzugefügt/entfernt, Regel erstellt/gelöscht) + Health-Check Status laufen jetzt durch i18n mit DE + EN Fallback. Field-Labels der einzelnen Settings-Felder bleiben vorerst deutsch (~200 Strings, Pass 3).
- **Neue /api/i18n Endpoint** – liefert den aktiven Sprach-Map mit `?prefix=` Filter. Wird vom Settings-Template beim Laden abgerufen, damit Client-seitig `T(key, fallback_de)` funktioniert.

## 16.12.0 - 2026-04-05
### Changed
- **i18n-Audit Pass 1: Plots & Sync Tab** – alle kürzlich hinzugefügten deutsch-hartcodierten Strings jetzt über das i18n-System (`t('web.xxx', {vars})`) mit DE + EN Übersetzungen. Betrifft:
  - **Plots Tab**: CO₂-/Strompreis-Titel (inkl. Ampel-Schwellen), Zusatzkosten/MwSt-Info, Fixpreis-Info, Trace-Namen ("Dynamisch"/"Fixpreis"), "I_N (Neutralleiter)"
  - **Sync Tab**: alle Buttons (Inkrement-Sync / Vollständiger Sync / Heute / Woche / Monat / Status), Labels (Auto-Scroll, HTTP-Logs, Log), Status-Nachrichten ("Lade Status…", "Starte Sync…", "Sync läuft…", "Netzwerkfehler…")
- **t() Helper in Dashboard + Plots JS**: unterstützt jetzt `{var}` Interpolation (`t('key', {mode:'day', job:42})` → "Sync läuft (mode=day, job=42) …").
- **Noch hartcodiert (Pass 2 folgt):** Settings-Seite (`/settings`) ist weiterhin komplett deutsch (~80 Labels/Section-Titel), sowie Export- und Control-Tab-Details. Fallback: fehlende Keys in anderen Sprachen zeigen Englisch.

## 16.11.6 - 2026-04-05
### Fixed
- **Dashboard Quick-Language-Switcher triggerte kein HTML-Re-Render** – der Sprach-Selector im Live-Settings-Modal rief `/api/run` mit `action:set_language` auf. Der Handler speicherte zwar die Sprache nach `config.json`, aber rief `state.reload_config()` **nicht** auf – das gecachte HTML blieb in der alten Sprache, so dass die Seite nach `window.location.reload()` wieder deutsch/alt aussah. Genau der Bug, der "springt zurück" auslöste. Jetzt ruft `set_language` vollständig `state.reload_config(new_cfg)` + `dispatcher.reload(new_cfg, lang=…)` auf.
- Debug-Log für Sprachwechsel in `/api/settings PUT` hinzugefügt, damit sich der Round-Trip im Server-Log verifizieren lässt.

## 16.11.5 - 2026-04-05
### Fixed
- **Settings: Dropdown springt nach Auswahl zurück** – nach "Speichern" wurde der Client-`cfg` Cache nicht aktualisiert; beim nächsten Re-Render (z. B. von einem anderen Tab) zeigte das Select wieder den alten Wert. Jetzt holt `saveSection()` direkt nach PUT die frischen Settings vom Server, schreibt sie in `cfg` und zeichnet die betroffene Section neu. Damit ist sichtbar verifiziert, dass der Server den Wert tatsächlich persistiert hat.
- **no-cache Header auf /settings + /api/settings** – stellt sicher, dass Browser und Proxies immer den aktuellen State holen, nicht den vor-Save-Snapshot.

## 16.11.4 - 2026-04-05
### Changed
- **Plots auf Mobile: kein Zoom/Pan mehr** – auf Touch-Geräten mit Viewport ≤760px sind Plotly-Charts jetzt statisch: `fixedrange:true` auf beiden Achsen, `dragmode:false`, keine Mode-Bar, kein Scroll-Zoom, kein Doppelklick. Hover bleibt aktiv. Der Browser kann wieder normal durch den Plots-Tab scrollen ohne dass Pinch/Swipe vom Chart abgefangen werden. Desktop unverändert (voll interaktiv).

### Fixed
- **Sprachwechsel: ActionDispatcher bekam neue Sprache nicht** – `settings.py` rief `dispatcher.reload(new_cfg)` ohne `lang=` auf, dadurch blieben PDF-Exporte und `/api/plots_data` Texte in der alten Sprache. Jetzt wird `state.lang` an den Dispatcher weitergegeben (mit Fallback für ältere Dispatcher-Signaturen).

## 16.11.3 - 2026-04-05
### Fixed
- **Plots-Tab auf Mobile winzig** – die `#pane-plots.active { height: … }` Regel stand nur im Desktop-Media-Query (≥900px), auf dem Handy hatte der Pane keine Höhe → iframe mit `height:100%` kollabierte auf wenige Pixel. Jetzt greift die Höhe auf allen Bildschirmen (`calc(100dvh - 140px)` Mobile, `calc(100vh - 96px)` Desktop) und das `#panes` Padding wird im Plots-Tab auf 0 gesetzt, damit der Iframe die volle Breite bekommt.

## 16.11.2 - 2026-04-05
### Fixed
- **Sprachänderung in Settings wirkte erst nach Server-Neustart** – die HTML-Templates für Dashboard, Plots und Control werden beim Serverstart einmal gerendert und gecached (mit aufgelösten `{t('…')}` Übersetzungen). `reload_config()` aktualisierte `state.lang`, aber nicht die gecachten Bytes. Jetzt werden alle drei HTML-Templates bei jeder Config-Änderung neu gerendert + gzip-komprimiert. Sprachwechsel greift sofort nach Reload.

## 16.11.1 - 2026-04-05
### Added
- **Fixpreis-Vergleichsbalken im Preis-Plot** – zweiter (grauer) Balken pro Bucket zeigt die Kosten beim Fixtarif aus `pricing.electricity_price_eur_per_kwh` (brutto), direkt neben den farbigen Dynamisch-Balken gruppiert. Sofort vergleichbar wie viel man mit/ohne Dynamic-Tariff zahlt.

## 16.11.0 - 2026-04-05
### Added
- **CO₂ & Preis-Balken pro Gerät** – eigene Karte je Gerät für CO₂ (g) und Strompreis (€), je Bucket – parallel zu den kWh-Balken.
- **Spotpreis inkl. Zusatzkosten & MwSt** – Strompreis verwendet jetzt den Endkundenpreis: Spot-Wholesale + Netzentgelte + Stromsteuer + KWK/§19/Offshore-Umlagen + Lieferanten-Marge + 19 % MwSt (aus `spot_price` Config, Komponenten via `total_markup_ct()`). Titel zeigt z. B. "inkl. 13.45 ct/kWh Zusatzkosten + 19 % MwSt".
- **Dark-Mode-Synchronisation** – der Plots-Iframe reagiert jetzt auf Theme-Wechsel im Dashboard (storage-Event Listener auf `sea_theme`) und zeichnet Plotly-Charts mit den neuen Farben neu.

### Changed
- **Balken-Beschriftung entfernt** – CO₂/Preis-Balken haben keine aufgedruckten Werte mehr, nur noch Mouseover-Tooltip (Intensität · Σ Bucket-Summe).

## 16.10.2 - 2026-04-05
### Changed
- **Plots kWh: Ampel-Farben für CO₂ & Preis** – jeder Balken wird nach seiner **Intensität pro kWh** grün/gelb/rot eingefärbt:
  - CO₂: grün < `green_threshold_g_per_kwh` (Default 150 g/kWh), rot ≥ `dirty_threshold_g_per_kwh` (Default 400 g/kWh), gelb dazwischen
  - Preis: grün/gelb/rot nach Perzentilen (33% / 66%) des angezeigten Zeitraums in ct/kWh
  - Hover zeigt Intensität + absolute Summe des Buckets.
- **Duplikate "kWh" in Plot-Titeln entfernt** – Per-Plot-Titel zeigt nur noch den Gerätenamen, nicht mehr "Gerät – kWh" (Meta-Zeile hat bereits "kWh • days").

## 16.10.1 - 2026-04-05
### Fixed
- **Plots kWh: `name 'unit' is not defined`** – v16.10.0 nutzte `unit` im neuen CO₂/Preis-Aggregationsblock, die Variable wird aber erst in `_stats_series` lokal gebildet. Jetzt im `view=kwh` Zweig lokal aus `mode` geparst (inkl. Suffix-Stripping wie `hours:24`).

## 16.10.0 - 2026-04-05
### Added
- **Plots → kWh view: CO₂ & dynamische Preise** – neue Balkendiagramme für CO₂-Emissionen (g pro Bucket) und Strompreis (€ pro Bucket), aggregiert aus `co2_intensity`/`spot_prices` × Summen-kWh aller Geräte pro Bucket. Zeigen nur wenn CO₂/Spot-Price-Module aktiv und Daten vorhanden.

### Changed
- **kWh-Balken pro Gerät getrennt** – je Gerät eigener Plot (statt gruppierter Balken in einem Chart). Erleichtert Lesen bei unterschiedlichen Größenordnungen.
- **X-Achsen-Labels lesbarer** – `tickangle: 'auto'` + `automargin` statt fixem 45°, sodass Plotly abhängig von Bucket-Anzahl automatisch rotiert und nie abgeschnitten wird.

## 16.9.3 - 2026-04-05
### Changed
- **Plots tab polish** – five fixes on the embedded `/plots` page:
  - Double scrollbars removed: only the iframe scrolls, outer pane fills the viewport.
  - Own day/night toggle removed (inherits from dashboard theme toggle).
  - Obsolete link to `/control` removed (Export is its own dashboard tab).
  - Each plot now shows the device name as a title above the chart.
  - Neutral conductor current (I_N) rendered in grey + dashed when viewing per-phase current (A).
- When `/plots` is opened standalone (not embedded), the topbar with home link + theme toggle still shows.

## 16.9.2 - 2026-04-05
### Fixed
- **Plots: "Fetch is aborted" beim Phasen-Umschalten** – jeder Control-Change (Phasen/Metric/Zeitbereich) startete sofort einen neuen `/api/plots_data` Request, ohne den vorigen abzubrechen; bei großen Zeiträumen lief der alte Request in das 12 s Timeout und zeigte die `AbortError` als Nutzer-Fehler. Jetzt: vorherige in-flight Fetch wird sauber ersetzt (`superseded`, nicht als Fehler angezeigt), echtes Timeout auf 60 s erhöht mit deutscher Meldung "Zeitüberschreitung – Zeitbereich verkleinern".

## 16.9.1 - 2026-04-05
### Fixed
- **Settings page stuck in dark mode** – `settings.html` had hard-coded dark CSS variables with no light-mode fallback. Added `:root[data-theme="light"]` override and theme bootstrapping from `sea_theme` localStorage key, so the settings page now follows the same light/dark theme as the dashboard.

## 16.9.0 - 2026-04-05
### Added
- **Plots tab in dashboard** – dedicated tab (📊 Plots) embedding the full-featured `/plots` page: historical time series for W / V / A / VAR / cos φ across all three phases (total or per-phase view) with flexible time ranges (minutes / hours / days) plus the kWh aggregation view (hours / days / weeks / months). Shares the dashboard theme. Lazy-loaded on first activation.

## 16.8.5 - 2026-04-05
### Fixed
- **"Inkrement-Sync" button appeared to do nothing** – `services/sync.py` had **zero** logging, so the Sync tab's log pane stayed empty while sync ran silently in a background thread. Added INFO logs for range, per-chunk progress, and final summary. Also the status panel no longer gets overwritten 50ms later by `refreshSyncStatus()` – now shows "Sync läuft …" until the job actually touches the DB (3s debounce).

## 16.8.4 - 2026-04-05
### Fixed
- **Sync tab "Lade Status…" stuck forever** – `/api/sync/status` called a non-existent `db.get_device_meta()` method and failed silently; the JS swallowed the `ok:false` response. Endpoint now uses `storage.load_meta()` and the UI shows real status text / errors instead of the permanent loading placeholder.

## 16.8.3 - 2026-04-05
### Changed
- **NILM status in header** – "NILM ML: lerne/…" badge moved from inside the Live tab to the top-right header next to the clock, visible on every tab.
- **All tabs centered + 66% width on desktop** – same layout rule as Live now applies to every pane (Costs, Heatmap, Solar, Weather, CO₂, …) on screens ≥900px. Mobile unchanged.

## 16.8.2 - 2026-04-05
### Changed
- **Live view centered + plots fill vertical space (desktop)** – live grid centered horizontally and sparklines now scale with viewport height (`clamp(56px, 11vh, 180px)` / `clamp(40px, 8vh, 130px)`) so plots use the full window height on desktop. Mobile view unchanged.

## 16.8.1 - 2026-04-05
### Changed
- **Live view width on desktop** – `#live-grid` now capped at 66% viewport width on screens ≥900px so device cards/sparklines don't stretch edge-to-edge on wide monitors. Mobile view unchanged (full width).

## 16.8.0 - 2026-04-05
### Fixed
- **CO₂ & spot-price fetchers never started in Flask app** – `Co2FetchService` (ENTSO-E) and `SpotPriceFetchService` existed but `BackgroundServiceManager.start_all()` didn't instantiate them. So `/api/co2` / `/api/plots_data` returned empty data for fresh installs. Both are now started on app boot (honours `co2.enabled` + `entso_e_api_token` and `spot_price.enabled`) and triggered immediately so data is available within ~1 min.

### Added
- **Manual refresh endpoints**: `POST /api/co2/refresh`, `POST /api/spot/refresh`, `GET /api/co2/status` – trigger an immediate fetch and check service status (enabled, token, last_error, last_fetch_ts).

## 16.7.3 - 2026-04-05
### Added
- **"Now" marker in spot-price and CO₂ charts** – red dashed vertical line with "jetzt" label marks the current hour in both the 24h Dynamic Price chart (Costs tab) and the CO₂ intensity chart (CO₂ tab).

## 16.7.2 - 2026-04-05
### Fixed
- **NILM forgetting learned state** – transitions were only auto-saved every 10 samples and on shutdown nothing was flushed. Now: flush on every re-cluster (every 5 min), flush on `BackgroundServiceManager.stop_all()`, flush existing learners before replacing on config reload, and register `atexit`/SIGTERM hooks in `__main__` so Ctrl-C persists state.

## 16.7.1 - 2026-04-05
### Fixed
- **Mieter-Abrechnung: "float() argument must be a string or a real number, not 'method'"** – `pricing.vat_rate` is a method on PricingConfig, not an attribute. Wrapped call in try/except with fallback to `vat_rate_percent / 100`. Also switched `base_fee_gross` lookup to `base_fee_eur_per_year`.

## 16.7.0 - 2026-04-05
### Added
- **Mieter tab (Nebenkostenabrechnung)** – new 🏘 Mieter pane:
  - List and edit tenants (name, Wohnung, persons, move-in/out dates, assigned devices)
  - Configure common-area devices (Allgemeinstrom) split per person
  - Compute per-tenant bills for any period with line items (per-device kWh, unit price, amount) + net/VAT/gross totals
- **New API endpoints**:
  - `GET /api/tenants` – list tenants + config
  - `PUT /api/tenants` – upsert entire tenant config
  - `GET /api/tenants/bill?period_start=...&period_end=...` – compute bills via existing `services/tenant.generate_tenant_bills()`

## 16.6.6 - 2026-04-05
### Fixed
- **Blank dashboard (only nav + header visible)** – duplicate `cb` variable declaration (var + const) in `pollSyncLogs()` threw a SyntaxError that aborted the whole inline script. Renamed to `httpCb`. All tabs render again.

## 16.6.5 - 2026-04-05
### Changed
- **Sync/Log tab: HTTP access logs filtered by default** – werkzeug request lines (every poll, every GET) no longer flood the log window. New "HTTP-Logs" checkbox in the Sync pane enables them on demand. New endpoint `POST /api/logs/config` with `{include_http: bool}`.

## 16.6.4 - 2026-04-05
### Changed
- **Version badge moved to top-left** – previously top-right.

## 16.6.3 - 2026-04-05
### Changed
- **Version badge moved to top-right** – was covering the bottom navigation bar; now sits discreetly in the top-right corner of every page.

## 16.6.2 - 2026-04-05
### Changed
- **Reverted mobile hamburger** – bottom navigation stays visible and horizontally scrollable on mobile as before. Hamburger button hidden on all viewports.

## 16.6.1 - 2026-04-05
### Added
- **Version badge on every page** – small `v<X.Y.Z>` badge fixed at bottom-right of Dashboard, Plots, Control and Settings pages so the running version is always visible.

## 16.6.0 - 2026-04-05
### Added
- **NILM (appliance detection) wired into web app** – `TransitionLearner` instantiated per 3-phase EM device on startup, fed from the live sample loop, re-clusters every 5 min. Persisted clusters seeded immediately so the live-view NILM badge no longer stays stuck on "waiting for data". Persisted to `data/runtime/nilm/<device>.json`.
- **Sync tab with live log window** – new 🔄 Sync pane (bottom-nav + hamburger drawer) with buttons for Incremental/Full/Day/Week/Month sync, per-device last-sync status and a streaming log window that tails server logs via `/api/logs` (2 s polling, auto-scroll toggle).
- **In-memory log ring buffer** – web app installs a log handler capturing up to 2 000 records; exposed via `GET /api/logs?since=<ts>&limit=<n>`.

## 16.5.1 - 2026-04-05
### Fixed
- **Live kWh today: include already-synced history** – live accumulator previously only summed energy since app start. Now reads baseline from `hourly_energy` (all kWh of today up to the latest synced hour) and only adds live-integrated samples *after* that point. Refreshes every 10 min to pick up new auto-sync data without double counting.

## 16.5.0 - 2026-04-05
### Fixed
- **Live view per-device kWh/cost stuck at 0** – Feed loop now trapezoid-integrates `power_w.total` samples into kWh per device with automatic midnight reset. Previously tried to read a non-existent cumulative sensor field from `raw`. Cost = kWh × gross unit price.
- **Live view: devices now always stacked vertically** (single column) – removes 2-column layout on wide monitors for easier scanning.
- **Live view: Play/Pause button removed** – live updates now always run, no pause control.
- **Language selector reverting to German after reload** – `set_language` action only returned `{ok:true}` without persisting. Now writes `ui.language` into config.json and updates AppState.
- **Shelly firmware updates: only stable, no beta** – `/api/health/<key>/update` now installs only the stable stage; beta-only updates return a clear error. Health check no longer flags beta-only availability as "update available".

### Added
- **Auto-sync: sub-hour granularity** – new `ui.autosync_interval_minutes` config field (0 = use hours). Editable in the Auto-Sync settings section. Minimum interval: 1 minute when minutes > 0.
- **Mobile hamburger menu** – on screens ≤600px the bottom navigation is replaced by a left-side drawer opened via a ☰ header button. Desktop layout unchanged.
- **CO₂ Erzeugermix sorted by share descending** – largest generators appear first in the stacked bar and the table.

## 16.4.2 - 2026-04-05
### Fixed
- **Firmware-Update: "bad or missing url parameter"** – Update-Endpunkt schickte immer `stage=stable`, auch wenn nur `beta` verfügbar war. Jetzt wird `available_updates` aus `Shelly.GetStatus` gelesen, Stage dynamisch gewählt (stable bevorzugt, sonst beta). Handhabt auch "Already in progress" (Code -106) als Erfolg.

## 16.4.1 - 2026-04-05
### Added
- **Firmware-Update direkt aus Health Check** – Pro Gerät mit verfügbarem Update erscheint ein gelber "⬆ Update starten"-Button. Zusätzlich "⬆ Alle updaten"-Button für Batch-Update aller Shellys mit pending Updates. Unterstützt Gen1 (/ota?update=1) und Gen2+ (RPC Shelly.Update).

## 16.4.0 - 2026-04-05
### Added
- **Alarm-Regeln Editor** (`/api/alerts` CRUD) – List, Create, Update, Delete AlertRule entries. Each rule with device_key, metric, operator, threshold, duration, cooldown, actions (telegram/webhook/email/popup/beep), message. New "Alarm-Regeln" section in settings with inline editor for each rule.
- **Health Check** (`/api/health`) – Ping all Shellys, show online status, latency, uptime, firmware version, firmware update availability. New "Health Check" section with "Jetzt prüfen" button.
- **`/api/version`** – Returns actual app `__version__` (not stale config.json version).
### Fixed
- **Version in "Über" section** – Was showing stale config.json version (15.0.23). Now fetches real app version from `/api/version`. Config version shown separately.

## 16.3.0 - 2026-04-05
### Added
- **Comprehensive settings UI** – Complete rewrite of `/settings` page covering ALL 30+ config sections (was: only 7 tabs). Organized in 6 groups: Grundeinstellungen, Benachrichtigungen, Integrationen, Energie, Features, Erweitert.
- **Settings link in dashboard header** – New 🔧 button next to ☀ theme toggle links directly to `/settings`. No more hidden settings.
- **Device management UI** – mDNS discovery button, IP-probe add, delete devices, online status indicators.
- **Connection test buttons** – Test MQTT, InfluxDB, Telegram connections directly from the settings UI.

Sections covered (all editable via web browser):
- Grundeinstellungen: Geräte, Anzeige, Web-Server, Preise & Tarif, TOU, Auto-Sync
- Benachrichtigungen: Telegram, E-Mail, Webhook, Anomalien
- Integrationen: MQTT, InfluxDB, Prometheus, REST API, Updates
- Energie: Solar, Batterie, PV-Überschuss, Spot-Preise, CO₂, Wetter, Prognose
- Features: Smart Schedule, EV Charging, Tarifvergleich, KI-Berater, Gamification
- Erweitert: Rechnung, Mieter, Multi-Location, Download/CSV, Demo, Über

## 16.2.2 - 2026-04-05
### Fixed
- **Blank web page** – Dashboard HTML rendered with Unicode escape sequences (e.g. `\u2265` instead of `≥`) because the extracted HTML template files were saved with JSON-escaped unicode. Reverted to importing `_HTML_TEMPLATE`, `_PLOTS_TEMPLATE`, `_CONTROL_TEMPLATE` directly from `services/webdash.py` (where strings are native UTF-8). Removed broken template files.

## 16.2.1 - 2026-04-05
### Fixed
- **Background services startup** – `MultiLivePoller` was called with wrong signature (missing `download_cfg`, wrong `devices` format). Fixed to pass `DeviceConfig` list and `DownloadConfig`.
- **LiveSample field mapping** – `_feed_loop` now correctly reads `power_w['total']`, `voltage_v['a']`, `current_a['a']` etc. (LiveSample uses Dict fields per phase, not flat attributes).
- **MQTT/InfluxDB/Scheduler signatures** – `MqttPublisher(config=...)`, `InfluxDBExporter(cfg=..., storage=...)`, `LocalScheduler(get_config=..., get_http=...)` — corrected to match actual constructors.
- **Port fallback** – If configured port is in use, auto-try next 19 ports (same behavior as old webdash.py). No more "Address already in use" crash.

## 16.2.0 - 2026-04-05
### Removed
- **Deleted entire `ui/` directory** – 27,896 lines of tkinter desktop code removed (27 files). The app is now 100% web-only.
### Added
- **Token-based authentication** – If `ui.live_web_token` is set in config, all pages/APIs require authentication. Login page at `/login`. Public endpoints: `/api/widget`, `/widget.js`, `/metrics`. Token can be passed via query param `?t=`, header `X-API-Key`, or session cookie.
### Changed
- **Launch scripts updated** – `start.sh`, `start.bat`, `start.command` no longer check for tkinter. They now start the Flask web server directly. Support `--port`, `--no-ssl`, `--debug` flags via pass-through.
- **action_dispatch.py** – Import path changed from `ui._shared` to `web.utils` (no tkinter dependency).

## 16.1.0 - 2026-04-05
### Added
- **Settings API** – `GET/PUT /api/settings` for full config CRUD, with secret masking and partial update support. Test endpoints for Telegram, MQTT, and InfluxDB connections.
- **Device Management API** – `GET/POST/PUT/DELETE /api/devices`, `POST /api/devices/discover` (mDNS scan), `POST /api/devices/probe` (IP probe), `POST /api/devices/<key>/firmware` (OTA update).
- **Sync & Data API** – `POST /api/sync` (trigger sync), `GET /api/sync/status`, `GET /api/data/stats` (DB size, row counts), `POST /api/data/cleanup` (retention).
- **Schedule API** – `GET/POST/DELETE /api/schedules` for device schedule CRUD.
- **Settings web page** – `/settings` route serving the settings management UI.
- **Total: 62 routes** (was 41 in v16.0.0).

## 16.0.0 - 2026-04-04
### Changed
- **BREAKING: Migrated from tkinter desktop app to Flask web-only** – The entire application is now a Flask web server. No more desktop GUI. All 19 feature panes (Live, Costs, Heatmap, Solar, Weather, Compare, CO2, Anomalies, Forecast, Standby, Sankey, EV Chargers, Export, Smart Schedule, EV Log, Tariff, Battery, Advisor, Goals) are served via the web dashboard.
- **New `web/` package replaces `ui/` and `services/webdash.py`** – Clean Flask blueprint architecture: `dashboard`, `api_state`, `api_data`, `api_actions`, `static_assets`, `metrics`. ~28,500 lines of desktop UI code removed.
- **Background services run alongside Flask** – `BackgroundServiceManager` starts live polling, scheduler, MQTT, InfluxDB export, and auto-sync in daemon threads.
- **Action dispatch extracted to standalone module** – `web/action_dispatch.py` handles all web actions (sync, export, switch control, widget data, costs, etc.) without any tkinter dependency.
- **Entry point now boots Flask** – `shelly-analyzer` CLI starts the Flask server. New flags: `--config`, `--host`, `--port`, `--no-ssl`, `--debug`.
### Added
- **Flask + Waitress dependencies** – Added `flask>=3.0` and `waitress>=3.0` for cross-platform web serving.
### Removed
- **pywebview dependency** – No longer needed (was for desktop webview).
- **matplotlib moved to optional** – Only needed for Telegram chart PNGs. Web uses Plotly.js. Install via `pip install shelly-energy-analyzer[charts]`.

## 15.0.23 - 2026-04-04
### Fixed
- **Startup crash: 'AppConfig' has no attribute 'web'** – Prometheus hint label used `self.cfg.web.port` but `web` config doesn't exist. Fixed with safe `getattr` chain.

## 15.0.22 - 2026-04-04
### Added
- **Desktop: InfluxDB & Prometheus settings UI** – New settings sections for InfluxDB export (URL, token, org, bucket, version, interval) and Prometheus endpoint. InfluxDB exporter starts/stops automatically on settings save.
- **Web: language selector populated** – Language dropdown in web settings now shows all 9 languages (was empty). Current language pre-selected on page load.
### Fixed
- **Web: /metrics Prometheus endpoint** – Fixed broken import (was `metrics.render`, now correctly calls `generate_metrics` from `prometheus_export.py`).

## 15.0.21 - 2026-04-04
### Added
- **i18n: ~940 new translations for ES/FR/PT** – Spanish now has 1328/1329 keys (near-complete), French and Portuguese 1284/1329. All remaining gaps fall back to English. Covers forecast, standby, weather, Sankey, MQTT, solar amortization, tenant billing, smart scheduling, EV log, tariff, battery, advisor, goals, and web dashboard sections.

## 15.0.20 - 2026-04-04
### Changed
- **Desktop: remove refresh buttons from new tabs** – Tariff, Battery, Advisor, and Goals tabs no longer have manual "Aktualisieren" buttons. Data refreshes automatically on tab switch via `_on_tab_changed()`.

## 15.0.19 - 2026-04-04
### Fixed
- **Cross-platform: 7 compatibility fixes for Windows/Linux**
  1. **i18n: 11 missing EN translation keys** – Added missing keys (telegram detail, web CO₂ labels). All 9 languages now have complete fallback chains (FR/PT/IT/PL/CS/RU inherit from EN via `_mk_lang`; ES falls back to EN at runtime).
  2. **Tab bar hiding: platform-aware offset** – `place(y=-30)` macOS hack replaced with platform-specific offsets (macOS: 30px, Windows: 26px, Linux: 32px).
  3. **SSL certificate generation: cross-platform** – Added `cryptography` library as primary method (pure Python, works everywhere). Falls back to `openssl` CLI only if library unavailable. CN extraction also uses `cryptography` first.
  4. **Emoji in desktop UI: auto-strip on unsupported platforms** – New `_strip_emoji()` function detects platform emoji support. Desktop `self.t()` automatically strips emoji on Linux and older Windows. macOS and Win10+ retain emoji.
  5. **Tariff tab: light/dark mode card colors** – Current tariff highlight uses `#fff3e0` (warm) on light theme, `#2a2000` on dark. Chart uses theme-aware colors via `_apply_plot_theme()`.
  6. **Hardcoded grays (#888888)** – Reviewed; these are equally readable on both dark and light backgrounds (muted gray). No change needed.
  7. **Network defaults: localhost → 127.0.0.1** – MQTT broker, InfluxDB URL, and Ollama URL defaults changed from `localhost` to `127.0.0.1` for reliable resolution on all platforms.

## 15.0.18 - 2026-04-03
### Fixed
- **Desktop tariff comparison: replaced invisible Treeview with card layout** – macOS Aqua dark mode makes ttk.Treeview rows invisible (both `ttk.Style` and `tag_configure` are ignored). Replaced Treeview entirely with `tk.Label`/`tk.Frame` card layout using explicit `fg`/`bg` colors. Each tariff is a bordered card showing name, annual cost, provider details, and savings indicator. Current tariff highlighted with orange border.
### Added
- **Tariff comparison: consumption summary line** – Shows data period (days), total consumption (kWh), and annualized estimate above the tariff cards.

## 15.0.15 - 2026-04-03
### Fixed
- **Web dashboard: new panes outside #panes container (root cause)** – An extra `</div>` after the export pane closed the `#panes` container prematurely. The 6 new panes ended up as children of `#app` instead of `#panes`, placing them below the scroll area. Removed the stray `</div>`. Verified via Playwright that `pane-battery.parentElement.id` is now `panes` (was `app`).

## 15.0.14 - 2026-04-03
### Fixed
- **Web dashboard: CSS fixes for content alignment** – Changed `#panes` from `flex: 1` to `flex: 1 1 0%` with `min-height: 0`. Without `min-height: 0`, the flex child's implicit min-height prevented the scroll container from sizing correctly, causing short panes to float in the middle. Reverted the `min-height: calc(100vh - 180px)` on `.pane.active` which made the problem worse.
- **Goals badges: uneven grid alignment** – Changed badge grid from `auto-fill, minmax(64px, 1fr)` to fixed `repeat(5, 1fr)`. Badge names now use `text-overflow: ellipsis` and `white-space: nowrap` so long names like "Energiesparer" don't push other badges aside. Reduced emoji size to 20px and text to 8px for uniform appearance.

## 15.0.13 - 2026-04-03
### Fixed
- **Web dashboard: pane content pushed to bottom** – Root cause found via Playwright DOM inspection: `.pane.active` with short content caused the `#panes` flex container to collapse, and `padding-bottom: 120px` pushed the content to the very bottom. Fix: added `min-height: calc(100vh - 180px)` to `.pane.active` so every pane fills the visible area and content starts at the top. This affects ALL panes, not just the new ones.

## 15.0.12 - 2026-04-03
### Fixed
- **Web dashboard: complete rebuild of new tabs** – Removed all old pane HTML and JS. Rebuilt from scratch following the exact pattern of the working Costs/Forecast/Standby tabs:
  - Each pane is `<div id="pane-xxx" class="pane"><div id="xxx-content"><p class="loading-msg">Lade…</p></div></div>` (single content container)
  - Each JS function uses `async function loadXxx()` → `renderXxx(data, el)` pattern
  - All content rendered via `el.innerHTML = html` into one container
  - Uses `metricCardHtml()`, `.card`, `.card-title`, `.metric-grid`, `.card-grid` CSS classes
  - Loading placeholder shown while fetching, error message on failure

## 15.0.10 - 2026-04-03
### Fixed
- **Web dashboard: scroll to top on tab switch**

## 15.0.9 - 2026-04-03
### Fixed
- **Web dashboard: content starts at top** – Removed extra padding and headers from new panes for compact mobile layout.

## 15.0.8 - 2026-04-03
### Fixed
- **Web dashboard: responsive scaling** – Redesigned all 6 new web panes for mobile:
  - Panes have proper `padding:12px` and section titles matching existing tabs
  - Tariff comparison: replaced 7-column table with mobile-friendly card layout (name, price, savings per row)
  - EV log: reduced table to 5 columns (removed redundant end time/peak), smaller font size (12px)
  - Battery: smaller metric cards (18px values instead of 28px), German mode labels
  - Goals: badges use CSS Grid `auto-fill` instead of fixed 80px widths
  - All metric values scaled down from 24-28px to 18px for mobile readability
  - Added template variable titles (i18n) for each pane header

## 15.0.7 - 2026-04-03
### Fixed
- **Web dashboard: panes inside container** – Moved 6 new pane divs inside `#panes` container.

## 15.0.6 - 2026-04-03
### Fixed
- **Web dashboard: new tabs JS bugs** – (1) IIFE wrapper removed. (2) Undefined `qs()` calls removed.

## 15.0.5 - 2026-04-03
### Fixed
- **Web dashboard: new tabs empty** – Action handlers for the 6 new features were inserted *after* the `raise ValueError("Unknown action")` line in `_web_action_dispatch`, so they were never reached. Moved all handlers *before* the raise. Removed duplicate handlers.

## 15.0.3 - 2026-04-03
### Fixed
- **Native tab row hidden** – The built-in ttk.Notebook tab row was still visible on macOS despite the Tabless style. Now clipped off-screen via `place(y=-30)` so only the custom scrollable button bar is visible.

## 15.0.2 - 2026-04-03
### Fixed
- **Scrollable tab bar** – Replaced the built-in ttk.Notebook tab row (which truncates labels on small screens) with a custom horizontally-scrollable button row. Every tab label is always fully readable regardless of window size. Mousewheel scrolls the tab bar. Active tab is visually highlighted.
- **New tabs fill window width** – All 6 new tabs (Smart Plan, EV Log, Tariff, Battery, Advisor, Goals) now stretch their content to fill the full window width instead of being stuck at a narrow default.

## 15.0.0 - 2026-04-03
### Added
- **Smart Scheduling** – New tab that finds the cheapest time block from spot market prices for running large appliances (washer, dryer, dishwasher). Configurable duration (0.5–12h), shows average price and savings vs. daily average. Optional auto-scheduling via Shelly RPC.
- **PV Surplus Control** – Automatic relay switching based on solar excess power. State machine with configurable thresholds (on/off), debounce timer, and priority-ordered consumer list. When surplus exceeds threshold, switches on consumers (boiler, wallbox); switches off when surplus drops.
- **EV Charging Log** – Automatic detection of electric vehicle charging sessions from wallbox power patterns. Logs each session with start/end time, energy (kWh), peak power, duration, and cost. Monthly summary with total sessions, kWh, and cost.
- **Tariff Comparison** – Compare actual consumption costs across 8 pre-defined German electricity tariffs (Stadtwerke, Tibber, 1Komma5°, Ostrom, E.ON, Vattenfall, EnBW, HT/NT). Simulates fixed, time-of-use, and dynamic spot tariffs. Shows annual savings potential.
- **Battery Storage Monitoring** – Track battery state of charge (SOC), charge/discharge cycles, round-trip efficiency, and power flow. SOC timeline chart, cycle detection, and optimal charging time recommendations based on spot prices.
- **InfluxDB Export** – Push energy metrics to InfluxDB v1.x or v2.x via HTTP line protocol. Configurable push interval, measurement name, and authentication. Supports all device metrics (power, voltage, current, energy).
- **Prometheus Metrics** – Expose `/metrics` endpoint in Prometheus text exposition format. Gauges for power (W), voltage (V), current (A), frequency (Hz) per device and phase. Ready for Grafana dashboards.
- **REST API v1** – Formalized API with `/api/v1/devices`, `/api/v1/devices/{key}/samples`, `/api/v1/devices/{key}/hourly`, `/api/v1/costs`, `/api/v1/spot_prices`, `/api/v1/co2`, `/api/v1/status`, and `/api/v1/openapi.json`. Bearer token authentication, CORS headers, rate limiting.
- **AI Energy Advisor** – Personalized energy-saving tips from rule-based analysis of standby consumption, spot price spreads, consumption trends, and weather data. Optional LLM enrichment via Ollama (local), OpenAI, or Anthropic API for natural language summaries.
- **Gamification** – Weekly and monthly consumption goals with auto-calculated targets (90% of previous period). 10 badges (Energy Saver, Standby Killer, Solar Champion, 7/30-day Streak, Night Saver, Peak Avoider, and more). Streak tracking with progress visualization.
- **Multi-Location Support** – Manage multiple sites (home, office, vacation home) with separate device sets and optional separate databases. Location switcher in desktop UI and web dashboard. Aggregate view across all locations.
- **Desktop Dark/Light Mode** – Theme toggle in Settings (Auto/Light/Dark). Affects all matplotlib plots, treeviews, and UI elements. Auto mode detects macOS system appearance.
- **Web Language Selector** – Language switcher in web dashboard settings modal. Supports all 9 languages (DE, EN, ES, FR, PT, IT, PL, CS, RU).

### Changed
- **Version bump to 15.0.0** – Major release with 12 new features.
- **6 new desktop tabs** – Smart Plan, E-Auto, Tariff Compare, Battery, AI Advisor, Goals.
- **6 new web dashboard panes** – Matching web UI for all new features.
- **4 new database tables** – `ev_charging_sessions`, `battery_state`, `badges`, `goals`.
- **11 new config sections** – SmartScheduleConfig, PvSurplusConfig, EvChargingConfig, TariffCompareConfig, BatteryConfig, InfluxDBConfig, PrometheusConfig, ApiConfig, AdvisorConfig, GamificationConfig, MultiLocationConfig.
- **~320 new i18n keys** per language across all 9 supported languages.

## 14.3.4 - 2026-04-03
### Fixed
- **Widget power doubled** – Widget API summed power from all devices instead of only the selected widget devices. Now correctly filters by `widget_devices` config.
- **Widget charts full width** – Spot and CO₂ charts now span the full widget width with `applyFittingContentMode` and fixed height constraints, instead of being squeezed into a small right column. Medium widget restructured: metrics left/right at top, charts below.

### Added
- **Widget CO₂ chart** – iOS Scriptable widget now shows live CO₂ grid intensity (g/kWh) with color-coded bars (green/yellow/orange/red based on thresholds). Small widget shows current value, medium widget shows value + mini chart, large widget shows prominent value + full chart with green/dirty threshold lines. Tap-to-refresh detail view also includes CO₂ intensity.

## 14.3.1 - 2026-04-02
### Added
- **Widget tap-to-refresh** – Tapping the iOS widget opens Scriptable with a live detail view: current power, today/month/projection costs, spot price comparison, per-device breakdown, and a "Dashboard öffnen" button that opens Safari to the full web dashboard.

## 14.3.0 - 2026-04-02
### Added
- **SSL certificate monitoring** – Daily background check of custom SSL certificate expiry. Status shown in Settings → Web Dashboard with color-coded indicator:
  - ✅ Green: >30 days remaining (shows exact date + days)
  - 🔶 Orange: ≤30 days remaining
  - ⚠️ Red: ≤7 days remaining
- **SSL auto-renewal** – When enabled, automatically runs `certbot renew` and copies renewed certs when expiry is within configured threshold (default: 30 days). Runs in background thread.
- **Settings UI** – Auto-Renew checkbox + configurable renewal threshold (days) in Web Dashboard section. Persisted in config (`live_web_ssl_auto_renew`, `live_web_ssl_renew_days`).

## 14.2.0 - 2026-04-02
### Added
- **Widget device filter** – New `widget_devices` config field (comma-separated device keys) to choose which Shellys appear in the iOS widget. Empty = all 3-phase devices. Configurable in Settings → Web Dashboard.
- **Widget auto-domain** – `widget_domain` auto-detected from SSL certificate CN (e.g. `energie.example.com`). Baked into the Scriptable script download so no manual parameter needed.
- **Widget auto-refresh** – `refreshAfterDate` set to 5 minutes, so iOS refreshes the widget regularly.
- **Per-device data in widget** – Large widget shows per-device breakdown (name, power W, today kWh, today €). API `/api/widget` now includes `devices` array.
- **Widget settings UI** – Domain and device filter fields in Settings → Web Dashboard with helper text showing available device keys.

## 14.1.2 - 2026-04-02
### Fixed
- **Scriptable widget crash: `dc.setAlpha is not a function`** – Scriptable's DrawContext has no `setAlpha()` method. Fixed by passing alpha directly to `new Color(hex, alpha)` constructor. Future/past bar transparency now works correctly.

## 14.1.1 - 2026-04-02
### Fixed
- **SSL settings not persisted** – `live_web_ssl_mode`, `live_web_ssl_cert`, `live_web_ssl_key` were missing from config loader and saver in `config.py`, causing the fields to be dropped on every save/load cycle. Added to both `load_config()` and `save_config()`.

## 14.1.0 - 2026-04-02
### Added
- **SSL/HTTPS settings** – New HTTPS mode selector in Settings → Web Dashboard:
  - **Auto** (default): Self-signed certificate (existing behavior)
  - **Custom**: Use your own certificate files (Let's Encrypt, etc.) with file browser for cert + key paths
  - **Off**: Plain HTTP for LAN-only use without certificate issues
- Settings are persisted in config (`live_web_ssl_mode`, `live_web_ssl_cert`, `live_web_ssl_key`)

### Fixed
- **Scriptable widget protocol** – Now tries both `https://` and `http://` to match server SSL mode

## 14.0.3 - 2026-04-02
### Fixed
- **Scriptable widget: HTTPS support** – Widget tried `http://` but server uses HTTPS with self-signed certificate. Now tries `https` first, falls back to `http`. Better offline error message with WiFi hint.

## 14.0.2 - 2026-04-02
### Fixed
- **Web dashboard crash on startup** – Local variable `html = _render_template(...)` shadowed `import html` module, causing `html.escape()` to fail with `'str' object has no attribute 'escape'`. Renamed to `_rendered_html`. This broke the Plotly plots page device list and caused connection resets.

## 14.0.1 - 2026-04-02
### Fixed
- **Widget API crash** – `/api/widget` route referenced undefined `qs` variable, causing the web server to drop the connection. Now passes empty dict like other API routes.
- **Widget power reading** – Fixed LiveStateStore snapshot access: use correct `power_total_w` key and list-of-dicts format. Added fallback to computed dataframes when live store is unavailable.

## 14.0.0 - 2026-04-02
### Added
- **iOS Widget (Scriptable)** – Real iOS home screen widget for live energy data. Three sizes supported:
  - **Small**: Current power (W), today's consumption + cost, current spot price with delta
  - **Medium**: All of small + month stats + mini spot price chart with color-coded bars
  - **Large**: Full detail with spot chart, metrics grid (today/month/projection), spot cost comparison
- **`/api/widget` endpoint** – Compact JSON API optimized for widget polling: power, consumption, costs, spot price, mini chart data
- **`/widget.js` route** – Downloadable Scriptable script with baked-in server URL
- **Widget setup in web settings** – Step-by-step install instructions with "Copy Script" and "Download .js" buttons, auto-detected server address as widget parameter

## 13.10.1 - 2026-04-02
### Fixed
- **Web costs tab: current price display** – Removed duplicate ⚡ icon, shortened text to prevent line breaks on narrow screens, added `white-space:nowrap`.
- **App costs tab: current price label invisible** – `tk.Label` now uses theme-aware background color (`_get_theme_colors()`) so it blends into the ttk frame on both light and dark themes. Font size increased to 14pt.

## 13.10.0 - 2026-04-02
### Added
- **Current spot price display** – App and web costs tab now show the current kWh spot price prominently above the 24h chart, with color-coded delta vs. fixed tariff (green = cheaper, red = more expensive).
- **Spot prices in notifications** – Telegram summaries and email PDF reports now include dynamic spot cost totals, average spot price, current price, and per-device spot cost comparison vs. fixed tariff.
- **Web costs tab: color-coded price comparison** – Dynamic tariff difference indicators (↑/↓) in device cards are now color-coded: green when spot is cheaper, red when more expensive.

### Fixed
- **App costs tab: opaque tooltip** – Spot chart hover tooltip is now fully opaque (was 95% transparent) and rendered on top with `zorder=99`, so it properly covers chart bars instead of showing through.

## 13.9.27 - 2026-04-02
### Changed
- **Web costs tab: removed CO2 section** – CO2 data (today/week/month/projected kg) removed from device cost cards. CO2 tracking remains available in the dedicated CO2 tab.

## 13.9.26 - 2026-04-02
### Fixed
- **CO2 tab: timer accumulation** – Refresh timer now cancels the previous one before scheduling, preventing exponentially increasing CPU usage over time.
- **CO2 tab: macOS scroll** – Removed broken local mousewheel binding (delta/120=0 on macOS). Global handler covers it.
- **CO2 tab: local timezone** – Heatmap, intensity chart, and all tables now show local time instead of UTC. German users no longer see times off by 1-2 hours.
- **ENTSO-E: sub-hourly averaging** – PT15M generation/load data (4 points per hour) was summed instead of averaged, inflating MW values up to 4x. Now correctly averages sub-hourly values.
- **Web: phase data update** – Phase values updated in the wrong element because `allKvs[1]` index shifted when reactive power/balance elements were added. Now uses stable `#kv-phases-{key}` ID selector.
- **Web: duplicate `read_file_bytes`** – Removed first (dead) definition, kept second with `.csv` support added.
- **Updates: dead code removed** – Orphaned ZIP download block after `_updates_open_release` that always failed with undefined `zip_path`/`rel.zip_url`, showing misleading "unreachable" status.

## 13.9.25 - 2026-04-02
### Fixed
- **Mousewheel scrolling unified** – Removed 4 redundant per-tab mousewheel bindings (costs, settings main, settings devices, groups) that hijacked the global handler and broke scrolling in other tabs. The single smart global handler at app init now handles all tabs correctly, including macOS small-delta support.
- **Frozen dataclass mutation** – Telegram settings from setup wizard were silently lost because `UiConfig` is frozen. Now uses `dataclasses.replace()` to create a new config properly.
- **self.root.after → self.after** – Fixed 5 occurrences where `self.root.after()` raised `AttributeError` because the class IS the root (inherits from Tk). Telegram/webhook/email test callbacks now schedule correctly on the main thread.
- **Live history export** – `self._live_history` was never initialized, causing live tab PNG/PDF export to silently fail. Now initialized as empty dict.
- **Grid overlap in pricing settings** – CO2 presets button and base-fee-VAT checkbox both occupied row 3 column 2. Moved CO2 presets to row 4.
- **Forecast year formula** – Removed double-counted trend term (`slope * 365 * 182.5`) from annual forecast. `avg_daily` already includes the trend.
- **Web: freeze button handler accumulation** – Each tab switch added another click handler. Now removes old handler before adding.
- **Web: dark mode in Sankey/Traffic charts** – Used wrong detection (`body.classList`) instead of `documentElement.dataset.theme`.
- **Web: theme key mismatch** – Live page used `sea_theme`, other pages used `sea_web_theme`. Now unified to `sea_theme`.
- **Web: CSS `--text` variable** – Chart detail legend referenced undefined `--text`, changed to `--fg`.
- **Web: spot chart listener leak** – mousemove/touchmove handlers accumulated on each redraw. Now cleaned up before re-adding.
- **Web: Control page auth tokens** – `qs()` always returned empty string, breaking authenticated downloads. Now returns `window.location.search`.
- **Plots: device tab binding** – Second `NotebookTabChanged` bind replaced the first. Added `add="+"`.
- **Web plots: column name mismatch** – Timeseries data used hardcoded `df["ts"]` instead of checking for `"timestamp"` column.

### Added
- **Spot price settings: "Standard" button** – Resets all dynamic tariff surcharge fields back to defaults.

## 13.9.23 - 2026-04-01
### Fixed
- **Costs tab: spot chart fully locked** – Disconnected all matplotlib interactive events (scroll, button press/release, key press) on the spot chart canvas so the plot can no longer be panned, zoomed, or scrolled within its frame. Mousewheel and Linux scroll buttons (Button-4/5) forwarded to the outer scroll canvas.

## 13.9.22 - 2026-04-01
### Fixed
- **Costs tab: spot chart no longer scrollable** – Disabled matplotlib's built-in scroll-zoom on the spot price chart. Mousewheel now scrolls the page instead of zooming the plot. Chart axis navigation disabled via `set_navigate(False)`.

## 13.9.21 - 2026-04-01
### Fixed
- **Weather tab: fixed plot widths** – Scatter + timeseries use a GridSpec with dedicated colorbar column (width ratio 1:0.04:1). The colorbar now reuses a fixed `cax` instead of `fig.colorbar(ax=...)` which stole space from the scatter plot on every refresh. Both plots stay equal width permanently.
- **Weather tab: colorbar dark mode** – Colorbar tick labels and axis label now use theme foreground color instead of hardcoded black.
- **Costs tab: spot tooltip dark mode** – Tooltip background and text color adapt to the current theme.

## 13.9.19 - 2026-04-01
### Fixed
- **Web spot chart: dark mode** – Chart now properly detects `data-theme="dark"` instead of wrong `classList.contains('dark')`. Background, grid, labels, and tooltip all adapt to the current theme. Theme toggle triggers immediate chart redraw.
- **Dynamic tariff: lower defaults** – Offshore surcharge updated to 2025 value (0.656 ct, was 0.816). Default supplier margin lowered to 1.50 ct (was 2.50) to better match Tibber/similar providers. Total default markup now ~15.3 ct/kWh (was ~16.4).
- **Traffic sparkline removed** – Removed jittery sparkline canvas. Traffic table rows updated in-place. Columns stretch properly.

## 13.9.15 - 2026-04-01
### Fixed
- **Traffic frame width** – Reduced Treeview column initial widths to minimal values so the tree doesn't force the parent frame wider than the window. Hidden #0 column set to 0 width.

## 13.9.14 - 2026-04-01
### Fixed
- **Traffic table: columns stretch to fill width** – All Treeview columns now use `stretch=True` with proper `minwidth` values, so they distribute evenly across the available frame width.

## 13.9.13 - 2026-04-01
### Fixed
- **Traffic sparkline: no more jitter** – Fixed bar count derived from window width (3px each). Bars are right-aligned to current second, empty seconds filled with zeros. No more changing bar count or layout shifts.

## 13.9.12 - 2026-04-01
### Fixed
- **Traffic sparkline fits window** – Samples aggregated to 1-second buckets, bar count limited to window width (3px min per bar). Only the most recent N seconds shown, all bars equal width.

## 13.9.11 - 2026-04-01
### Improved
- **Traffic chart: compact sparkline bars** – Replaced tall matplotlib plot with a thin 36px tkinter Canvas sparkline. Blue bars = download, orange stacked = upload. Fits neatly below the traffic table.

## 13.9.10 - 2026-04-01
### Changed
- **Network traffic: 0.5s sampling** – Rate history sampled every 500ms (was 3s). Desktop UI updates at 0.5s, web polls at 500ms. Buffer holds 600 samples (~5 min).

## 13.9.9 - 2026-04-01
### Changed
- **Network traffic chart: 5 min window** – Live rate chart now shows last 5 minutes instead of 1 hour for a more responsive view.

## 13.9.8 - 2026-04-01
### Fixed
- **Dyn. Preis tab not detected** – `_active_metric_key()` now recognizes the dynamic price tab so the shared controls correctly apply to it.

### Improved
- **Plots controls centered above tabs** – Dropdown + Letzte N spinbox now sit centered above the metric sub-tabs (kWh/V/A/W/…), not below. Removed header, reload, debug, and date range row.

## 13.9.7 - 2026-04-01
### Improved
- **Plots tab: minimal clean layout** – Removed header label, reload button, debug checkbox, date range row (Von/Bis/Anwenden/Zurücksetzen). Single control bar (dropdown + Letzte N) now sits at the bottom below all tabs. Controls apply instantly on tab switch, dropdown change, spinbox change, focus out, or click away.

## 13.9.6 - 2026-04-01
### Improved
- **Plots tab: single shared control bar** – One dropdown (Alle/Stunden/Tage/Wochen/Monate) + one "Letzte" spinbox above all sub-tabs. Controls apply to whichever metric tab is active. Instant refresh on dropdown change, spinbox increment/decrement, Enter key, focus out, or mouse click away. No per-tab duplicate controls.

## 13.9.5 - 2026-04-01
### Improved
- **Plots tab: unified controls** – All sub-tabs (kWh, V, A, W, VAR, cos φ, Hz, CO₂, Dyn. Preis) now use the same compact control: one dropdown (Alle/Stunden/Tage/Wochen/Monate) + "Letzte" spinbox. No more duplicate dropdowns or Apply buttons – changes apply immediately on selection.
- **Live traffic rate chart** – Desktop and web now show a real-time line chart of download (blue) and upload (orange) rates over the last hour, replacing the static category bar chart.

## 13.9.4 - 2026-04-01
### Added
- **Web Sankey: canvas-based energy flow diagram** – The web dashboard now renders a proper Sankey-style energy flow diagram with bezier flow bands matching the desktop version (Sources → House → Consumers columns, proportional band widths, color-coded flows).
- **Network traffic chart** – Desktop and web both show a small horizontal bar chart visualizing received bytes per category alongside the traffic table.

### Improved
- **Plots tab: dropdowns replace buttons** – All fixed granularity buttons (all/hours/days/weeks/months) in kWh, CO₂, and Dyn. Preis tabs replaced with dropdown selectors. WVA preset buttons (5m/15m/1h/6h/24h/7d/30d) replaced with dropdown. Cleaner, more consistent UI.
- **Network traffic: all categories visible** – Treeview height increased to 8 rows with scrollbar. Added missing "⚡ Spot Prices" category to web traffic display.

## 13.9.3 - 2026-04-01
### Improved
- **Energy flow: proper Sankey bands** – Replaced ugly arrow patches with smooth filled bezier-curve bands (S-shaped ribbons). Each flow is a cubic bezier polygon connecting source to house to consumer with proportional width. Bands stack correctly on the house node edges. No more arrow artifacts.

## 13.9.2 - 2026-04-01
### Improved
- **Energy flow diagram: complete visual overhaul** – Compact three-column layout (Sources → House → Consumers) with no wasted space. Fixed-height node boxes vertically auto-distributed. Thick semi-transparent flow bands with proportional width. Grid=red, PV=orange, devices=distinct color palette. White text on dark backgrounds for readability. Removed broken emoji rendering. Dark mode aware.

## 13.9.1 - 2026-04-01
### Fixed
- **Web costs tab: no data displayed** – Fixed `_spot_cfg` referenced before definition in the costs API handler. Variable is now defined at the top of the handler block.
- **Traffic monitor: missing response bytes** – The monkey-patch now force-reads `resp.content` before measuring, so API response sizes are correctly tracked. Spot price API calls now appear as "⚡ Spot Prices" category.

### Improved
- **Web costs tab: regrouped layout** – Per-device cards now show: spot price 24h chart at top → fixed tariff costs (blue label) → dynamic tariff costs (orange) → CO₂ section. Clearer visual hierarchy.
- **Energy flow diagram: much prettier** – Desktop Sankey completely redesigned with rounded node boxes, shadow effects, proportional flow widths, bezier curve arrows with arrowheads, and percentage labels. Source/consumer labels with white text on colored backgrounds.
- **Weather tab: 7-day rolling window** – Time series chart now shows last 7 days instead of 30, making hourly patterns much clearer.

## 13.9.0 - 2026-04-01
### Added
- **Tariff type selector: Fixed or Dynamic** – New radio button in Settings → Preise & Tarife to choose between fixed price tariff and dynamic spot market tariff as the PRIMARY billing method. When "Dynamic" is selected, ALL cost calculations throughout the entire app use spot market prices (EPEX Spot + surcharges + VAT) instead of the configured fixed price.
- **Dynamic tariff as primary affects everything** – Costs tab, live cost_today, web dashboard costs, standby analysis, tenant billing, forecast projections, solar savings, PDF exports, and invoices all automatically switch to dynamic pricing when selected. The comparison line flips: shows what the fixed tariff would have cost instead.

### Changed
- Central `_get_effective_unit_price()` and `_calc_cost_for_range()` helpers dispatch to the correct pricing method based on tariff type. All downstream UI and service code uses these helpers.
- Invoice generation uses average spot price for the billing period when dynamic tariff is active.

## 13.8.4 - 2026-04-01
### Added
- **Spot price tooltip on hover** – Mouse-over on the 24h spot price chart (desktop + web) shows a detailed tooltip with timestamp, raw spot price (ct/kWh), and total price including surcharges. Web version works with touch as well.
- **Detailed markup breakdown in settings** – The single "16 ct/kWh" markup field is replaced by 7 individually configurable components: Netzentgelte (8.50), Stromsteuer (2.05), Konzessionsabgabe (1.66), KWK-Aufschlag (0.277), §19 StromNEV (0.643), Offshore-Umlage (0.816), Anbieter-Marge (2.50). Live sum display updates as you type. All values are 2025 defaults for Germany. Legacy single-value configs are auto-migrated.
- **Spot price traffic category** – Energy-Charts and aWATTar API calls now appear as "⚡ Spot Prices" in the network traffic monitor instead of "Other".

### Improved
- All spot price calculations now use the sum of breakdown components instead of the legacy single markup value.

## 13.8.3 - 2026-04-01
### Added
- **Costs tab: 24h spot market price chart** – Rolling bar chart showing spot electricity prices with colour-coded bars (green = cheap, red = expensive relative to fixed tariff). Fixed-price reference line and average price display. Available in both desktop (matplotlib) and web dashboard (Canvas).

### Fixed
- **Web dashboard: spot price HTML rendering** – Dynamic tariff comparison in costs tab no longer shows raw HTML tags; now correctly displays plain-text delta values.
- **Dark mode theme switching refreshes all tabs** – Changing the plot theme (day/night/auto) in Settings now immediately refreshes Weather, Forecast, CO₂, Standby, Solar, Sankey, Tenant, Plots, and Costs tabs. Previously only the Live tab was updated.
- **Weather tab: empty scatter plot on repeated refresh** – Fixed twin-axis accumulation that caused the temperature vs. consumption chart to appear empty after multiple refreshes. Old twin axes are now properly cleaned up.
- **Weather tab: colorbar removal error** – Protected against matplotlib colorbar removal failures that could break the scatter plot.

### Improved
- **README.md updated** – Added documentation for dynamic spot prices, 24h price chart, "vs. Dynamic Tariff" comparison, tariff schedule, and theme switching improvements. Version updated to v13.8.3.

## 13.8.2 - 2026-04-01
### Added
- **Plots tab: "Dyn. Preis" sub-tab** – New sub-tab after CO₂ showing a grouped bar chart comparing fixed tariff costs (blue) vs dynamic spot market costs (orange) for the selected device and time range. Supports hourly/daily/weekly/monthly granularity with custom range controls. Displays total costs, delta, and per-bar annotations. Full dark mode support and all 9 languages.

## 13.8.1 - 2026-04-01
### Improved
- **Spot price service: comprehensive sync logging** – Every step of the spot price import is now logged to the Sync tab: config check, oldest measurement detection, existing DB state, gap analysis, per-chunk fetch progress with API source, DB write counts, and error details. The spot price service is also triggered immediately on app startup alongside CO2 data.

## 13.8.0 - 2026-04-01
### Added
- **Dynamic spot market electricity prices** – New feature that imports EPEX Spot day-ahead prices from free public APIs (Energy-Charts with 15-min resolution from Oct 2025, aWATTar hourly fallback). Background service automatically backfills prices from the first measurement timestamp.
- **Costs tab: dynamic tariff comparison** – Every cost card (today/week/month/year) now shows what the same consumption would cost with a dynamic tariff (spot price + configurable markup + VAT). Displayed in orange alongside the fixed tariff cost, both in desktop and web dashboard.
- **Compare tab: fixed vs. dynamic tariff mode** – New "vs. Dynamic Tariff" toggle in the comparison tab lets users directly compare their fixed tariff costs against dynamic spot market prices for any period. Available in both desktop and web dashboard.
- **Spot price settings** – Full configuration UI under Settings: enable/disable, choose API source (Energy-Charts or aWATTar), set bidding zone, configure markup (default 16 ct/kWh net for grid fees, taxes, supplier margin), VAT toggle, fetch interval.
- **New `spot_prices` database table** – Stores fetched spot prices with support for both 15-min and hourly resolution. Efficient hourly join with `hourly_energy` table for cost calculations.
- **i18n: all 9 languages** – Full translation coverage for spot price feature (de, en, es, fr, pt, it, pl, cs, ru).

## 13.7.2 - 2026-04-01
### Fixed
- **Anomaly detection settings now persist across app restarts** – The `_save_settings()` method was reconstructing `AppConfig` without the `anomaly`, `groups`, `demo`, and `schedules` fields, causing them to reset to defaults whenever settings were saved. All existing config fields are now preserved.

## 13.7.1 - 2026-03-31
### Fixed
- **Settings "Save Config" button no longer cut off on small monitors** – Bottom action bar (Save, Reload, Screenshot) is now packed before the notebook widget, ensuring it always stays visible regardless of screen size.
- **Comprehensive i18n audit: ~50 hardcoded strings replaced with translations** – Fixed German-only messagebox titles/messages across Telegram, Webhook, Email, Tenant, CO₂, NILM, and Sync. All user-facing text now uses the translation system (`self.t()`), supporting all 9 configured languages. Web dashboard JS error strings also translated via template placeholders.

## 13.7.0 - 2026-03-31
### Added
- **Dark mode for Solar, Energy Flow (Sankey), and Tenant tabs** – All three tabs now fully respect the plot theme setting. Amortization chart, energy flow diagram, and tenant pie/bar charts all adapt to dark mode with proper backgrounds, text colors, and themed data series.

### Improved
- **Plots tab: better layout scaling** – Chart figures now use larger height (5.0 vs 3.6) at 96 dpi for better window fill. Bottom margins recalculated to prevent X-axis label clipping on various screen sizes. Less wasted black space below charts.

### Fixed
- **Solar tab charts no longer scroll out of view** – Mousewheel scrolling restricted to the content area (same fix as CO₂ tab in v13.5.2).

## 13.6.0 - 2026-03-31
### Improved
- **Dark mode support for all desktop chart tabs** – Weather, CO₂, Standby, and Forecast tabs now fully respect the plot theme setting (auto/day/night). All matplotlib figures get themed backgrounds, axis colors, grid lines, tick labels, and legend frames. Data series use theme-aware colors (brighter in dark mode). New `_get_theme_colors()` helper provides consistent color palettes across all tabs.

## 13.5.5 - 2026-03-31
### Improved
- **Screenshots now capture full scrollable content** – For tabs with scrollable areas (e.g., main settings, CO₂ tab), the screenshot function now automatically scrolls through the content and saves multiple parts (`_part1.png`, `_part2.png`, ...) so nothing is missed. Scrollable canvases are auto-detected in the widget tree.

## 13.5.4 - 2026-03-31
### Improved
- **Screenshots now include plots sub-tabs** – The screenshot function now also iterates through all metric sub-tabs (kWh, V, A, W, VAR, cosφ, Hz, CO₂) and their device sub-tabs within the Plots tab, capturing each combination (e.g. `plots_kWh_Shelly3EM.png`).

## 13.5.3 - 2026-03-31
### Added
- **"Screenshots aller Tabs" button in settings** – Takes a screenshot of every main app tab and every settings sub-tab automatically. Saves numbered PNGs to `screenshots/YYYYMMDD_HHMMSS/` in the project directory. Useful for documentation or bug reports.

## 13.5.2 - 2026-03-31
### Improved
- **CO₂ chart color gradient now includes yellow/orange** – The intensity line chart and heatmap strip now use a 4-stop gradient (green → yellow-green → orange → red) instead of the previous direct green-to-red ramp. Both charts share the same color function for consistency.
### Fixed
- **CO₂ chart no longer scrolls away** – The mousewheel scrolling in the CO₂ tab was globally bound, causing the intensity chart to scroll out of view when using the mouse wheel over it. Now only scrolls when the mouse is over the scrollable content area, not over embedded charts.

## 13.5.1 - 2026-03-31
### Improved
- **Desktop CO₂ intensity chart now colorful like the web version** – The 24h CO₂ intensity line chart in the desktop app now uses the same green→yellow→red color gradient as the web dashboard. Each line segment and fill area is colored based on intensity relative to the green/dirty thresholds, replacing the previous flat blue.

## 13.5.0 - 2026-03-31
### Added
- **Shelly firmware update check & OTA in health check** – The health check now queries each device for available firmware updates. A new "Update" column shows ⬆ with the new version if an update is available, or ✓ if current. Two new buttons: "Update" (selected device) and "Alle updaten" (all devices with pending updates). Supports both Gen2+ (RPC `Shelly.CheckForUpdate` / `Shelly.Update`) and Gen1 (`/ota?update=true`).

## 13.4.0 - 2026-03-31
### Added
- **Tariff schedule – enter future price changes in advance** – New "Tarifzeitplan" section in desktop settings allows adding future electricity prices and base fees with a start date (e.g., "from 2026-10-01: 0.44 €/kWh"). The correct price is automatically used for cost calculations based on the current date. Tariff schedule is shown in the web dashboard costs tab with active/upcoming indicators. All cost consumers (costs tab, forecast, standby, live cards) now use date-aware pricing.

## 13.3.5 - 2026-03-31
### Fixed
- **Standby tab now actually shows data** – The standby analysis failed silently when `avg_power_w` was NULL in the database (common for older data or devices that only log kWh). Now falls back to calculating average power from kWh values (1 kWh/h = 1000W). Also improved sample synthesis to work when only `energy_kwh` is available without `total_power`.

## 13.3.4 - 2026-03-31
### Fixed
- **Desktop weather scatter plot no longer accumulates colorbars** – The hour-of-day colorbar legend was added on every tab refresh without removing the previous one, causing them to stack up. Now properly removed before re-drawing.

## 13.3.3 - 2026-03-31
### Fixed
- **Weather timeline X-axis labels no longer overlap on mobile** – Reduced max labels from 8 to 4 on narrow screens (<400px) and shortened format to just `dd.mm` (without hour suffix) to prevent text overlap on phone browsers.

## 13.3.2 - 2026-03-31
### Fixed
- **Web dashboard surrogate encoding fix (part 2)** – Three more emoji surrogate pairs in the weather card labels (🌡️💧💨) were still using JS-style `\ud83c\udf21` notation which Python cannot encode as UTF-8. Replaced with proper `\U0001fXXX` codepoints.

## 13.3.1 - 2026-03-31
### Fixed
- **Web dashboard startup crash fixed** – Unicode surrogate pairs (`\ud83c\udf19`) in the weather scatter legend could not be encoded as UTF-8, preventing the dashboard from starting. Replaced with proper Unicode codepoints.

## 13.3.0 - 2026-03-31
### Added
- **Weather tab on web dashboard** – New "Wetter" / "Weather" tab between Solar and Vergleich in the web dashboard. Shows current weather cards (temperature, humidity, wind, cloud cover), Pearson r / HDD / CDD correlation metrics, an interactive scatter plot (temperature vs. consumption, colored by hour-of-day), and a dual-axis timeline chart (bars = kWh, line = °C). Data served via new `/api/weather_correlation` endpoint.

### Improved
- **Desktop weather tab charts reworked** – Scatter plot dots now colored by hour-of-day (twilight palette) instead of redundant temperature color. Time series chart now uses proper date labels (dd.mm.) instead of numeric hour indices, and has a clearer title ("Zeitverlauf: Verbrauch & Temperatur").

## 13.2.3 - 2026-03-31
### Fixed
- **NILM ML web status now actually works** – The `/api/nilm_status` endpoint referenced `dashboard._state_store` but the dashboard stores it as `dashboard.store`. This caused the API to always return `cluster_count=0` and `transition_count=0`, keeping the badge permanently stuck on "warte auf Daten…". Also includes the v13.2.2 startup push fix (loaded clusters are pushed to the web store immediately at startup).

## 13.2.1 - 2026-03-30
### Fixed
- **NILM ML now truly persists across restarts** – Three issues fixed: (1) Added `flush()` method that saves immediately regardless of transition count. (2) Auto-save every 10 new transitions to avoid data loss between 5-minute cluster cycles. (3) App close handler (`WM_DELETE_WINDOW`) now flushes all NILM learners to disk before exiting. Previously, transitions collected between the last `cluster()` call and app exit were lost.
- **Mousewheel/trackpad scrolling works everywhere in desktop app** – Added global `<MouseWheel>` event binding that routes scroll events to the scrollable widget under the cursor (TreeView, Listbox, Text, Canvas). Previously, TreeView and Listbox widgets only responded when clicking directly on the scrollbar. Works on macOS, Windows, and Linux.

## 13.2.0 - 2026-03-30
### Added
- **EnBW/SMATRICS as 4th EV data source with REAL-TIME status** – Reverse-engineered the SMATRICS POI bounding-box API used by the EnBW mobility+ map. Returns per-connector real-time status (AVAILABLE/OCCUPIED/OUT_OF_SERVICE) with `last_updated` timestamps. This is the first source with actual live occupancy data.
- **Smart deduplication by detail score** – When multiple sources report the same station, the one with richer data wins (real-time status > static data, more connectors > fewer). EnBW data with live status always takes priority over OCM/BNA/OSM static entries.
- **Power filter** – Filter by minimum charging power (≥11 kW, ≥22 kW, ≥50 kW, ≥150 kW)
- **Plug type filter** – Filter by connector type (Typ 2, CCS, CHAdeMO, Schuko)
- **EnBW stations marked with ⚡** on brick tiles to indicate real-time data availability
- **German connector type names** – OCPI connector codes (IEC_62196_T2, etc.) mapped to readable names (Typ 2, CCS, CHAdeMO)

## 13.1.1 - 2026-03-30
### Added
- **EV Charger: multi-source parallel fetch** – All three data sources are now queried simultaneously and results merged with proximity-based deduplication (50m threshold):
  - **OpenChargeMap** – international, with status data (API key)
  - **Bundesnetzagentur** – official German registry, 184k+ stations
  - **OpenStreetMap/Overpass** – community data, good coverage, no key needed
  - Sources queried in parallel (ThreadPoolExecutor) for fast response
  - Deduplication keeps the entry with richer data (OCM > BNA > OSM)
  - Station count and active sources shown above the grid ("42 Stationen · OpenChargeMap + Bundesnetzagentur + OpenStreetMap")
  - max_results increased to 100

## 13.1.0 - 2026-03-30
### Added
- **Auto-HTTPS for web dashboard** – The web server now automatically generates a self-signed TLS certificate on first start (via `openssl` CLI, available on macOS/Linux/Raspberry Pi) and serves over HTTPS. This enables the browser Geolocation API for the EV Charger tab on smartphones over LAN. The certificate is stored in `data/runtime/ssl/` and valid for 10 years. Falls back to HTTP gracefully if `openssl` is not available. Users see a one-time browser warning to accept the self-signed certificate, after which GPS works seamlessly.

## 13.0.5 - 2026-03-30
### Changed
- **EV Charger: larger text on brick tiles** – Distance and availability count (e.g. "2/4 frei", "350 m") now display at 14px bold instead of 10px, making them much easier to read on mobile.

## 13.0.4 - 2026-03-30
### Fixed
- **EV Charger: complete rewrite of status detection** – Switched OCM from compact to full mode for richer status data. Improved StatusTypeID mapping: "Operational" (ID 50) now shows as green/free instead of gray/unknown, "Partly Operational" (ID 75) as yellow. Handles both compact (flat `StatusTypeID`) and full (`StatusType.ID`) response formats. Fills missing connectors from `NumberOfPoints`. Added Bundesnetzagentur (ladestationen.api.bund.dev) as fallback data source for German stations when OCM fails or returns empty.

## 13.0.3 - 2026-03-30
### Fixed
- **EV Charger: connector status now inherits from station** – OpenChargeMap often provides status only at the station level, not per connector. Connectors with "unknown" status now inherit the station's status. The station's `DateLastStatusUpdate` is shown as "since" timestamp on each connector brick. Station bricks with unknown status now show connector count instead of "unknown". Occupied stations show "0/N frei" format.

## 13.0.2 - 2026-03-30
### Fixed
- **EV Charger: 403 Forbidden from OpenChargeMap** – OpenChargeMap now requires a free API key. Added an API key input field that appears automatically when a 403 error occurs. The key is stored in localStorage so it only needs to be entered once. Users can get a free key at openchargemap.org/site/develop/api.

## 13.0.1 - 2026-03-30
### Added
- **City search for EV Charger tab** – Since GPS requires HTTPS and doesn't work on LAN, the EV tab now has a text input field for entering a city name. Uses Nominatim (OpenStreetMap) for free geocoding. Priority: city input → GPS → cached position. Also added 10km radius option.

## 13.0.0 - 2026-03-30
### Added
- **EV Charger tab in web dashboard** – New "Ladesäulen" tab shows nearby EV charging stations as colored brick tiles using the smartphone's GPS position. Powered by OpenChargeMap (free, no API key required).
  - **Colored bricks**: Green (≥1 connector free), Yellow (all occupied), Red (defective/unavailable), Gray (status unknown)
  - **Sorted by distance**: Top-left = nearest, bottom-right = furthest
  - **Configurable radius**: 100m, 500m, 1km, 2km, 5km via dropdown
  - **Detail modal**: Tap a brick to see station address, distance, and individual connector bricks with type (CCS, Type 2, etc.), power (kW), and status
  - **Server-side proxy**: Backend fetches from OpenChargeMap with 120s cache to avoid rate limits and CORS issues
  - **i18n**: German and English translations included

## 12.9.18 - 2026-03-30
### Fixed
- **Anomaly Telegram/notification spam on app restart** – The set of already-notified anomaly event IDs (`_anomaly_notified_ids`) was only kept in memory. After every app restart it was empty, so all anomalies from the last 7 days were re-detected and re-notified. The notified IDs are now persisted to `data/runtime/anomaly_notified_ids.json` and loaded on startup, preventing duplicate notifications across restarts and updates.

## 12.9.17 - 2026-03-30
### Fixed
- **Switch status wrong on first web Live load** – The `LivePoint` dataclass lacked a `raw` field, so the Shelly device's raw status data (containing `output`/`ison` for switch state) was never passed through to the web API snapshot. Switch devices always showed "Aus" on first load until a toggle was performed. Now `LivePoint` carries the `raw` dict and the switch state is correctly extracted from live polling data from the first sample onward.

## 12.9.16 - 2026-03-30
### Fixed
- **NILM ML transitions now persist across app restarts** – Previously only the computed clusters were saved to disk, but the raw transition data (power step changes) was lost on restart. After collecting 10+ new transitions, the old clusters were overwritten with only the new data, losing all prior learning. Now both clusters AND transitions are saved/loaded from the JSON file, so the ML model continuously improves over time instead of starting from scratch after each restart or update.

## 12.9.15 - 2026-03-30
### Added
- **Switch control in web Live tab** – Switchable Shelly devices (kind=switch) now show their current on/off status with a colored badge and a Toggle button directly on the device card. Tapping Toggle sends a `toggle_switch` API call and immediately updates the status. The switch state is extracted from the live polling data and updates in real-time alongside power readings.

## 12.9.14 - 2026-03-30
### Fixed
- **Scroll areas inconsistent in web dashboard** – Several scrollable containers (`#panes`, `.hm-table-wrap`, `.modal-panel`, `.joblog`) were missing `-webkit-overflow-scrolling: touch`, causing trackpad/touch scrolling to only work when directly on the scrollbar (especially on Safari/iOS). All scroll containers now have consistent momentum scrolling enabled.

## 12.9.13 - 2026-03-30
### Fixed
- **CO₂ fetch crash: `Co2FetchService has no attribute bidding_zone`** – The fuel mix solar estimation called `self.bidding_zone` on the `Co2FetchService` object, but that attribute only exists on `EntsoeClient`. Changed both occurrences (lines 1160/1308) to use the local `zone` variable instead. This caused intermittent chunk failures during CO₂ data import.

## 12.9.12 - 2026-03-30
### Fixed
- **Anomaly type not translated in web dashboard** – Raw keys like "unusual_daily" were shown instead of translated labels (e.g. "Ungewöhnl. Tagesverbrauch" in German). Now uses the i18n `t()` function with `anomaly.type.*` keys.
- **ML appliance chips hidden in Live tab** – The NILM appliance recognition badges (e.g. "❄️ Fridge", "☕ Kettle") were only visible inside the collapsed detail section. Moved them outside the expandable area so they're always visible on each device card. Chips also update on every live refresh cycle.
- **Standby detection more robust** – Improved the raw-sample fallback: handles both datetime and integer timestamps, estimates kWh from average power when `energy_kwh` is unavailable, and adds debug logging. When no standby data is found, the web UI now shows per-device diagnostic info (hourly/sample row counts) to help identify why.

### Added
- **CO₂ intensity timestamp in web dashboard** – The live CO₂ hero card now shows the date and time of the displayed intensity value (e.g. "DE_LU · ENTSO-E · 30.03.2026 14:00"), making it easy to verify how fresh the data is.

## 12.9.10 - 2026-03-29
### Fixed
- **Heatmap month labels drifting right of grid** – Each month label span was sized at `calCellSize + gap` while the parent flex container also applied `gap: 2px`, double-counting the spacing. Over 53 weeks this caused ~106px of cumulative drift, pushing "Dez" past the actual grid tiles. Fixed by setting label span width to `calCellSize` only, matching the grid column width exactly.
- **Heatmap calendar not filling to end of December** – The week generation loop could stop one week short. Replaced with an explicit Dec 31 coverage check.
- **Heatmap columns compressed in portrait mode** – Week columns and label spans now have `flex-shrink: 0` so the grid scrolls horizontally instead of compressing.

## 12.9.6 - 2026-03-29
### Fixed
- **Web dashboard completely blank (all browsers)** – The CO₂ range selector buttons generated `loadCo2(\' + r + \')` in the JS template. The `_render_template` function converts `{{`→`{` and `}}`→`}`, but also leaves `\'` as a bare `'`, producing `loadCo2('' + r + '')` — a **JS SyntaxError**. Since all JS is in one `<script>` block, the entire page's JavaScript failed to parse and nothing rendered. Fixed by using `\\u0027` (JS unicode escape for single quote) instead of `\'`.
- **UTF-16 surrogate cleanup** – Added `ensure_ascii=False` to all `json.dumps` calls (API responses and HTML-embedded JSON) to prevent emoji characters from being serialized as invalid UTF-16 surrogate pairs.

## 12.9.2 - 2026-03-29
### Fixed
- **Web CO₂ range parameter now passed to API** – The `/api/co2?range=7d` query parameter was not forwarded to the handler, so the web dashboard always showed 24h regardless of button selection.
- **Fixed CO₂ range parameter type** – The range parameter was incorrectly treated as a list instead of a string, causing a potential crash in the web CO₂ handler.

## 12.9.1 - 2026-03-29
### Fixed
- **Fuel mix backfill for full history** – The generation mix (Kraftwerksmix) was only available for hours fetched in the current session. Historical hours imported by older versions had CO₂ intensity but no fuel mix data. The service now checks fuel mix coverage for the entire measurement range and backfills missing chunks from ENTSO-E automatically. Navigating backwards through the fuel mix display now shows real generation data for all historical hours.

## 12.9.0 - 2026-03-29
### Added
- **CO₂ chart range selector** – Both the desktop CO₂ tab and web dashboard now have range buttons (24h, 7 Days, 30 Days, All) to view historical CO₂ intensity data. Previously only the last 24 hours were shown despite having months of data in the database.
- **Auto-sync on app startup** – The app automatically starts an incremental data sync from all configured Shelly devices 2 seconds after launch. No more manual "Sync" click needed.
- **ENTSO-E check triggered on startup** – The CO₂ fetch service runs immediately when the app opens, checking for missing historical data right away.

### Changed
- **ENTSO-E CO₂ data persisted per chunk** – Each 7-day chunk is written to the database immediately after download (crash-safe), instead of buffering all data in memory until the end.
- **ENTSO-E gap detection scans full history** – Every fetch cycle checks the entire range from oldest measurement to now. Only actual gaps are fetched from the API, aligned to day boundaries and merged into efficient ranges.
- **Estimated placeholders limited to last 48h** – Old estimated values are purged each cycle so historical gaps get real ENTSO-E data. Only the last 48 hours get estimated placeholders where the API may not yet have data.

## 12.7.3 - 2026-03-29
### Fixed
- **Consistent nav icons in web dashboard** – Forecast, Standby, and Energy Flow tabs were missing dedicated `nav-icon` spans, causing their emoji icons to render at label size (9px) instead of the standard icon size (18px). All 11 web nav tabs now use the same icon+label structure for uniform appearance.
- **Added emoji icons to all desktop tabs** – Sync (🔄), Charts (📊), Live (📡), Costs (💰), Heatmap (🔥), Export (📤), and Settings (⚙️) tabs now have icons matching the other tabs. Updated across all 9 languages.

## 12.7.2 - 2026-03-29
### Fixed
- **Removed misleading "Jetzt rückfüllen" hint** – The CO₂ mix table showed "Keine Daten – bitte 'Jetzt rückfüllen' ausführen" even though the backfill button was removed in v12.7.0. Updated all 9 languages to show "No data – loading automatically …" instead.
- **Removed obsolete backfill i18n keys** – Cleaned up `co2.settings.backfill` and `co2.settings.backfill_btn` translation keys in all 9 languages (no longer used since auto-backfill).
- **Log messages say "Import" instead of "Backfill"** – All ENTSO-E sync log messages now use "CO₂ Import" wording since the process is fully automatic.

## 12.7.1 - 2026-03-29
### Fixed
- **Web dashboard crash: UTF-16 surrogates in traffic JS** – The network traffic category icons used `\ud83d\udd0c` style escape sequences which cause a `surrogates not allowed` error during gzip compression. Replaced with direct Unicode emoji characters.

## 12.7.0 - 2026-03-29
### Changed
- **ENTSO-E auto-backfill replaces manual backfill** – The CO₂ fetch service now automatically determines how far back to fetch by looking at the oldest energy measurement in the database. No more manual "Rückfüllen" button or "backfill_days" setting needed. When CO₂ is enabled with a valid token, the service fetches intensity data for the entire period covered by your Shelly measurements.
- **Removed from settings:** "Rückfülltage" field and "Jetzt rückfüllen" button. The service handles everything automatically in the background.

### Fixed
- **Kraftwerksmix navigation no longer jumps to "Now"** – The 60-second auto-refresh was resetting the fuel mix navigation offset to 0, causing the display to jump back to the current hour while browsing historical data. The offset is now preserved during auto-refresh.
- **Historical fuel mix data now stored for all hours** – Previously only the latest hour's fuel mix was saved to the database during each fetch chunk. Now all hours' mix data from each ENTSO-E response is stored, so navigating through past hours with ◀/▶ buttons shows actual generation mix data instead of "no data".

## 12.6.0 - 2026-03-29
### Added
- **Network traffic monitor** – New "Network Traffic" section in the Sync tab showing real-time bandwidth usage and cumulative data transferred by the app. Displays:
  - **Live rate** – current download/upload speed (↓/↑ B/s, KB/s, MB/s)
  - **Cumulative totals** – total bytes received/sent, request count, and app uptime
  - **Per-category breakdown table** – traffic split by source: Shelly Devices, ENTSO-E API, OpenWeather, Telegram, GitHub, and Other. Sorted by received bytes, updated every 2 seconds.
  - Intercepts all HTTP traffic (both `requests` library and `urllib`) via monkey-patching at startup – zero changes needed in individual services.
- **Web /control page: traffic card** – The web control page shows the same traffic stats with a live-updating table (polled every 3 seconds via `/api/traffic` endpoint).
- **New API endpoint `/api/traffic`** – Returns current traffic snapshot with per-category breakdown, rates, and totals.

## 12.5.2 - 2026-03-29
### Fixed
- **Web nav: duplicate icons on Forecast, Standby, Energy Flow** – The nav buttons had a hardcoded emoji in `<span class="nav-icon">` AND the i18n tab label already contained the same emoji. Removed the redundant `nav-icon` spans so each icon appears only once.

## 12.5.1 - 2026-03-29
### Fixed
- **CHANGELOG in English** – Translated the v12.5.0 changelog entry from German to English. All changelog entries are now consistently in English.

## 12.5.0 - 2026-03-29
### Added
- **Generation mix time navigation** – The generation mix (Kraftwerksmix) in the CO₂ tab now has navigation buttons to browse historical fuel mix data:
  - **◀ Day / Day ▶** — jump 24 hours backward/forward
  - **◀ h / h ▶** — jump one hour backward/forward
  - **Now** — jump to the most recent available hour
  - Timestamp shows weekday + date + time (e.g. "Saturday, 29.03.2026  14:00")
  - Source indicator next to timestamp: **✅ ENTSO-E** (real data) or **⚠️ Estimated** (gap-filled)
  - Automatically finds the nearest available hour when no data exists for the selected hour

## 12.4.1 - 2026-03-29
### Fixed
- **Solar now appears in ENTSO-E Kraftwerksmix** – ENTSO-E often delivers solar generation data (B16) with 1-2 day delay, causing it to be missing from the fuel mix display. When solar data is absent, the app now estimates solar generation based on installed capacity per country (82 GW for DE_LU, etc.) and a typical capacity factor profile by hour-of-day and month. Estimated solar is included in both the CO₂ intensity calculation and the Kraftwerksmix table. This affects all three places where the fuel mix is stored: initial fetch, periodic updates, and recovery fetch.

## 12.4.0 - 2026-03-29
### Fixed
- **CO₂ calculation now includes solar offset** – Previously all device consumption was multiplied by grid CO₂ intensity, ignoring PV self-consumption entirely. Now the CO₂ tab correctly separates grid import from PV self-consumption:
  - **Grid import** (positive kWh from PV meter) → multiplied by ENTSO-E CO₂ intensity
  - **PV self-consumption** → CO₂-free (not counted)
  - **Feed-in** (negative kWh) → subtracted as CO₂ credit (avoided grid emissions)
  - Summary cards show net CO₂ with solar savings indicator (☀️ -X.XX kg)
- Applies to both **desktop CO₂ tab** and **web CO₂ tab** (`/api/co2` endpoint)

## 12.3.1 - 2026-03-29
### Fixed
- **Anomaly spam eliminated** – Event IDs are now deterministic (based on device + type + date instead of random UUID). The same anomaly on the same day always produces the same ID, so it's only notified once. A separate `_anomaly_notified_ids` set tracks which events have already been sent — even across detection cycles.
- **Web anomalies now show data** – The web `/api/anomalies` endpoint now reads from the desktop app's `_anomaly_log` (shared state) instead of re-running detection independently. This means anomalies appear in the web dashboard as soon as they're detected by the auto-timer. Falls back to a one-time detection if the log is empty.

## 12.3.0 - 2026-03-29
### Added
- **NILM mode toggle (click to switch)** – Click on the "Mögliche Geräte" area in the desktop Live tab to cycle between three detection modes:
  - **Kombiniert** (default) – Static signature matching with ML confidence boost (+15% for confirmed patterns)
  - **Statisch** – Pure built-in signature matching only (25 appliance profiles)
  - **ML only** – Shows only ML-learned patterns that match current power reading. Includes unknown patterns (not in built-in database) with power range display. Great for discovering devices the static database doesn't cover.
- Mode indicator shows current mode + number of ML patterns learned per device, e.g. "[Kombiniert | 5 ML-Muster]"
- Hint text below appliance display shows "Klick: Modus wechseln"

## 12.2.1 - 2026-03-28
### Fixed
- **NILM ML: per-device learners for 3-phase EMs only** – Each 3-phase Shelly EM device now gets its own independent TransitionLearner with its own cluster file (`nilm_clusters_{device_key}.json`). Single-phase devices and switches are excluded. Previously all devices shared one global learner which mixed transitions from different circuits, making clustering meaningless. Status display now shows per-device breakdown ("Haus: 5 Muster/47 Trans., Server: 3 Muster/22 Trans.").

## 12.2.0 - 2026-03-28
### Added
- **ML NILM fully integrated** – The TransitionLearner is now instantiated on app startup and fed with every live power reading. It detects step changes (>50W) in power consumption, clusters them via k-means, and matches recurring patterns against the built-in appliance database. Learned clusters are persisted to `data/runtime/nilm_clusters.json` and survive app restarts.
- **NILM learning status in desktop Live tab** – Shows a status indicator ("NILM: X Muster / Y Transitionen") in the Live tab header that updates every 5 minutes as new patterns are discovered.
- **NILM learning status in web Live tab** – A badge at the bottom of the Live pane shows cluster count and top-3 learned patterns (e.g. "NILM ML: 5 patterns learned | 100W x12  2200W x8  40W x15"). Updates every 30 seconds via `/api/nilm_status` endpoint.
- **NILM progress in Sync log** – Every 30 minutes, the current learning progress is logged in the Sync tab (transition count, cluster count, top patterns).
- **ML-boosted appliance confidence** – When a static appliance match (identify_appliance) is also confirmed by an ML-learned cluster with 5+ observations, confidence is boosted by +15%. This makes frequently-seen appliances rank higher and appear with green dots more often.
- **New API endpoint `/api/nilm_status`** – Returns the current NILM ML cluster count and top clusters for the web dashboard.

## 12.1.2 - 2026-03-28
### Fixed
- **Web heatmap: yearly calendar readable on mobile** – Calendar cells now have a minimum size of 10px (was 4px) so they remain visible and tappable. Month labels always use 3-character format (Jan, Feb, ...) instead of single letters. Container scrolls horizontally on narrow screens with smooth touch scrolling instead of squeezing cells to illegible sizes.

## 12.1.1 - 2026-03-28
### Fixed
- **Desktop plots scale to monitor size** – All new tabs (Forecast, Standby, Weather, Sankey, Tenant) now use `grid` layout with `sticky="nsew"` and `weight=1` instead of scrollable frames. Charts fill the available space vertically and horizontally, matching the Heatmap tab behavior. Resizing the window or using a larger monitor scales all plots proportionally.

## 12.1.0 - 2026-03-28
### Changed
- **Web charts: Canvas instead of Plotly** – Replaced all Plotly.js charts in Forecast, Standby, and Sankey tabs with lightweight HTML5 Canvas bar charts matching the CO₂ tab style. No more heavy Plotly library loading, no zoom/pan overhead. Charts render instantly with theme-aware colors, grid lines, value labels, and threshold markers. Removed Plotly.js script tag from main dashboard page.

### Fixed
- **Forecast chart** – Now shows history (blue) + forecast (red) bars with date labels, plus weekday and hourly profile bar charts with color-coding (red=high, green=low, blue=normal).
- **Standby chart** – Cost-per-device bar chart with risk colors + 24h load profile with standby threshold line. Charts render inside `.card` containers matching dashboard design.
- **Sankey/Energy Flow** – Replaced Plotly Sankey with simple device consumption bar chart. Shows per-device kWh breakdown with colors matching the flow diagram.

## 12.0.8 - 2026-03-28
### Fixed
- **Web dashboard: Plotly.js now loaded on main page** – Plotly.js was only included on the `/plots` sub-page but not on the main dashboard HTML. All chart tabs (Forecast, Standby, Sankey) showed no plots because `typeof Plotly === 'undefined'`. Added `<script defer src="/static/plotly.min.js">` to the main HTML template.

## 12.0.7 - 2026-03-28
### Fixed
- **Web forecast: weekday + hourly profile charts now render** – The profile data had integer keys in Python (`{0: 1.05}`) which became string keys in JSON (`{"0": 1.05}`). JS now accesses both `String(i)` and `i` to handle both formats. API also explicitly converts keys to strings for consistency.

## 12.0.6 - 2026-03-28
### Fixed
- **Web forecast: device key not sent** – The forecast device selector accessed `d[0]`/`d[1]` but DEVICES is an array of `{key, name}` objects. Fixed to use `d.key`/`d.name`, so the API now receives a valid device key and returns forecast data.

## 12.0.5 - 2026-03-28
### Fixed
- **Weather tab: graceful empty state** – When not enough paired weather+energy data exists, the charts now show a helpful message ("Wetter-Daten werden stündlich gesammelt...") and the energy-only chart of the last 48h instead of empty axes. Cards and correlation values use proper LabelFrame + grid layout matching other tabs.
- **Tenant tab: move-in date (Einzugsdatum)** – Added move-in date field to tenant settings. The yearly billing calculation now starts from the move-in date. Settings UI shows date field with explanation text.
- **Tenant tab: chart redesign** – Grouped bar chart (kWh + € side by side), donut chart for single tenant, proper value labels, consistent colors and styling matching Solar/CO₂ tabs. Empty state shows info message instead of blank chart.
- **Web forecast: fix empty state** – Fixed device selector initialization (ensure selectedIndex=0 on first load) so the forecast API receives a valid device_key. Added loading indicator and better error display.

## 12.0.4 - 2026-03-28
### Fixed
- **Web dashboard crash: UTF-8 surrogate encoding error** – Removed UTF-16 surrogate escape sequences (`\ud83d\udfe2`) from the standby tab JavaScript that caused a `'utf-8' codec can't encode characters: surrogates not allowed` error during HTML template gzip compression. The web dashboard now starts correctly.

## 12.0.3 - 2026-03-28
### Fixed
- **Web nav bar: single row with horizontal scroll** – Bottom navigation now uses flexbox instead of CSS grid, enabling horizontal scrolling when all tabs don't fit on screen. No more two-row wrapping on mobile.
- **Web Forecast/Standby/Sankey: proper card design** – All new web tabs now use the same `metricCardHtml()` + `.card` + `.metric-grid` CSS patterns as Costs and Solar tabs. Cards have proper borders, rounded corners, accent colors, and responsive grid layout.
- **Web Forecast: Plotly charts** – Forecast tab now renders proper Plotly bar charts for history + prediction with confidence bands, plus weekday and hourly profile charts with color-coded bars.
- **Web Standby: device cards + charts** – Standby tab now shows per-device cards with risk badges, horizontal bar chart, and 24h load profile with base-load line.
- **Web Sankey: Plotly Sankey diagram** – Energy flow tab now renders an interactive Plotly Sankey diagram instead of broken plain text. Period buttons use proper `btn btn-outline btn-sm` styling.
- **Tenant settings: Shelly device checkboxes** – Tenants can now be assigned devices via checkboxes showing all configured Shelly devices by name. Devices already assigned to another tenant are disabled/grayed out. Each tenant row is a labeled frame with name, unit, person count, and device assignment. Add/remove tenants via buttons.

## 12.0.2 - 2026-03-28
### Fixed
- **Web Forecast tab** – Fixed broken API endpoint (undefined `qs_params` variable) and device selector (referenced `_devices` instead of `DEVICES`). Forecast tab now loads and renders correctly in the web dashboard.
- **Web Sankey tab** – Fixed broken API endpoint (same `qs_params` issue). Energy flow diagram now renders via Plotly.js.
- **Standby tab redesign** – Completely redesigned to match Solar/CO₂ tab patterns: scrollable content area, consistent padding (14px), proper LabelFrame sections, grid-aligned cards, cleaner bar chart with grid lines and value labels, improved 24h profile with night shading.
- **Forecast tab redesign** – Redesigned with scrollable layout, LabelFrame chart containers, consistent card grid, and polished chart styling (grid lines, edge colors, axis formatting).
- **Sankey tab redesign** – Replaced broken matplotlib Sankey with clean energy flow visualization: source bars (left) → house node (center) → consumer bars (right) with flow arrows and percentage labels.
- **Tenant settings UI** – Tenants can now be fully configured in the Settings tab (no config.json editing needed). Add/remove tenants with name, unit, person count, and device keys. Common area meters configurable via UI.

## 12.0.1 - 2026-03-28
### Fixed
- **Weather: auto-geocode city** – The weather tab now automatically resolves the city name to lat/lon coordinates via the OpenWeatherMap Geocoding API. Previously lat/lon stayed at 0 after entering a city, causing "no data". Geocoding also runs when settings are saved.
- **Standby: reduced minimum data requirement** – The standby analysis now works with as few as 6 hours of data (previously required 48h). Falls back to raw sample data when hourly aggregation is not yet available.
- **Forecast: reduced minimum data requirement** – Forecast now works with 3+ days of data (previously 7). Falls back to raw samples when hourly data is missing.
- **All new tabs: removed Refresh buttons** – Removed manual "Aktualisieren" buttons from Forecast, Standby, Weather, Sankey, and Tenant tabs. Tabs now refresh automatically when selected via tab switch.
- **Auto-refresh on tab switch** – All new tabs (Forecast, Standby, Weather, Sankey, Tenant) now refresh their content automatically when the user switches to them.

## 12.0.0 - 2026-03-28
### Added
- **Consumption Forecast** – New 📈 Forecast tab with linear regression + weekday/hourly seasonality. Shows daily consumption prediction with confidence bands, trend analysis (rising/falling/stable), and projected costs for next month and year. Includes weekday and hourly profile charts with color-coded patterns. Available in both desktop app and web dashboard.
- **Standby Killer Report** – New 🔌 Standby tab that identifies devices with constant base load. Shows annual standby cost and kWh per device, risk classification (high/medium/low), and 24h load profiles. Highlights saving potential with cost breakdown bar chart. Available in desktop and web dashboard.
- **Weather Correlation** – New 🌡️ Weather tab integrating OpenWeatherMap API. Shows current weather conditions, Pearson correlation (r) between temperature and consumption, heating/cooling degree days (HDD/CDD), and scatter plot with trend line. Helps identify heating/cooling-related consumption patterns.
- **Energy Flow Diagram (Sankey)** – New ⚡ Energy Flow tab with interactive Sankey diagram. Visualizes energy flows: Grid → House → Devices and PV → Self-consumption / Feed-in. Period selector (today/week/month/year). Uses Plotly.js in web dashboard for interactive Sankey rendering.
- **ML-enhanced NILM** – Appliance detector now includes a learning engine with k-means clustering on power transitions. Automatically discovers recurring appliance patterns from step changes in power consumption. Clusters are persisted and matched against the built-in appliance database.
- **Home Assistant MQTT Integration** – New MQTT publisher that sends device metrics to any MQTT broker. Supports Home Assistant auto-discovery (creates sensor entities automatically). Publishes power, voltage, current, energy, frequency, power factor, and CO₂ rate per device. Configurable broker, authentication, TLS, and publish interval.
- **PV Amortization Calculator** – New section in the ☀️ Solar tab showing investment payback analysis. Displays investment amount, annual savings, payback period, ROI after 20 years, and total CO₂ saved. Includes amortization timeline chart with cumulative savings vs. investment crossover point. Accounts for panel degradation.
- **Tenant Utility Billing** – New 🏠 Tenants tab for multi-tenant utility billing (Nebenkostenabrechnung). Supports per-tenant device assignment, common area electricity split by person count, pro-rated base fees, move-in/move-out handling, and PDF invoice export. Includes cost comparison bar chart and kWh share pie chart.
- **New config sections** – Added `forecast`, `weather`, `mqtt`, and `tenant` configuration blocks in config.json with full settings UI in the desktop app.
- **Weather data storage** – New `weather_data` table in the SQLite database for persisting hourly weather observations.
- **3 new web dashboard tabs** – Forecast, Standby, and Sankey/Energy Flow tabs with interactive Plotly.js charts and KPI cards.

## 11.20.4 - 2026-03-28
### Fixed
- **Fuel mix recovery: rate limit + wider window** – The fuel mix recovery fetch was failing silently due to ENTSO-E rate limiting (62s between API calls). Now waits 65s before the recovery request. Also, initial backfill now always covers at least 2 days to ensure yesterday's data (which is reliably available) is included even when today's hasn't been published yet.

## 11.20.3 - 2026-03-28
### Fixed
- **Fuel mix recovery on empty DB** – When no fuel mix data exists in the database (e.g. after upgrade to v11.20.2), the service now automatically fetches generation data from the previous 48 hours to populate the mix. This covers the case where ENTSO-E has no data for the current hour yet but does have recent historical data. The recovered data is stored in the DB for future use.

## 11.20.2 - 2026-03-28
### Fixed
- **Fuel mix always visible** – The generation/fuel mix (Kraftwerksmix) is now persisted to the database. Previously it was only held in memory and disappeared on app restart or when no ENTSO-E fetch had completed yet. Both the desktop app and web dashboard now fall back to the last stored mix from the DB, so the mix is always shown as long as data has been fetched at least once.

## 11.20.1 - 2026-03-28
### Fixed
- **Web CO₂: live intensity dropping to 0** – The `/api/co2_live` endpoint queried only the exact current hour slot from the database. When ENTSO-E data for the current hour hadn't been fetched yet (fetch lag), the intensity returned 0 g/kWh, overwriting the correct value from the initial load. Now queries the last 3 hours and uses the most recent available entry, matching the behavior of the full `/api/co2` endpoint.

## 11.20.0 - 2026-03-28
### Fixed
- **Anomaly timestamps** – Anomaly events now show the actual time of the anomalous activity instead of always 00:00. Unusual daily consumption shows the hour of peak usage, night consumption shows the peak night hour, and power peak time shows the actual peak moment.

### Added
- **Automatic anomaly detection** – New periodic auto-detection timer runs anomaly checks every N minutes (default 15 min, configurable in settings). When anomalies are found, notifications are sent immediately via configured channels (Telegram, Webhook, Email) without manual intervention.
- **Auto-check interval setting** – New "Auto-Prüfung alle: N min" field in the anomaly settings panel. Timer restarts automatically when settings change.

## 11.19.7 - 2026-03-28
### Removed
- **Heatmap: € filter removed** – Removed the Euro/cost filter option from the heatmap in both the desktop app and the web live dashboard. Only kWh and g CO₂ filters remain.

## 11.19.6 - 2026-03-28
### Added
- **Web CO₂: yearly summary card** – The web CO₂ tab now shows a "Year" summary card alongside today/week/month, displaying total CO₂ in kg since January 1st with tree-days and car-km equivalents.
- **Live CO₂ device rates auto-refresh** – Per-device CO₂ rates in the web CO₂ tab now update every 1 second via a lightweight `/api/co2_live` polling endpoint using LiveStateStore snapshots.

## 11.19.5 - 2026-03-28
### Added
- **Web CO₂: per-device 24h bar charts** – Each 3-phase Shelly EM device gets its own 24h rolling CO₂ bar chart in the web CO₂ tab. Bars are color-coded by grid intensity (green/yellow/red), with tooltips showing g CO₂ and kWh per hour. Shows total 24h CO₂ in kg per device. Single-phase devices and switches are excluded.

## 11.19.3 - 2026-03-28
### Added
- **Web CO₂ tab** – New dedicated CO₂ tab in the web live dashboard with:
  - Live grid CO₂ intensity hero card with color-coded value (green/yellow/red)
  - Summary cards: today, week, month CO₂ in kg + tree-days and car-km equivalents
  - 24h intensity line chart (canvas) with color-gradient line and threshold markers
  - 24h heatmap strip with green→red color coding per hour
  - Per-device live CO₂ rate table (g CO₂/h based on current watts × intensity)
  - Generation mix stacked bar + detail table with fuel type, MW, share %, and emission factor
  - Cross-border flow source indicator (ENTSO-E vs ENTSO-E + Cross-Border)
- **New API endpoint** `/api/co2` – Returns current intensity, 24h hourly data, device rates, fuel mix, and period summaries

## 11.18.2 - 2026-03-28
### Added
- **Cross-border flow CO₂ adjustment** – CO₂ intensity calculation now optionally accounts for physical electricity imports/exports between bidding zones using ENTSO-E A11 (cross-border flows) and A65 (system total load) data. Imported electricity is weighted with the source zone's CO₂ intensity, exports are subtracted from local generation. No additional API token required.
- **36 European neighbor zone mappings** – Full interconnection topology for all supported ENTSO-E bidding zones (DE_LU, AT, FR, PL, etc.)
- **Static fallback intensities** – Annual average CO₂ intensities for 38 zones (based on EEA/ENTSO-E 2022-2024 data) used as neighbor zone defaults to minimize API calls
- **Desktop settings: cross-border checkbox** – New toggle in ENTSO-E settings: "Cross-Border-Flows einbeziehen" to enable/disable the feature from the UI
- **Graceful degradation** – Falls back to local-only intensity if A65 or A11 requests fail; partial neighbor data is used when available

## 11.17.3 - 2026-03-27
### Fixed
- **Setup wizard: missing tabs after first-run** – The wizard finish handler did not enable or build the Solar, Anomaly, Schedule, and CO₂ tabs. Users completing the first-run wizard saw these 4 tabs remain disabled/empty until restarting the app. Now all tabs are correctly activated and built on wizard completion.

## 11.17.2 - 2026-03-27
### Fixed
- **Web dashboard blank page fix** – The solar settings toggle button used escaped quotes in an inline `onclick` handler that broke the entire page's JavaScript execution. Replaced with a proper `addEventListener` binding after DOM insertion. Also fixed `_solarSettingsHtml()` to read config fields from both `data.config` (unconfigured response) and directly from `data` (configured response).

## 11.17.1 - 2026-03-27
### Added
- **Desktop settings: new solar fields** – Settings → Solar / PV now shows input fields for installed capacity (kWp), battery storage (kWh), and lifecycle CO₂ per kWp. All three are persisted to config.json on save.
- **Web solar tab: inline settings** – Solar tab in the web live dashboard now shows a ⚙️ Settings button that expands a config panel for: enable/disable, PV meter device, feed-in tariff, kWp, battery, CO₂/kWp. Changes are saved live via the new `save_solar_config` API action.
- **Web solar tab: setup form** – When solar is not yet configured, the tab shows the full settings form directly instead of just "not configured", so users can set it up from their phone.

## 11.17.0 - 2026-03-27
### Added
- **Solar CO₂ savings** – The Solar tab (web + desktop) now calculates and displays how much CO₂ was avoided by PV production. Uses real ENTSO-E grid intensity when available, falls back to static 380 g/kWh. Shows:
  - CO₂ saved (kg) – PV production × grid intensity
  - CO₂ from grid (kg) – actual grid import × intensity
  - Equivalents: tree-days and car-km avoided
- **Solar system config** – New configurable fields in `solar` config section:
  - `kw_peak` – installed PV capacity in kWp
  - `battery_kwh` – battery storage capacity in kWh (0 = no battery)
  - `co2_production_kg_per_kwp` – embodied CO₂ per kWp for lifecycle analysis (default 1000 kg)
- **Web Solar tab: system info cards** – When `kw_peak` is configured, shows installed capacity, battery size, and embodied CO₂ from panel production
- **Costs tab: solar CO₂ offset** – Monthly costs API response now includes `solar_co2_saved_month_kg` showing PV-displaced CO₂ emissions
- **Desktop Solar tab: 4 new CO₂ cards** – CO₂ saved, CO₂ grid, tree-days equivalent, car-km avoided

## 11.16.0 - 2026-03-27
### Improved
- **Web export: professional PDF reports** – Both "PDF Summary + Plots" and "Report (Tag/Monat)" now generate the same rich, professional multi-page PDFs previously only available in email reports. Includes:
  - Header band with title/date, 6 KPI boxes (kWh, EUR, CO₂, avg W, peak W, peak hour)
  - Color-coded +/- % comparison vs. previous period
  - Enhanced device table with % share and CO₂ columns
  - Highlights/Lowlights section (top/lowest consumer, peak hours)
  - Stacked hourly/daily consumption chart (per-device colors)
  - CO₂ emissions chart with ENTSO-E intensity-based green→yellow→red gradient
  - Per-device detail pages with mini charts and operating stats
  - Monthly reports additionally include weekday/weekend split, best/worst day, top-5 ranking chart
- **Summary uses smart format selection** – Single-day ranges produce a daily report layout; multi-day ranges produce a monthly report layout with daily aggregation.
- **Fallback to old format** – If the professional report data builder fails, the system falls back to the original simple PDF format instead of crashing.

## 11.15.2 - 2026-03-27
### Fixed
- **Web export: no more raw JSON in results** – Async actions (invoices, reports) that return a job object (`{"ok":true,"job":{...}}`) are now correctly recognized and show a clean "✓ Job #N gestartet" info card instead of dumping raw JSON as an error.
- **Web export: mobile-friendly file names** – Long file names in both results and job cards now truncate with ellipsis instead of overflowing the screen. Job file links use a dedicated compact layout with icon + truncated name.
- **Web export: cleaner styling** – Smaller icons (24px), slimmer progress bars (6px), tighter spacing. Unified `_expHandleResult()` / `handleResult()` dispatchers replace duplicated if/else chains in all button handlers.

## 11.15.1 - 2026-03-27
### Fixed
- **Web export: file cards instead of broken preview** – Export results now display as clear file cards with type icon (📄 PDF, 📊 Excel, 📦 ZIP), filename, and a prominent "Öffnen" button that opens the file directly on smartphone/tablet. Replaces the previous unreadable JSON/iframe preview.
- **Web export: live jobs panel** – The export tab now includes a "Running Jobs" section that polls `/api/jobs` every 2 seconds, showing real-time progress bars, status badges (running/done/error), and clickable download links when jobs complete. Polling stops automatically when leaving the tab.
- **Control page export: same file-card fix** – The /control page export section also uses the new file-card layout with direct "Öffnen" links instead of the old broken preview.

## 11.15.0 - 2026-03-27
### Added
- **Web live view: Export tab** – New "Export" tab (📥) in the bottom navigation bar of the live web dashboard. Provides the same full export functionality previously only available on the /control page: PDF summaries, invoices, Excel export, daily/monthly reports, and ZIP bundles – all with inline preview (PDF iframe, image grid, download links), quick date presets, configurable bundle hours, and loading spinners on buttons. Translated in all 9 languages.

## 11.14.0 - 2026-03-27
### Improved
- **Web export tab: complete redesign** – Export card now spans full width with a two-column layout: date range (with quick-select buttons for Today/Week/Month/Year/All and native date pickers) on the left, invoice & bundle settings on the right. Six action buttons with icons and labels in a responsive grid, each showing a loading spinner during generation.
- **Web export tab: inline preview** – New preview area at the bottom of the export card displays generated PDFs as embedded iframes, images in a clickable grid, and download links in the header for quick access.
- **Web export tab: Excel export** – New "Excel Export" button exports device energy data as `.xlsx` with one sheet per device, optionally filtered by date range.
- **Web export tab: configurable bundle hours** – ZIP bundle hours are now adjustable via an input field (default 48h) instead of being hardcoded.

## 11.13.0 - 2026-03-27
### Improved
- **CO₂ charts: smooth intensity-based gradient coloring** – CO₂ bar charts in Telegram summaries and email/PDF reports now use the same smooth green→yellow→red gradient as the desktop app, colored by actual ENTSO-E grid intensity (g CO₂/kWh) per bar instead of fixed absolute thresholds. Uses configurable green/dirty thresholds from CO₂ settings.

## 11.12.0 - 2026-03-27
### Added
- **Web live view: reactive power display** – Each device card now shows total reactive power (VAR) in the expandable detail section, with a dedicated sparkline chart. Clicking the sparkline opens an enlarged detail chart with per-phase breakdown (L1/L2/L3), just like the existing power/voltage/current charts.
- **Web live view: phase balance indicator** – Multi-phase devices now show a phase balance row displaying each phase's share of total power as a percentage (e.g. L1 33% · L2 35% · L3 32%).
- **Web live view: translated appliance names** – NILM device analysis chips now display properly translated appliance names (e.g. "Refrigerator" instead of raw ID "fridge") using the i18n system for all supported languages.

## 11.11.0 - 2026-03-27
### Added
- **CO₂ plots in Telegram & email reports** – Daily and monthly Telegram summaries now include CO₂ emission bar charts (hourly/daily) when ENTSO-E data is available. Email/PDF reports add a dedicated CO₂ chart page with green→yellow→red color coding by emission intensity.
- **Reusable CO₂ calculation helper** – New `_calc_co2_for_range()` and `_calc_co2_hourly_series()` methods provide a single source of truth for ENTSO-E-weighted CO₂ calculations with automatic static fallback.

### Improved
- **All CO₂ calculations now use ENTSO-E data** – Previously, email reports, Telegram summaries, webhook payloads, per-device breakdowns, standby estimates, and kWh plot labels all used a static 380 g/kWh factor. They now query the ENTSO-E database for real hourly grid intensity and fall back to the static value only when no ENTSO-E data is available. Affected: `_build_email_report_data`, `_build_telegram_summary`, webhook daily/monthly payloads, plots tab CO₂ labels, cost tab CO₂ calculations.
- **CO₂ source indicator** – Telegram summaries now show "(ENTSO-E)" or "(statisch)" next to CO₂ values so users know the data source.

### Removed
- **Dead code cleanup** – Removed 12 unused functions/classes: `export_dataframe_csv`, `OverallReport`, `_draw_device_table` (non-enhanced), `suggest_time_range`, `combine_devices`, `download_file`, `install_update_zip`, `rebuild_hourly`, `oldest_sample_ts`, `oldest_monthly_ts`, `pack_csvs`, `base_fee_year_gross`.

## 11.10.0 - 2026-03-27
### Added
- **Web dashboard: real ENTSO-E CO₂ in costs tab** – The web costs tab now computes CO₂ emissions using actual hourly grid intensity from ENTSO-E instead of a static g/kWh factor. Falls back to the configured static intensity if ENTSO-E is unavailable.
- **Web dashboard: CO₂ heatmap mode** – The web heatmap now offers "g CO₂" as a third unit alongside kWh and €, with a distinct yellow → orange → red colour scheme. Uses real ENTSO-E data with static fallback.
- **README updated** – Documents all new CO₂ features across plots, heatmap, cost tab, and web dashboard.

## 11.9.1 - 2026-03-27
### Added
- **CO₂ bar coloring by intensity** – Bars in the CO₂ plots tab are now colored on a green → yellow → red gradient based on the average grid CO₂ intensity for each time bucket. Uses the existing green/dirty threshold settings.
- **kWh + CO₂ labels above bars** – Each bar now shows both the energy consumption (kWh) and the CO₂ emissions (g/kg) as a two-line annotation above each bar.
- **Custom range controls for CO₂ plot tab** – The CO₂ plots tab now has the same "Last N [hours/days/weeks/months]" input fields and Apply button as the kWh tab.
- **Heatmap: CO₂ display mode** – The heatmap tab now offers "g CO₂" as a third unit alongside kWh and €. Uses a distinct YlOrRd (yellow → orange → red) color scheme. Both the calendar heatmap and the weekday×hour heatmap show CO₂ emissions using real ENTSO-E hourly grid intensity data, with fallback to the static g/kWh factor from pricing settings.

### Improved
- **Cost tab uses real ENTSO-E CO₂ data** – The cost tab now computes CO₂ emissions using actual hourly grid intensity from ENTSO-E instead of a static g/kWh factor. Falls back to the configured static intensity if ENTSO-E is not set up or has no data for the period.

## 11.7.0 - 2026-03-27
### Added
- **CO₂ emissions plot tab** – New "CO₂" sub-tab in Plots joins hourly energy consumption with real-time grid CO₂ intensity data to show actual emissions per device. Supports four granularities (hours, days, weeks, months) with smart default time windows (24h, 30d, 12w, 1y). Bar chart automatically switches between g and kg CO₂ units. Uses the same device notebook, time range controls, theme, and annotation style as existing plot tabs.

## 11.6.0 - 2026-03-27
### Improved
- **CO₂ backfill: retry, skip & gap-fill** – When an ENTSO-E API request fails (e.g. HTTP 503), the service now retries the chunk up to 3 times with increasing backoff (30s, 60s) before skipping it and continuing with the next chunk. Previously a single failure aborted the entire backfill. On subsequent fetches, the service detects gaps (missing hours or hours filled with estimated data) and automatically attempts to reload real data for those ranges. Any hours that remain unfilled after all retries are populated with estimated intensity values (average of surrounding real data, or 400 g/kWh fallback) marked with `source="estimated"` so they are clearly identifiable and will be replaced by real data on the next successful fetch.

### Fixed
- **Version stuck at 11.4.1** – The `__version__` in `__init__.py` (used at runtime by the app, settings, and update checker) was not updated alongside `pyproject.toml` since v11.4.1. Now corrected to 11.6.0.

## 11.5.0 - 2026-03-27
### Added
- **CO₂ tab: "Reset DB" button** – A new button in the CO₂ tab title bar lets the user delete all stored CO₂ intensity data and trigger a complete re-fetch from ENTSO-E. A confirmation dialog prevents accidental resets. After deletion, the background service automatically starts a fresh backfill. Useful when data quality is suspect (e.g. after correcting PSR mappings or bidding zone changes). Button label and dialog text translated into all 9 languages.

## 11.4.1 - 2026-03-27
### Fixed
- **"Check Now" button now refreshes the changelog** – Clicking "Jetzt prüfen" / "Check now" in Settings > Updates only checked for new versions but did not re-fetch the changelog from GitHub. The changelog text widget would only update on app restart or after installing a new version. The button now calls `_updates_on_check_clicked()` which triggers both the version check and a changelog re-fetch.

## 11.4.0 - 2026-03-27
### Added
- **CO₂ tab: "Reload" button** – A button in the CO₂ tab title bar lets the user trigger an immediate data fetch from ENTSO-E without waiting for the next scheduled auto-fetch. Clicking it calls `Co2FetchService.trigger_now()` which wakes the background service instantly. Button label translated into all 9 languages (de, en, es, fr, pt, it, pl, cs, ru).

## 11.3.0 - 2026-03-27
### Fixed
- **Critical: ENTSO-E PSR type mapping was completely wrong** – The `_PSR_NAMES` dictionary in `entsoe.py` mapped every code from B03 onwards to the wrong fuel type. The mapping appeared to have been constructed by skipping B03 (Fossil Coal-derived gas) and then shifting all subsequent codes by one position. Concrete examples of the corruption: B05 (Fossil Hard coal) was labelled `"oil"` and received an oil CO₂ factor (650 g/kWh instead of 820); B08 (Fossil Peat, ~1150 g/kWh) was labelled `"hydro_pumped"` and received a lifecycle factor of 24 g/kWh; B14 (Nuclear, 12 g/kWh) was labelled `"solar"` and received 45 g/kWh; B16 (Solar, 45 g/kWh) was labelled `"wind_offshore"` and received 12 g/kWh. All 20 PSR codes (B01–B20) are now mapped correctly according to the official ENTSO-E API documentation (Table 8).
- **CO₂ emission factors corrected** – Several factors were wrong or missing: `coal_gas` (B03, Fossil Coal-derived gas) added at 700 g/kWh; `hard_coal` (B05) added at 820 g/kWh; `oil_shale` (B07) corrected from 650 → 800 g/kWh; `peat` (B08) corrected from 900 → 1150 g/kWh; `waste` (B17) corrected from 300 → 330 g/kWh; `other` (B20) raised from 300 → 400 g/kWh. Stale internal names (`"coal"`, `"wind"`) removed.

### Added
- **CO₂ tab: Generation Mix table** – A new "Generation Mix – most recently fetched hour" section appears in the CO₂ tab. After any backfill the table is populated automatically and shows each fuel type present in the ENTSO-E response with its MW, percentage share, CO₂ factor (g/kWh), and percentage CO₂ contribution. A footer row shows totals and the resulting intensity (g/kWh) for cross-checking. The mix is also logged line-by-line to the Sync tab during each backfill chunk.
- **`FUEL_DISPLAY_NAMES` dict** – All 20 internal fuel keys mapped to human-readable strings including the ENTSO-E B-code (e.g. `"Wind onshore (B19)"`), exported from `entsoe.py` for use in the UI.
- **i18n**: all new `co2.mix.*` UI strings translated into all 9 languages (de, en, es, fr, pt, it, pl, cs, ru).

## 11.2.0 - 2026-03-27
### Added
- **CO₂ tab: two scrollable data tables for value verification** – Two `ttk.Treeview` tables are now displayed below the heatmap strip so the user can inspect the raw imported numbers:
  - *Table 1 – Loaded CO₂ Intensity Values*: shows all stored hourly intensity rows for the active bidding zone (up to 500 rows, newest first). Columns: Date/Time | CO₂ Intensity (g/kWh) | Source.
  - *Table 2 – CO₂ per Device (last 24 h)*: JOIN of `hourly_energy` × `co2_intensity` on `hour_ts`, one row per device per hour. Columns: Date/Time | Device | kWh | CO₂ Intensity (g/kWh) | CO₂ (g). This lets you verify that the calculation `kWh × g/kWh = g CO₂` is correct.
- **CO₂ intensity values reviewed** – The IPCC lifecycle emission factors and the weighted-average calculation in `entsoe.py` are correct. Germany (DE_LU) typically shows 200–450 g/kWh depending on the generation mix; higher values during periods of high lignite/coal dispatch are expected.
- **i18n**: all new UI strings translated into all 9 languages (de, en, es, fr, pt, it, pl, cs, ru).

## 11.1.8 - 2026-03-27
### Fixed
- **CO₂ tab: historical backfill data never displayed** – `_refresh_co2_tab()` always queried only the last 24 hours (`now − 86400 … now`). When the user ran a backfill for a date range in the past (e.g. Feb 1–8) the query returned zero rows and the tab showed "No data", even though the 168 data points were successfully written to the database. The method now falls back to `db.latest_co2_ts(zone)` whenever the 24-hour window is empty, then queries the 24-hour window ending at that timestamp so any historically-imported data is always displayed.

## 11.1.7 - 2026-03-27
### Fixed
- **ENTSO-E HTTP errors no longer show raw HTML in the UI** – When the ENTSO-E API returns an HTTP error (e.g. 503 Service Unavailable), the error response body (which is an HTML page) was appended to the RuntimeError message and displayed verbatim in the status label. The body is now discarded; only the HTTP status code and reason phrase are included (e.g. `"ENTSO-E API HTTP 503: Service Unavailable"`). The test-connection button also maps 502/503/504 errors to a clean `"ENTSO-E API nicht erreichbar (HTTP 5xx)"` message.

## 11.1.6 - 2026-03-27
### Fixed
- **CO₂ tab: `self.db` AttributeError prevents all data display and writes** – The CO₂ mixin and the backfill button in core referenced `self.db`, which does not exist on the App object (the correct accessor is `self.storage.db`). This caused a silent `AttributeError` on every refresh and every backfill write, meaning data was fetched from ENTSO-E successfully but never written to the database, and the tab always showed "No data". Fixed all five occurrences across `co2.py` (4×) and `core.py` (1×). Added a 60-second periodic auto-refresh timer so the tab updates automatically when background data arrives.

## 11.1.5 - 2026-03-26
### Fixed
- **CO₂ tab: still empty when `co2.enabled` not yet saved** – `_refresh_co2_tab()` previously returned early (showing "No CO₂ data") whenever `co2.enabled = false` in the saved config, even if data had just been imported via the "Backfill now" button. The `enabled` flag correctly controls whether the background fetch service runs auto-fetches — it must not prevent already-stored local data from being displayed. The early-exit guard is removed; the method now always queries the local `co2_intensity` table and shows whatever is available.
- **CO₂ tab: wrong zone after backfill without saving settings** – If the user changed the bidding zone in the dropdown and clicked "Backfill now" before pressing "Save Settings", data was stored under the UI zone (e.g. `AT`) but `_refresh_co2_tab()` queried the saved zone (`DE_LU`), returning an empty result. The method now falls back to the zone currently shown in the UI when the saved-config query returns empty.

## 11.1.4 - 2026-03-26
### Fixed
- **CO₂ tab: data not shown after backfill** – After a successful ENTSO-E backfill the CO₂ tab remained empty. The polling loop now triggers a `_refresh_co2_tab()` call 500 ms after the import completes so charts, live value, and summary cards are populated immediately without a manual tab switch.
- **Settings "Live & Preis": vertical scrollbar** – The settings sub-tab containing language, pricing, TOU, auto-sync, appearance, solar, CO₂, live, and web settings had no scrollbar, causing controls to be clipped on small screens. The content is now wrapped in a `Canvas`+`Scrollbar` scrollable frame that also responds to the mouse wheel while hovered.

## 11.1.3 - 2026-03-26
### Fixed
- **"Backfill now" still silent when settings not yet saved** – The button previously called `svc.trigger_now(force=True)` which ran through the background `Co2FetchService`. The service reads the *saved* config, so if the user had not pressed "Save Settings" after entering the token, `_tick()` returned silently (token empty or `enabled=False`). The button now runs its own background thread and reads the token, zone, and backfill-days directly from the current UI fields — identical to how the "Test Connection" button works — so it always uses what is currently on screen.
- **No visibility into backfill progress in the Sync tab** – Backfill activity (start, each ENTSO-E API chunk, received data point count, errors, and final summary) is now written to the Sync tab's log area. `Co2FetchService` gained a `set_log_callback()` hook wired to `_log_sync()` on startup, so the automatic background service also logs there. The manual backfill button logs via `after(0, …)` to keep all Tkinter writes on the main thread.
- **Silent empty-response failures** – `EntsoeClient.fetch_intensity()` now raises an explicit `RuntimeError` if the API returns an empty body, and logs a warning with the first 300 chars of the response if no `GL_MarketDocument` is found, making unexpected ENTSO-E error documents visible in the application log.

## 11.1.2 - 2026-03-26
### Fixed
- **"Backfill now" button did nothing when data already existed** – `trigger_now()` woke the background fetch service, but `_tick()` immediately returned early because it saw `start_ts >= end_ts` (data was current). The button now passes `force=True`, which resets the fetch window back to `backfill_days` ago so the full historical range is re-imported regardless of what is already in the database.
- **Progress bar never advanced during backfill** – The `Co2FetchService` was writing progress updates into a queue, but nothing on the main thread ever read from it. A `_co2_poll_progress()` loop (rescheduled every 400 ms via `after()`) now drains the queue, updates `ttk.Progressbar` value and the status label with "Importing CO₂ data… day N/M", and resets the bar when the import finishes.
- **Fetch errors not shown to the user** – If a backfill chunk failed, `last_error` was set on the service but never surfaced in the UI. The progress-poll loop now reads `last_error` on completion and displays it in both the progress label and the status label so the user can see what went wrong.
- **`co2.status.importing` translation key added** – New i18n key with day/total placeholders translated into all 9 UI languages (de, en, es, fr, pt, it, pl, cs, ru).

## 11.1.1 - 2026-03-26
### Fixed
- **ENTSO-E API: wrong base URL caused DNS resolution error** – The API base URL was incorrectly set to `https://web.api.entsoe.eu/api` (non-existent host), causing "nodename nor servname provided, or not known" errors on every request. Corrected to `https://web-api.tp.entsoe.eu/api`.
- **ENTSO-E API: bidding zone names not mapped to EIC codes** – The `in_Domain` parameter was sent with human-readable zone names (e.g. `DE_LU`) instead of the required EIC codes (e.g. `10Y1001A1001A83F`). Added a complete `_EIC_CODES` mapping for 40 European bidding zones; unknown zones fall back to passing the raw value.

## 11.1.0 - 2026-03-26
### Added
- **ENTSO-E "Test Connection" button** – New button in the CO₂ settings panel (next to "Backfill now"). Sends a minimal test request to the ENTSO-E API with the currently-entered token and bidding zone, then shows a green "Connection successful ✓" or a red error message ("Token invalid", "API unreachable", etc.) inline below the button. Runs in a background thread so the UI stays responsive. Translated into all 9 UI languages (de, en, es, fr, pt, it, pl, cs, ru).
- **CO₂ import progress bar** – A `ttk.Progressbar` with a status label is now displayed at the top of the CO₂ tab while historical data is being backfilled from ENTSO-E. Shows "Importing CO₂ data… Day 7/30" (translated per language) and advances as each 7-day API chunk completes. Resets and clears automatically when the import finishes. Implemented via the existing queue-drain loop to keep all UI updates on the main thread.

## 11.0.0 - 2026-03-26
### Added
- **CO₂ intensity tab** – New "🌿 CO₂" tab showing real-time and historical grid carbon intensity sourced from the [ENTSO-E Transparency Platform](https://transparency.entsoe.eu/).
  - **Live section**: current grid CO₂ intensity in g CO₂/kWh, colour-coded green / yellow / red against configurable thresholds; per-device CO₂ emission rate (g/h) based on current power draw.
  - **24 h intensity chart**: line chart with fill showing the last 24 hours of grid CO₂ intensity; green and dirty threshold lines overlaid.
  - **Summary cards**: total CO₂ emitted today / this week / this month (in kg) with equivalents – car kilometres driven and trees needed per year to offset – calculated from actual device energy consumption.
  - **24 h heatmap strip**: colour-coded hour-by-hour bar showing green → yellow → red intensity profile for the last 24 hours.
- **ENTSO-E API client** (`services/entsoe.py`) – `EntsoeClient` fetches actual generation per production type (DocumentType A75) for any ENTSO-E bidding zone, parses the XML response, and computes weighted-average CO₂ intensity using standard IPCC lifecycle emission factors (lignite 1100, coal 820, gas 490, oil 650, nuclear 12, hydro 4, wind 11, solar 45, biomass 230 g CO₂eq/kWh). Enforces a 62-second inter-request rate limit.
- **Background fetch service** (`Co2FetchService`) – Daemon thread that periodically fetches new intensity data from ENTSO-E, automatically backfills missing historical hours up to the configured number of days, and stores results in the new `co2_intensity` SQLite table.
- **`co2_intensity` database table** – New SQLite table with columns `hour_ts` (primary key), `zone`, `intensity_g_per_kwh`, `source`, `fetched_at`; EnergyDB gains `upsert_co2_intensity`, `query_co2_intensity`, `latest_co2_ts`, and `oldest_co2_ts` helpers.
- **`Co2Config` dataclass** – New configuration block (`co2` key in `config.json`) with: `enabled`, `entso_e_api_token`, `bidding_zone` (default `DE_LU`), `fetch_interval_hours`, `backfill_days`, `show_green_dirty_hours`, `green_threshold_g_per_kwh` (150), `dirty_threshold_g_per_kwh` (400). Fully wired into `load_config` / `save_config`.
- **CO₂ settings section** – New panel in the Settings tab for configuring the ENTSO-E API token (masked input), bidding zone (dropdown with all ENTSO-E zones), fetch interval, backfill days, green/dirty thresholds, and a "Backfill now" button.
- **Internationalisation** – ~30 new translation keys (`co2.*`) added for all 9 UI languages (de, en, es, fr, pt, it, pl, cs, ru).

## 10.7.1 - 2026-03-26
### Fixed
- **Live view: I_N neutral current plot empty on first load** – The `/api/history` endpoint returned historical sparkline data for power, voltage, and current but omitted the `i_n` field. As a result, the neutral current plot appeared flat until new live readings arrived. The field is now included in every history point so the plot is pre-populated from stored data on first page load.

## 10.7.0 - 2026-03-26
### Changed
- **Updates tab: changelog refreshes on every update check** – Clicking "Check for updates" now also re-fetches `CHANGELOG.md` from GitHub in a background thread, so the changelog viewer always shows the latest remote content before the user decides to install an update.

## 10.6.1 - 2026-03-26
### Fixed
- **Voltage detail chart: L1 shown as dashed line** – The dashed-line style was incorrectly applied to the first series (`si===0`) whenever multiple series were present. For voltage (and phase-power / neutral-current) charts the first series is a phase line, not an aggregate total. The dash is now only applied when the chart actually contains a total/aggregate series (power `w` and current `a` with 3-phase data). All three phase voltage lines (L1, L2, L3) are now drawn as solid lines with equal weight.

## 10.6.0 - 2026-03-26
### Changed
- **Live view: removed Phase Power mini-plot** – The per-phase power (W) sparkline in the device card expand section has been removed.
- **Live view: added Neutral Current (I_N) mini-plot** – A new sparkline showing the neutral conductor current (I_N) is now displayed for 3-phase devices. Clicking the plot opens the zoomable detail chart. Colour: purple (#a855f7). Localised label in all 9 UI languages.
- **Voltage detail chart: phases only** – The zoomable voltage detail chart no longer shows the average/total voltage line. Only the three individual phase voltages (L1, L2, L3) are plotted, giving a cleaner view of per-phase voltage balance.

## 10.5.0 - 2026-03-25
### Summary
Consolidation release grouping all features and fixes from v10.3.0–v10.4.0 into a single tagged version so that the auto-updater picks up the full set of improvements.

### Added
- **Live view: clickable mini-plots with zoomable detail chart** – Clicking any sparkline in a device card opens a full-screen detail chart overlay showing all collected live data. 3-phase devices render L1/L2/L3 as separate coloured lines plus a dashed aggregate total. Supports scroll-wheel zoom, pinch-to-zoom on touch screens, drag-to-pan, auto-scaled Y-axis labels (W/kW, V, A), and a zoom-percentage indicator. Dismissable via ✕ button or backdrop tap. Chart updates live with each polling interval.
- **Changelog viewer on Updates tab** – The Updates tab now contains a scrollable changelog section fetched from GitHub (`raw.githubusercontent.com`) at startup in a background thread. Headings are rendered bold; network errors are shown as a localised message. All 9 UI languages (de, en, es, fr, pt, it, pl, cs, ru) have localised strings.
- **Sync progress bar** – A `ttk.Progressbar` and status label appear in the Sync tab during an active sync, filling 0 → 100 % as chunks are downloaded across all devices. The label shows current device index and chunk count (e.g. "Device 2/3 · Chunk 5/12"). Localised in all 9 languages.
- **Per-device invoice PDFs in monthly e-mail** – When "Attach invoice" is enabled, the monthly e-mail attaches a separate PDF invoice for each configured device. If more than one device is configured, the combined invoice is also attached. Applies to both scheduled send and the manual "Send Now" button.

### Fixed
- **Costs tab: missing kWh on week/month device cards** – WOCHE and MONAT cost cards were missing the kWh sub-value; the frontend template was passing an empty string. The API already returned the data; only the rendering was broken.
- **Invoice PDF: overlapping column headers** – Widened the unit-price column; added a coloured header row, alternating row shading, and highlighted totals band for a professional appearance.
- **Critical: broken auto-update check** – GitHub repository URL in `UpdatesConfig` contained a typo (`robeertm` → `robertm`), causing all update checks to silently fail with a 404.
- **Duplicate `groups` field in `AppConfig`** – Field was declared twice; the redundant declaration was removed.
- **Schedule time validation** – `build_shelly_timespec()` now validates hour/minute range and logs a warning on fallback. The schedule editor shows a localised error if the time is invalid.
- **`ShellyHttp.get/post` crash with `-O` flag or `retries < 1`** – Replaced `assert last_err is not None` with an explicit guard to avoid `TypeError` in optimised Python mode.
- **`DemoState.started_at` shared across instances** – Changed from a module-level `time.time()` default to `field(default_factory=time.time)`.
- **Frequency calculation in `database.py`** – `_get("freq_hz")` was evaluated twice per call; refactored to read each CSV column exactly once.
- **PDF report crash on e-mail send** – `_rl_set_fill`/`_rl_set_stroke` unpacked hex colour strings char-by-char into `setFillColorRGB`, producing too many arguments. Added `_hex_to_rgb` helper.
- **Hourly heatmap day order** – Y-axis inverted so Monday appears at top and Sunday at bottom.

## 10.4.0 - 2026-03-25
### Added
- **Changelog viewer on Updates tab**: The Updates tab now contains a scrollable changelog section at the bottom. On startup it fetches `CHANGELOG.md` directly from the GitHub repository (`raw.githubusercontent.com`) in a background thread and renders it with minimal markdown formatting (headings `#`/`##`/`###` are displayed bold). Network errors (offline, timeout) are shown as a localised error message. All 9 UI languages (de, en, es, fr, pt, it, pl, cs, ru) have localized strings for the section title, loading indicator, and error state.
- **Live view: clickable mini-plots with zoomable detail chart** – Clicking any sparkline in the device card (power W, voltage V, current A, or phase-power) now opens a full-screen detail chart overlay. The detail chart shows all collected live data points for the selected metric and — for 3-phase devices — renders each phase (L1/L2/L3) as a separate coloured line alongside the aggregate total (dashed). The chart supports:
  - **Scroll-wheel zoom** on desktop (zoom in/out centred on the cursor position)
  - **Pinch-to-zoom** on mobile/touch screens
  - **Drag to pan** (mouse or single-finger touch) across the time axis
  - Y-axis with auto-scaled labels (W/kW, V, A), time labels on the X-axis, and a zoom-percentage indicator when zoomed in
  - A colour-coded legend (Total + L1/L2/L3) for 3-phase devices
  - Dismiss by clicking the ✕ button or tapping the backdrop
  The chart updates live as new data arrives from the polling interval.

## 10.3.3 - 2026-03-25
### Fixed
- **Costs tab: missing kWh on week/month device cards** – Per-device cost cards for WOCHE and MONAT showed only the euro amount with no kWh sub-value, while HEUTE and PROGNOSE showed kWh correctly. The frontend template was passing an empty string instead of `fmt(d.week_kwh,3,'kWh')` and `fmt(d.month_kwh,3,'kWh')`. The API already returned these fields; only the rendering was broken.

## 10.3.2 - 2026-03-25
### Added
- **Sync progress bar**: A `ttk.Progressbar` and a status label now appear in the Sync tab while a sync is running. The bar fills from 0 → 100 % as chunks are downloaded across all devices, and the label shows the current device index and chunk count (e.g. "Device 2/3 · Chunk 5/12"). Both are reset to empty once the sync completes. All 9 UI languages (de, en, es, fr, pt, it, pl, cs, ru) have localized strings for the progress states.

### Fixed
- **Invoice PDF: overlapping column headers** – Widened the unit-price column in `export_pdf_invoice()` so that "Einzelpreis"/"Unit Price" no longer overlaps adjacent columns. Added a colored table-header row, alternating row shading, and a highlighted totals band for a professional invoice appearance.

## 10.3.1 - 2026-03-25
### Fixed
- **`ShellyHttp.get/post` crash with Python `-O` flag or `retries < 1`** – Both retry loops used `assert last_err is not None` before `raise last_err`. Python's optimised mode (`-O`) silently disables assertions, turning `raise last_err` into `raise None` which throws `TypeError: exceptions must derive from BaseException` instead of the original network error. The `assert` is replaced with an explicit `if last_err is None: raise RuntimeError(...)`. The loop bounds now also guard against a misconfigured `retries=0` via `max(self.cfg.retries, 1)`.
- **`DemoState.started_at` shared across all instances** – The dataclass field `started_at: float = time.time()` evaluated `time.time()` once at *module import time*, so every `DemoState` instance shared the same timestamp (the time the app was first launched). Changed to `field(default_factory=time.time)` so each instance records its own creation time.
- **Frequency calculation in `database.py` called `_get("freq_hz")` twice** – The previous inline conditional expression evaluated `_get("freq_hz")` twice (once for the truthiness check, once for the value) and used an unreadable immediately-invoked lambda. Refactored to a readable three-line pre-computation that reads each CSV column exactly once.

## 10.3.0 - 2026-03-25
### Fixed
- **Critical: broken auto-update check** – GitHub repository URL in `UpdatesConfig` contained a typo (`robeertm` instead of `robertm`), causing all update checks to silently fail with a 404. The default value in `config.py` is now correct.
- **Duplicate `groups` field in `AppConfig`** – The `groups: List[DeviceGroup]` field was declared twice in the `AppConfig` dataclass (once after `devices` and again after `anomaly`). Python silently kept only the last occurrence, misplacing the field in the serialisation order. The redundant second declaration has been removed.
- **Schedule time validation** – `build_shelly_timespec()` in `scheduler.py` now validates that hour (0–23) and minute (0–59) are in range and logs a warning when falling back to `00:00`, instead of silently producing a wrong cron expression. The schedule editor dialog also validates the time inputs before saving and shows a localised error message (`sched.msg.invalid_time`) if the entered value is not a valid `HH:MM` time.
- **i18n: added `sched.msg.invalid_time`** – New translation key added for all 9 supported languages (de, en, es, fr, pt, it, pl, cs, ru).

## 10.2.0 - 2026-03-24
### Added
- **Per-device invoice PDFs in monthly e-mail**: When "Attach invoice" is enabled, the monthly e-mail now generates and attaches a separate invoice PDF for each configured device (e.g. House, Garage, Office). Each per-device invoice contains only the energy consumption and cost for that single device. If more than one device is configured, the combined invoice (all devices as individual line items) is also attached. This applies to both the scheduled monthly send (`_email_summary_tick`) and the manual "Send Now" button (`_email_send_monthly_now`).

## 10.1.2 - 2026-03-24
### Fixed
- **PDF report crash on e-mail send**: `_rl_set_fill` / `_rl_set_stroke` unpacked hex color strings (e.g. `"#1E6B8C"`) char-by-char into `setFillColorRGB()`, producing 7 + self = 8 arguments and crashing with *"takes from 4 to 5 positional arguments but 8 were given"*. Helper `_hex_to_rgb` added; both helpers now convert hex strings to `(r, g, b)` float tuples before calling reportlab.
- **Hourly heatmap day order (App)**: Weekdays in the weekday × hour heatmap were rendered bottom-to-top (Monday at the bottom, Sunday at the top). Y-axis is now inverted (`ylim(7, 0)`) so Monday appears at the top and Sunday at the bottom.

## 10.1.1 - 2026-03-24
### Fixed
- **PDF reports more compact**: All matplotlib figures reduced to 6×2.5 inches at 110 DPI (mini-charts 5×1.5 / 100 DPI). The overview plot is now embedded directly on page 1 if space permits; per-device mini-plots appear two per row in a 2-column layout.
- **Monthly report – most/least expensive day incorrect**: Daily consumption calculated from power data (`resample("D").mean() / 1000` → kW only, not kWh) corrected. Calculation now uses correct hourly integration: `resample("h").mean() / 1000` → kWh/h, then daily sum.
- **"Attach invoice" not saved**: `email_monthly_invoice_enabled` was missing from `save_config` and `load_config` in `config.py` – the checkbox was always reset to unchecked after restart.
- **Typo**: "Rechnung anhangen" → "Rechnung anhängen" in the German translation.

## 10.1.0 - 2026-03-24
### Added
- **Massively expanded daily report (PDF)**
  - 6 KPI tiles instead of 3: total kWh, cost, CO₂, average power, peak power, peak hour
  - Comparison to the previous day **and** the same weekday of the previous week (with colour-coded +/-%)
  - Expanded device breakdown table with share column (%)
  - Highlights / lowlights: top consumer, most efficient consumer, hour with highest and lowest consumption
  - Page 2: **Stacked 24h bar chart** (each device in its own colour with legend)
  - From page 3: **Per-device section** with mini 24h bar chart, operating hours, Min/Avg/Max kWh/h, average and peak power, share of total consumption

- **Massively expanded monthly report (PDF)**
  - 6 KPI tiles: total kWh, cost, CO₂, daily average, most expensive day, cheapest day
  - Comparison to previous month with absolute and percentage delta
  - **Weekday vs. weekend** average comparison
  - Page 2: **Stacked daily bar chart** (all devices)
  - From page 3: **Per-device section** with mini daily bar chart, Min/Avg/Max kWh/day, trend (Rising/Falling/Stable)
  - Last page: **Top-5 consumer ranking** as a horizontal bar chart + ranking table with kWh and share

- **Improved invoice (PDF)**
  - Sender and recipient are now fully read from `BillingConfig` (name, address, VAT ID, email, IBAN, BIC)
  - Invoice number in format `{Prefix}-{YYYY}-{MM}-001` (configurable via `billing.invoice_prefix`)
  - Due date is automatically calculated from `billing.payment_terms_days`
  - Logo from `billing.invoice_logo_path` is embedded when present

- **New matplotlib helper functions** in `services/export.py`
  - `_DEVICE_PALETTE` – consistent 10-colour palette; each device always gets the same colour
  - `_make_stacked_hourly_chart` / `_make_stacked_daily_chart` – stacked bar charts
  - `_make_device_mini_chart_hourly` / `_make_device_mini_chart_daily` – small per-device charts
  - `_make_top5_bar_chart` – horizontal top-5 bar chart
  - `_draw_device_table_enhanced` – device table with share column (%)

- **`EmailReportData`** extended by 11 new fields (all optional/with defaults for backward compatibility):
  `per_device_hourly`, `per_device_daily`, `peak_hour`, `avg_power_w`, `peak_power_w`,
  `prev_same_weekday_kwh`, `weekday_avg_kwh`, `weekend_avg_kwh`,
  `best_day_date`, `best_day_kwh`, `worst_day_date`, `worst_day_kwh`

- **`_build_email_report_data`** now complete: collects per-device hourly and daily time series,
  computes peak hour, weekday/weekend split, best/worst day, and comparison to the same
  weekday of the previous week

## 10.0.3 - 2026-03-24
### Fixed
- **Critical: PDF email attachments always empty** — `_build_email_report_data` and
  `_build_report_totals` called `storage.query_samples()`, a method that does not
  exist on the `Storage` class. This raised an `AttributeError` for every device,
  which was silently swallowed by the per-device `except` handler, leaving `totals`
  permanently empty and producing blank PDFs. Both functions now correctly call
  `storage.read_device_df(dev.key, start_ts=..., end_ts=...)`.
- **Silent exception swallowing** — PDF generation errors in `_email_summary_tick`,
  `_email_send_daily_now`, and `_email_send_monthly_now` are now logged as
  warnings (with full traceback) instead of being silently dropped.
- **0-byte attachment guard** — email attachment lists now only include files where
  `stat().st_size > 0`, preventing empty-file attachments when PDF generation is
  skipped due to missing data.

### Added
- **Detailed logging** throughout the PDF-report pipeline:
  `_build_email_report_data`, `_build_report_totals`, and all email-send workers
  now emit `INFO`-level log lines showing device count, kWh totals, PDF file size,
  and any per-device errors — making future diagnosis straightforward.

## 10.0.2 - 2026-03-24
### Fixed
- **`_build_email_report_data` DB column names** — corrected column lookup order so
  `total_power` and `energy_kwh` (the actual DB columns) are tried before the
  non-existent aliases `total_act_power` / `total_act` / `energy_wh`.

## 10.0.1 - 2026-03-24
### Fixed
- **`_build_report_totals` DB column names** — same column-name correction applied
  to the fallback totals builder used when the rich `EmailReportData` path is
  unavailable.

## 10.0.0 - 2026-03-24
### Added
- **Rich email PDF reports** — daily and monthly email reports now contain real
  data, professional layout and embedded matplotlib charts instead of a bare header:
  - **Daily report**: Branded header band, KPI tiles (kWh / cost / CO₂), device
    breakdown table with alternating rows, % comparison to previous day, and a
    full-page 24-hour bar chart (peak hour highlighted in amber).
  - **Monthly report**: Same KPI tiles, device table, % comparison to previous
    month, top-5 consumer ranking with share percentages, and a full-page
    per-day bar chart for the entire month.
  - All charts are rendered via matplotlib (Agg backend) and embedded as PNG in
    the PDF; a fallback to the existing plain-text summary is used if no device
    data is available.
- **Invoice attachment for monthly email** — a new checkbox
  "Rechnung anhängen" / "Attach invoice" in the e-mail settings lets users
  automatically attach an A4 invoice PDF (consumption × price, optional VAT)
  to the monthly summary e-mail.
- **`EmailReportData` dataclass** in `services/export.py` carries the full
  time-series payload (hourly kWh, per-day kWh, previous-period totals, CO₂,
  VAT) used by the two new export functions
  `export_pdf_email_daily` / `export_pdf_email_monthly`.
- **`_build_email_report_data`** method in core builds the rich payload
  (including hourly/daily pandas resampling and prior-period comparison) that
  is passed to the new PDF functions.

## 9.11.0 - 2026-03-23
### Improved
- **Web live view: key-value label alignment** — device detail cards now use
  `minmax(100px, auto)` for the label column and a `min-width: 100px` on `dt`
  elements, so U / I / cos φ / Grid frequency / Phase 1–3 / I_N all start at the
  same horizontal position regardless of label length.
- **Web compare tab: smart granularity per preset** — quick-preset buttons now
  automatically select the most meaningful granularity:
  Month → daily (unchanged), Quarter → weekly, Half Year → monthly, Year → monthly.
  A new "Weekly" option is also available in the granularity dropdown for manual use.
  The backend (`_cmp_align_weekly`) aggregates daily data into ISO calendar weeks
  (labelled W01, W02 …).

## 9.10.0 - 2026-03-23
### Fixed
- **Web heatmap: revert GitHub-style redesign** — the yearly calendar heatmap
  is restored to the original Green→Yellow→Red gradient (`ratioColor`) with the
  classic CSS grid classes (`.hm-grid` / `.hm-week`). The GitHub-style 4-level
  green palette, day-of-week side labels, and 13 px cell cap introduced in
  v9.9.0 are removed.
- **Web: bottom navigation still covers content** — `#panes` padding-bottom
  increased to `calc(120px + env(safe-area-inset-bottom, 0px))` to provide
  ample clearance below the last card even on fully-expanded views and iPhone
  home-indicator devices.

### Added
- **Web costs tab: CO₂ display** — each device card in the Costs tab now shows
  a CO₂ section (Today / Week / Month / Forecast in kg) calculated from the
  configured CO₂ intensity (g/kWh, default 380 g/kWh). The section is hidden
  when CO₂ intensity is set to 0.

## 9.9.0 - 2026-03-23
### Fixed
- **Web heatmap: unprofessional appearance** — yearly calendar heatmap redesigned to
  GitHub contribution style: cells capped at 13 px, 3 px gap, 4-level green colour
  scale (light→dark), day-of-week labels (Mon/Wed/Fri) on the left side, and month
  labels correctly aligned with week columns.
- **Web: bottom navigation covers content** — `#panes` padding-bottom now uses
  `calc(80px + env(safe-area-inset-bottom, 0px))` so the last card is never
  hidden under the nav bar even on iPhone with a home indicator.
- **Web compare tab: daily chart never rendered** — the frontend was checking
  `data.series_a` while the API returns `data.values_a`; fixed field names so
  daily/monthly granularity bar charts now display correctly.
- **Web compare tab: "Month" preset shows only total** — the Month quick-preset
  button now automatically uses `gran=daily` so all individual days are plotted
  (matching the desktop app behaviour).
- **Web live view: I_N (neutral current) missing for 3-phase devices** — the
  `/api/state` response now includes the computed neutral current `i_n`; the
  device detail card shows an "I_N (N)" row (in Ampere) when the value is
  non-zero, and it updates on every polling tick.

## 9.8.0 - 2026-03-23
### Fixed
- **Web live view: detail values not updating** — voltage (U), current (I),
  cos φ, frequency, and per-phase values in the expanded device card were only
  rendered once when the card was built; `updateDeviceCard` now refreshes all
  detail `<dd>` elements on every polling tick.
- **Web mobile: slow initial page load** — HTML pages are now served
  gzip-compressed (~75 % smaller) when the browser sends `Accept-Encoding: gzip`.
  All three HTML endpoints (live dashboard, control, plots) are pre-compressed
  at startup for zero per-request overhead.

## 9.7.0 - 2026-03-23
### Fixed
- **Web live view: historical sparklines on page load** — on first open, the
  live tab now pre-populates sparklines with all data already collected by the
  app instead of starting from empty buffers. A new `/api/history` endpoint
  returns the full in-memory store (server-side UNIX timestamps converted to
  JS milliseconds) and `loadHistory()` merges it into `sparkData` on startup.
  The 1 min–2 h timescale selector buttons work correctly with this pre-loaded
  data.
- **Web costs: wrong forecast value** — the "Forecast (Month)" metric card was
  displaying `year_eur` (full-year energy cost) instead of the correctly
  calculated `proj_eur` (month-to-date ÷ elapsed days × days-in-month). The
  formula now matches the desktop app. The card also shows the projected kWh as
  sub-label.
- **Web calendar heatmap: no border + overflow on iPhone** — the yearly calendar
  is now wrapped in a `.card` div (matching the hourly heatmap styling). Cell
  size is calculated from both viewport width and height so both the calendar
  and hourly heatmap fit within the visible area on narrow/short screens
  (e.g. iPhone) without a horizontal or vertical scroll bar. Minimum cell size
  reduced from 10 px to 4 px (calendar) and from 12 px to 8 px (hourly) to
  accommodate small displays.
- **Web heatmap: month labels no longer clipped on narrow screens** — portrait/mobile
  views (width < 500 px) now show single-character month abbreviations (J F M A …)
  via `Intl.DateTimeFormat month:'narrow'`; landscape/wide views show three-character
  abbreviations (Jan Feb Mär …) via `month:'short'`. Font size is reduced to 8 px
  on narrow screens. Span `overflow` changed from `hidden` to `visible` so labels
  can spill into the adjacent empty week columns without being clipped.

### Changed
- **Web compare tab: bar chart always shown** — the comparison bar chart now renders
  for all granularities including "Total". When only aggregate totals are available
  (no per-day/month series), a simple side-by-side 2-bar chart is drawn showing
  Device A vs Device B using the existing canvas `drawBars` function. The daily and
  monthly granularities continue to render the full time-series chart as before.

## 9.5.0 - 2026-03-22
### Fixed
- **Desktop heatmap: empty cells for missing/future days** — calendar cells that
  have no recorded data (including future dates) are now rendered in light grey
  (`#E0E0E0` day / `#333333` night) instead of solid green. Only days with
  actual consumption data participate in the green→yellow→red colour scale.
  Previously all missing days received value `0.0` and were painted green
  (the lowest-value colour of `RdYlGn_r`), making it impossible to distinguish
  "zero real consumption" from "no data yet". Fixed by keeping those cells as
  `NaN` in the grid and applying `cmap.set_bad()` to a neutral grey.

## 9.4.0 - 2026-03-22
### Changed
- **Web dashboard: full i18n** — the web/mobile dashboard now renders in the
  same language as the desktop app (de, en, es, fr, pt, it, pl, cs, ru).
  All UI texts are translated: tab navigation labels, button tooltips, device
  card labels (Voltage/Current/Freq/Phase), costs summary (Today/Week/Month/
  Year/Year proj.), heatmap hourly pattern title, solar field names, compare
  controls and presets, anomaly status badges, loading/error/info messages,
  and the device-order modal header and Done button.
- **Heatmap: locale-aware month and day labels** — month abbreviations and
  weekday names in the calendar and hourly heatmap are now generated via
  `Intl.DateTimeFormat` using the active language instead of being hardcoded
  in German/English.
- **i18n: new `web.dash.*` translation keys** — 31 new keys added for all 9
  supported languages covering the dashboard UI texts listed above.

## 9.3.0 - 2026-03-22
### Changed
- **Heatmap: responsive layout** — both the yearly calendar and the hourly
  pattern (weekday × hour) heatmap now calculate cell size dynamically from the
  available viewport width (`window.innerWidth`), so cells fill the full screen
  on desktop and shrink gracefully on mobile instead of being cut off.
- **Heatmap: full 0–23 hours visible** — the hourly pattern previously appeared
  to show only 0–12 because the fixed 26 px cell width overflowed the card
  without a visible scrollbar on narrow screens; cells are now sized to fit all
  24 columns within the available pane width (minimum 12 px per cell).
- **Heatmap: reduced hour labels** — hour axis now labels every 3rd hour
  (0, 3, 6, 9, 12, 15, 18, 21) instead of every hour, reducing label clutter.
- **Heatmap: German weekday abbreviations** — day labels changed from English
  (Mo/Tu/We…) to German (Mo/Di/Mi/Do/Fr/Sa/So).
- **Heatmap: unified design** — calendar and hourly pattern share the same
  green→yellow→red gradient, 2 px border-radius, `var(--chipbg)` background for
  empty cells, and responsive cell-sizing logic.
- **Heatmap: re-renders on window resize** — a debounced `resize` listener
  reloads the heatmap when the pane is active, keeping the layout correct after
  orientation changes or browser window resizes.

## 9.2.0 - 2026-03-22
### Added
- **Live tab: time scale selector** — six buttons (1min, 5min, 15min, 30min,
  1h, 2h) above the device grid let users choose the visible history window.
  All data points are kept in a JS ring-buffer of up to 2 hours
  (`MAX_HIST_PTS = ceil(7200000 / REFRESH_MS)`); switching scale immediately
  redraws the sparklines using only the points within the selected window.
- **Live detail view: voltage & current sparklines** — expanding a device card
  now shows two additional mini-sparklines (amber for voltage, green for
  current) using a relative y-axis so small fluctuations are visible.
- **Live detail view: phase power sparkline** — three-phase devices additionally
  show a multi-line sparkline (red/blue/green per phase) for per-phase active
  power in the expanded detail section.
### Fixed
- **Device labels not updating after reorder** — after changing device order in
  the Settings modal, the live grid was rebuilt in-place by DOM position without
  re-rendering card content, so device names and power values stayed associated
  with the wrong cards until a full page reload.  `renderLive` now compares the
  first card's DOM id against the expected first device key and triggers a
  complete grid rebuild whenever the order has changed.

## 9.1.0 - 2026-03-22
### Added
- **Live tab: device order & visibility settings** — gear icon (⚙) in the
  header opens a modal panel listing all devices.  Each row has a visibility
  checkbox and ▲/▼ buttons to reorder.  Preferences are persisted in
  `localStorage` (`device_order`, `hidden_devices`) and applied on every live
  render.
### Fixed
- **Web heatmap calendar blank** — the `/api/heatmap` endpoint returns
  `calendar` as a list of `{date, value}` objects, but the JS was reading
  `data.daily` (undefined), so the calendar never rendered.  The frontend now
  converts `data.calendar` into a date-keyed dict before building the grid.
### Changed
- **Heatmap colors green→yellow→red** — web heatmap (calendar and hourly
  pattern) now uses a green→yellow→red gradient (`ratioColor` helper) instead
  of the previous blue scale, giving an intuitive low→high energy indication.
- **Desktop heatmap colormap** — both the calendar and hourly-pattern plots in
  the Tkinter UI now use `RdYlGn_r` (reversed Red-Yellow-Green, i.e. green for
  low, red for high) instead of `YlOrRd`.

## 9.0.3 - 2026-03-21
### Fixed
- **Web UI STILL broken after v9.0.2** — A second `\'`-escaping bug existed in
  `initCompare()`.  The preset buttons were built with:
  `onclick="loadComparePreset(\'' + p[0] + '\')"`.
  Again, `\'` in a Python `"""..."""` string is just `'`, so the rendered JS
  contained `loadComparePreset('' + p[0] + '')` — two adjacent string literals
  without a concatenation operator, which is a JS syntax error.  Because any
  syntax error in a `<script>` block aborts the entire block, the page stayed
  completely non-interactive (same symptom as the v9.0.2 bug).
  Fixed by doubling the backslash (`\\'` → stored `\'`) so the backslash
  survives Python's escape processing and JavaScript sees a properly escaped
  single-quote inside the string.

## 9.0.2 - 2026-03-21
### Fixed
- **Web UI completely blank (all tabs)** — A JavaScript syntax error in the
  BOOT IIFE prevented the entire main script block from executing.  In the
  Python `"""..."""` template string, `\'` is a plain single-quote `'`, so
  the querySelector call rendered as `'.nav-btn[onclick*='' + last + '']'` —
  two adjacent string literals with no operator, which is invalid JS.
  Fixed by using double quotes inside the CSS attribute selector:
  `'.nav-btn[onclick*="' + last + '"]'`.  With the script broken, only the
  hard-coded `class="pane active"` on the Live pane was visible; it was empty
  because `startLive()` / `tick()` never ran, and all other tabs stayed
  `display:none` because `switchPane()` was undefined.

## 9.0.1 - 2026-03-21
### Fixed
- **Live tab blank** — `/api/state` was returning the raw `LiveStateStore`
  snapshot (`{device_key: [...points]}`), but the v9 JS frontend expects
  `{devices: [{key, name, power_w, today_kwh, ...}]}`.  The server-side
  handler now transforms the snapshot into the correct device-list format,
  populating `power_w`, `today_kwh`, `cost_today`, `voltage_v`, `current_a`,
  `pf`, `freq_hz`, `phases` (multi-phase Shellys), and `appliances` (NILM
  chip labels as strings).
- **NILM appliance chips** — appliance objects `{icon, id, conf}` are now
  serialised as `"<icon> <id>"` strings before being sent to the browser, so
  they display correctly instead of `[object Object]`.

## 9.0.0 - 2026-03-21
### Added
- **Complete Web UI rewrite (major).** The mobile web dashboard is now a
  full-featured single-page app (SPA) with a bottom navigation bar matching
  all tabs of the desktop application.
- **6 tabs in the web UI:** Live, Costs, Heatmap, Solar, Comparison, Anomalies.
- **Live tab** — real-time device cards with color-coded power (green/yellow/red),
  sparkline canvas chart, collapsible detail rows (voltage, current, cos φ),
  and NILM appliance chips.  Freeze button in the header.
- **Costs tab** — cost overview per device with today/week/month/year and
  monthly projection, powered by the existing `/api/costs` endpoint.
- **Heatmap tab** — interactive GitHub-style calendar heatmap (daily kWh/€)
  and a 7 × 24 weekday × hour heatmap with color scale.  Device, unit and
  year selectors.  Touch tooltip on tap.  New `/api/heatmap` endpoint.
- **Solar tab** — PV dashboard with feed-in, grid consumption, self-consumption,
  autarky %, PV production, feed-in revenue and cost savings.  Period buttons
  (Today/Week/Month/Year).  New `/api/solar` endpoint.
- **Comparison tab** — period-over-period comparison with device A/B selectors,
  date range inputs, unit (kWh/€) and granularity (total/daily/monthly) toggles,
  quick-preset buttons (month/quarter/half-year/year), grouped Canvas bar chart
  and delta display.  New `/api/compare` endpoint.
- **Anomalies tab** — lists detected anomaly events (type, device, timestamp,
  sigma, description) with an enabled/disabled status badge.  New `/api/anomalies`
  endpoint.
- **Mobile-first design** — bottom navigation bar with emoji icons, min 44 px
  touch targets, works at 360 px viewport width, responsive grid up to 1920 px.
- **Dark/Light mode toggle** with `prefers-color-scheme` auto-detection and
  localStorage persistence.
- **Smooth tab transitions** with fade-in animation.
- **New i18n keys** (`web.tab.*`, `web.no_data`) added for all 9 supported
  languages (de, en, es, fr, pt, it, pl, cs, ru).
- **4 new backend API routes:** `/api/heatmap`, `/api/solar`, `/api/compare`,
  `/api/anomalies` — all backed by new action handlers in `LiveWebMixin`.
### Fixed (from 8.6.1/8.6.2)
- **Heatmap weekday × hour: values too high (sum → mean).** Aggregation
  changed from `sum()` to `mean()` so each cell shows the average hourly
  consumption for that weekday/hour combination.
- **Version string sync.** All version strings now consistently reflect 9.0.0.

## 8.6.2 - 2026-03-21
### Fixed
- **Version inconsistency resolved.** `__init__.py` was not updated when 8.6.1
  was tagged, causing the app to display 8.6.0 while the updater reported 8.6.1
  as available. All version strings (`__init__.py`, `pyproject.toml`) are now
  in sync at 8.6.2.

## 8.6.1 - 2026-03-21
### Fixed
- **Heatmap weekday × hour: values too high (sum → mean).** The
  weekday × hour heatmap was accumulating all occurrences of a given
  weekday/hour slot across the entire year (≈52 values per cell) using
  `sum()`, producing values like 8.8 kWh for a single hour instead of a
  typical ~0.2 kWh.  Changed the aggregation to `mean()` so each cell now
  shows the average hourly consumption for that weekday/hour combination.

## 8.6.0 - 2026-03-21
### Added
- **Heatmap tooltips.** Hovering over a day cell in the calendar heatmap now
  shows a floating tooltip with the date and consumption value
  (e.g. "15.01.2026: 12.4 kWh").  Hovering over a cell in the
  weekday × hour heatmap shows the weekday, time slot, and value
  (e.g. "Mon 14:00–15:00: 0.8 kWh").  Tooltips are rendered as a dark
  `tk.Label` floating over the canvas and disappear when the cursor
  leaves the plot area.  Both heatmaps use `mpl_connect
  ('motion_notify_event')` for zero-dependency, always-available
  interactivity.

## 8.5.0 - 2026-03-21
### Changed
- **Auto-refresh on tab switch.** The Costs, Heatmap, Solar, and Comparison tabs
  now reload their data automatically whenever the user switches to them.  The
  manual "Refresh" button has been removed from all four tabs.
- **Auto-refresh on control changes (Comparison tab).** Changing device, date
  range (Return / focus-out), unit, or granularity in the Comparison tab now
  triggers an immediate refresh without requiring a button click.
- **Heatmap fills full window height.** Both heatmap plots (calendar and
  weekday × hour) now expand to fill all available vertical space instead of
  being constrained to fixed heights in a scrollable container.  The scroll
  container has been replaced with a simple frame so the two sections split the
  available height equally and scale with window resize.

## 8.4.0 - 2026-03-20
### Added
- **NILM appliance detector in the web dashboard.** The live web view now shows
  the top-3 appliance candidates (icon, localised name, confidence dot + %) below
  the metrics grid for each device, updated on every poll cycle.  Uses the same
  `identify_appliance()` engine as the desktop Live tab.  Results are hidden in
  compact/sparkline mode and localised in all 9 supported languages.
- **`/api/state` extended with `_appliances` field.**  The JSON response now
  includes a top-level `_appliances` object (`{device_key: [{icon, id, conf}]}`)
  computed from the latest power reading, so the web frontend can render hints
  without an extra round-trip.

## 8.3.0 - 2026-03-20
### Added
- **NILM-Light appliance detector.** The Live tab now shows a "Possible devices"
  line below the realtime metrics for each Shelly device.  On every new sample the
  current total power (W) is matched against a built-in database of 25 household
  appliance power signatures and the top-3 candidates are displayed with a
  confidence indicator (🟢 ≥ 70 %, 🟡 ≥ 40 %, 🔴 < 40 %) and percentage score.
  A small hint line reminds the user that results are estimates based on typical
  power ranges.
- **`ApplianceSignature` dataclass and `identify_appliance()` function**
  (`src/shelly_analyzer/services/appliance_detector.py`).  Includes signatures for
  refrigerator, freezer, washing machine, tumble dryer, dishwasher, oven, hob,
  microwave, kettle, coffee machine, toaster, iron, hair dryer, vacuum cleaner,
  EV charger, heat pump, instantaneous water heater, hot water boiler, TV,
  PC/gaming PC, laptop, router, LED lighting, air conditioner, and fan.
  Confidence is computed as a linear falloff from the centre of each appliance's
  power range, with a ±5 % tolerance zone at the boundaries (fixed confidence 0.25).
- **i18n for all 9 languages.** New translation keys `live.appliance.title`,
  `live.appliance.hint`, and `appliance.{id}.name` (25 device names) added for
  de, en, es, fr, pt, it, pl, cs, ru.

## 8.2.0 - 2026-03-20
### Added
- **Version history in updater.** The Settings → Updates tab now shows the last 10 GitHub
  releases in a scrollable list. The currently installed version is marked with a "(current)"
  indicator. Users can select any version and click "Install selected version" to install it,
  enabling rollbacks to older releases when needed.
- **Downgrade / reinstall warnings.** Selecting a version older than the installed one shows
  an orange warning. Selecting the currently installed version shows an informational note.
  Versions without a downloadable asset show a "no download available" notice and disable
  the install button.
- **`fetch_releases()` in updater service.** New function queries
  `GET /repos/{owner}/{repo}/releases?per_page=10`, picks the correct platform ZIP asset
  (macOS / Windows / Linux), and returns a typed `ReleaseEntry` list.
- **i18n for all 9 languages.** New translation keys for the version-history section
  (`updates.versions_title`, `updates.current_version`, `updates.current_indicator`,
  `updates.install_selected`, `updates.version_list_loading`, `updates.version_list_empty`,
  `updates.downgrade_warning`, `updates.reinstall_note`, `updates.no_asset_warning`) added
  for de, en, es, fr, pt, it, pl, cs, ru.

## 8.1.1 - 2026-03-20
### Fixed
- **Anomaly detection state not persisted across restarts.** `save_config()` was missing
  the `"anomaly"` key entirely — the enabled flag, notification channels (Telegram / Webhook
  / E-Mail), and all detection parameters were never written back to `config.json`, so every
  restart reset them to defaults.
- **Anomaly detection not auto-started on app launch.** When the detection had been enabled
  during a previous session it is now automatically triggered 500 ms after the Anomalies tab
  is built, matching the persisted `enabled` state.

## 8.1.0 - 2026-03-20
### Added
- **Compare tab: quick-compare buttons.** Four one-click presets ("This vs. Last Month",
  "This vs. Last Quarter", "This vs. Last Half-Year", "This vs. Last Year") automatically
  fill both period A and B date fields and immediately trigger a refresh. Translatable
  labels added for all 9 supported languages (de, en, es, fr, pt, it, pl, cs, ru).
### Fixed
- **Compare tab: EUR unit conversion used wrong config field.** `_refresh_compare` read
  `pricing.price_per_kwh` (non-existent attribute, always resolved to 0.0) instead of
  `pricing.electricity_price_eur_per_kwh`, causing all € values to show as 0.00.

## 8.0.5 - 2026-03-20
### Fixed
- **Compare tab: blank chart when DB range query returns empty rows.**
  `Storage.read_device_df()` fell through to the legacy CSV path whenever a date-range query
  returned zero rows — even for devices fully stored in SQLite.  Because no CSV files exist
  post-migration, the fallback raised `ValueError`, which `_cmp_load_daily` silently swallowed,
  yielding an empty result dict and zero-height bars.
  Fix: when `has_data(device_key)` is True, always return the DataFrame from the DB (empty or
  not) without touching the CSV path.

## 8.0.4 - 2026-03-20
### Fixed
- **Comparison tab showed no data (remaining cases).** `_cmp_load_daily` relied solely on
  `read_device_df` with a timestamp range filter. When `query_samples` returned an empty
  DataFrame for the selected period (e.g. `hourly_energy` / `samples` mismatch), the code
  silently fell back to the CSV path, found no CSV files, caught the `ValueError`, and
  returned `{}` — causing invisible zero-height bars. Fixed by:
  1. **Primary path now uses `query_hourly`** — the pre-aggregated `hourly_energy` table
     is always populated during sync, stores integer `hour_ts` (no datetime-conversion
     issues), and its `kwh` column is guaranteed by `COALESCE(SUM(energy_kwh), 0)`.
  2. **Raw-samples fallback retained** for very old databases where `hourly_energy` was
     never rebuilt.
  3. **Explicit "no data" message** shown in the chart when both periods return empty
     results, instead of invisible zero-height bars.
  4. **Exception logging upgraded** from `logger.debug` to `logger.warning` with full
     traceback in `_cmp_load_daily`, `_refresh_compare`, and `_draw_compare_chart`.

## 8.0.3 - 2026-03-20
### Fixed
- **Responsive tab scaling (Costs, Heatmap, Solar):** Charts in these tabs now correctly rescale when the window is resized. Previously, plots were only rendered at their initial size and did not adapt to window size changes.

## 8.0.2 - 2026-03-20
### Fixed
- **Heatmap: both plots rendered almost entirely yellow** — caused by monthly-aggregate
  rows (containing the full monthly kWh total, e.g. 150 kWh) being mixed into the same
  DataFrame as raw per-sample rows (~0.001 kWh each) by `query_samples()`. The single
  outlier value dominated the colour scale (`vmax ≈ 150`), collapsing all other cells
  to yellow. The weekday×hour heatmap additionally showed exactly one isolated bright
  cell (the month with the highest total mapped to a single weekday/hour bucket).
  **Fix:** `_heatmap_load_df()` now reads from the `hourly_energy` table (per-hour kWh,
  correct scale) instead of calling `read_device_df()`. For compressed historical years
  where hourly data has been purged by the retention policy, it falls back to
  `monthly_energy` and distributes each month's total evenly across all hours of that
  month, keeping the colour scale proportional.

## 8.0.1 - 2026-03-20
### Fixed
- **Heatmap colorbar stacking:** Colorbars no longer accumulate on each refresh. The figure is now fully cleared (`fig.clf()`) before redrawing, preventing legend/colorbar buildup.
- **Comparison mode showing no data:** Fixed timestamp conversion in the comparison tab to handle both timezone-aware and timezone-naive datetime64 columns (same root cause as earlier heatmap bug).
- **Email settings UI labels:** Added all missing `settings.email.*` i18n keys for German and English. Labels previously showed raw key names instead of human-readable text.
- **Duplicate "E-Mail Test" button:** The test button was rendered twice on the same grid cell (row 3, col 5), overlapping the "Send daily now" button. The test button now has its own row.

## 8.0.0 - 2026-03-20
### Added
- **Device Scheduling (⏰ Schedules tab) — Feature 10/10, completing the full feature set.**
  A new `ScheduleMixin` introduces a dedicated "Schedules" tab for automatic timed control of Shelly plugs and switches.
  - **`DeviceSchedule` dataclass** persisted under the `schedules` key in `config.json`:
    - `schedule_id` – local UUID (stable across restarts)
    - `device_key` – references a configured device
    - `name` – human-readable label (e.g. "Hot Water", "Space Heater")
    - `time_on` / `time_off` – HH:MM local time for switching on/off
    - `weekdays` – list of 0–6 integers (0 = Monday … 6 = Sunday)
    - `enabled` – master toggle per schedule
    - `switch_id` – relay/switch index on the device
    - `shelly_id_on` / `shelly_id_off` – Shelly Gen2 Schedule IDs (-1 = local-only)
  - **Shelly Gen2+ RPC integration:** Three new helpers in `io/http.py`:
    - `schedule_list()` — `Schedule.List` RPC
    - `schedule_create()` — `Schedule.Create` RPC (cron timespec, Switch.Set calls)
    - `schedule_delete()` — `Schedule.Delete` RPC
  - **"Push to Device" button:** Converts a local schedule to two Shelly Gen2 cron jobs (one for ON, one for OFF) via `Schedule.Create` and persists the returned Shelly IDs back to `config.json`. Deletes previously pushed jobs before re-pushing.
  - **"Load from Device" button:** Imports schedules stored directly on a Gen2+ device (`Schedule.List`) and creates local `DeviceSchedule` entries linked to the Shelly job IDs.
  - **Local app scheduler (`services/scheduler.py`):** A `LocalScheduler` background daemon thread (30-second tick) that fires `Switch.Set` commands for schedules not pushed to the device (Gen1 devices and locally-only entries). Uses a per-minute fired-set to prevent double-firing.
    - Helper `build_shelly_timespec()` converts HH:MM + weekday list to Shelly cron format ("ss mm hh * * dow").
  - **Schedule editor UI:**
    - Treeview with columns: Name, Device, On-Time, Off-Time, Weekdays, Enabled, Backend (Shelly RPC / App local)
    - **Add / Edit / Delete** buttons with confirmation dialog for deletion
    - Editor dialog: name field, device dropdown, relay ID, on-time, off-time, weekday checkboxes (Mo–Su), enabled toggle
    - Weekdays display: "Daily", "Mon–Fri", "Sat–Sun", or comma-separated day abbreviations
    - Status line showing push/load progress and errors
  - **Full i18n support** in all 9 languages (de, en, es, fr, pt, it, pl, cs, ru) for all labels, buttons, messages, and weekday names.
  - **Backward compatible:** `schedules` array defaults to `[]`; existing `config.json` files load without changes.

## 7.9.0 - 2026-03-20
### Added
- **Device Groups & Aggregation.** Multiple Shelly devices can now be combined into logical groups (e.g. "Apartment 1", "Workshop", "Whole House") and displayed as a single aggregated unit.
  - **DeviceGroup** dataclass persisted under the `groups` key in `config.json`:
    - `name` – display name of the group
    - `device_keys` – list of device keys belonging to this group
  - **Dropdown extension:** The "View" dropdown in the top bar now shows three categories: individual device pages (existing), named groups (prefix `📦`), and a "Total" entry (`🔢 Gesamt / Total`) that aggregates all devices.
  - **UiConfig additions:** Two new fields track the selected view — `selected_view_type` ("page" | "group" | "all") and `selected_view_group` (group name).
  - **Costs tab aggregation:** When a group or "Total" is selected, the costs tab displays an additional aggregate section at the top showing summed kWh, cost (€), CO₂, TOU breakdown, projected month cost, and comparison vs. previous month for all devices in the selection.
  - **Plots / Live tab compatibility:** When a group is selected, the plots and live tabs show the first two devices of the group (consistent with the existing 2-device display limit). The costs tab always aggregates all member devices.
  - **Settings → Groups tab (new subtab):** A dedicated scrollable "Groups" editor in the Settings tab allows creating, editing, and deleting groups. Each group has a name field and per-device checkboxes. Changes are saved to `config.json` and the dropdown is updated immediately.
  - **Telegram summary groups section:** When groups are configured, the Telegram daily/monthly summary now appends a "📦 Groups" section listing each group's total kWh, cost, and share of overall consumption.
  - **Full i18n support** in all 9 languages (de, en, es, fr, pt, it, pl, cs, ru): settings tab name, editor labels (name, devices, add, delete, save), costs aggregate title, and total label.
  - **Backward compatible:** `groups` array is written back to `config.json` on first use; existing configs without this key continue to work with no migration needed.

## 7.8.0 - 2026-03-20
### Added
- **Anomaly Detection (🔍 Anomalies tab).** A new `AnomalyMixin` adds automatic detection of unusual consumption patterns using rolling mean + standard deviation statistics.
  - **Three independent detectors:**
    - **Unusual daily consumption:** Compares each day's total kWh against a rolling N-day baseline (mean ± Nσ). Flags days that deviate significantly with configurable minimum absolute deviation to suppress noise.
    - **Elevated night consumption:** Tracks the ratio of night-time energy (22:00–06:00) to total daily energy over a rolling baseline. Flags days where the night ratio is significantly higher than usual, indicating unexpected standby loads or overnight usage.
    - **Power peak at unusual hour:** Identifies the hour of the daily maximum power draw and compares it to the rolling distribution of typical peak times (using circular distance for 24-hour wrap). Flags peaks that occur at statistically unusual hours.
  - **Statistical foundation:** All detectors use a configurable rolling window (default 30 days) to compute mean and standard deviation. Anomalies are triggered when the deviation exceeds `sigma_threshold` × σ (default 2.0σ).
  - **AnomalyConfig** dataclass persisted under the `anomaly` key in `config.json`:
    - `enabled` – master switch
    - `sigma_threshold` – sensitivity (number of std deviations; lower = more sensitive)
    - `min_deviation_kwh` – minimum kWh deviation to suppress false positives
    - `window_days` – rolling baseline window length
    - `check_unusual_daily`, `check_night_consumption`, `check_power_peak_time` – toggles per detector
    - `action_telegram`, `action_webhook`, `action_email` – notification channels
    - `max_history` – maximum entries retained in the in-memory history log
  - **Anomaly tab UI:**
    - Top bar with title, "Run Detection Now" button, and "Clear history" button.
    - Inline settings panel (enabled toggle, sigma, min deviation, window, check toggles, notification channel checkboxes) – changes are saved to `config.json` immediately.
    - Treeview history log showing: timestamp, device name, anomaly type (translated), value, σ count, and description.
    - Status line showing running/completed state and event count.
  - **Notifications:** When a new anomaly is detected, optional notifications are dispatched via Telegram (`_alerts_send_telegram`), Webhook (`_webhook_send_sync` with structured JSON payload including `event`, `device`, `anomaly_type`, `value`, `sigma`, `description`), and E-mail (`_email_send_sync`).
  - **Full i18n support** in all 9 languages (de, en, es, fr, pt, it, pl, cs, ru).
  - **Backward compatible:** `anomaly` section is written back to existing `config.json` on first run with all defaults; no migration needed.

## 7.7.0 - 2026-03-20
### Fixed
- **Heatmap tab no longer shows blank charts.** The calendar heatmap and weekday×hour heatmap were silently failing because `query_samples()` converts raw SQLite Unix integer timestamps to naive UTC `datetime64` objects. The heatmap helpers called `datetime.fromtimestamp(int(ts))` on those objects, which returns nanoseconds instead of seconds, causing an overflow that the `except` clause swallowed. Fixed by normalizing timestamp columns back to Unix integer seconds immediately after loading in `_heatmap_load_df` (and in `_cmp_load_daily`). The same normalization is applied in the new Comparison tab.

### Added
- **Comparison Mode tab (🔀 Compare).** A new tab (`CompareMixin`) lets users overlay two arbitrary time periods — or two different devices — side-by-side in a grouped bar chart.
  - **Two period pickers:** Period A and Period B each have an independent device selector (Combobox over all configured Shelly devices) and two date entry fields (From / To, accepting YYYY-MM-DD or DD.MM.YYYY).
  - **Default values:** Period A defaults to current year so far; Period B defaults to the full previous year.
  - **Unit toggle:** Switch between kWh and € (uses the configured flat-rate or TOU pricing).
  - **Granularity selector:** Choose Total (single bar pair), Daily (relative day-by-day alignment), or Monthly (relative month index).
  - **Delta summary strip:** Always-visible bold label showing `A: X kWh | B: Y kWh | Δ: +Z kWh (+P%)` above the chart.
  - **Matplotlib bar chart:** Side-by-side grouped bars in blue (A) / orange (B) with full light/dark theme support, automatic x-axis label decimation for dense daily views, and a legend when more than one data point exists.
  - **Full i18n support** in all 9 languages (de, en, es, fr, pt, it, pl, cs, ru).

## 7.6.0 - 2026-03-20
### Added
- **Time-of-Use (TOU) / Multi-Tariff Pricing.** The app now supports time-variable electricity tariffs (peak/off-peak), replacing the single flat rate when enabled.
  - **TouConfig** dataclass with `enabled` flag and a list of **TouRate** entries, each defining a name (e.g. HT/NT or Peak/Off-Peak), price (€/kWh), start hour, end hour (overnight windows supported when end < start), and an optional weekdays-only flag (Mon–Fri).
  - **Default rates:** HT (0.35 €/kWh, 06:00–22:00) and NT (0.22 €/kWh, 22:00–06:00); fully configurable.
  - **Timestamp-based cost calculation:** Each energy interval is matched to the applicable tariff window, enabling accurate cost breakdowns regardless of mix of peak/off-peak consumption. Falls back gracefully to flat rate if TOU is disabled or no rates are defined.
  - **Costs tab breakdown:** Each time-range card (Today, Week, Month, Year) now shows a per-tariff breakdown line, e.g. `HT: 12.34 kWh / 4.32 € | NT: 8.00 kWh / 1.76 €`.
  - **Month projection** and **previous month comparison** are also computed using the TOU cost model.
  - **Telegram & Webhook summaries** include the TOU cost breakdown per tariff name when TOU is active.
  - **Settings UI – TOU editor:** A new "Time-of-Use / Time-variable Pricing (TOU)" section in Settings → main tab allows enabling TOU, adding/editing/removing tariff windows via a Treeview with add/edit/remove buttons and an inline dialog (name, price, start hour, end hour, weekdays-only checkbox).
  - **Persisted in config.json** under the `tou` key with full serialisation/deserialisation, including backward-compatible defaults for existing installations.
  - **Full i18n support** in all 9 languages (de, en, es, fr, pt, it, pl, cs, ru).

## 7.5.0 - 2026-03-20
### Added
- **PV/Solar Integration.** A new "☀️ Solar" tab provides a complete solar energy overview for Shelly setups with a bidirectional grid meter.
  - **Configurable PV meter:** Select the Shelly device at the grid connection point (negative power = export to grid) via Settings → Solar / PV.
  - **Feed-in tariff (Einspeisevergütung):** Configurable €/kWh rate to calculate feed-in revenue.
  - **Automatic metric calculation from bidirectional power readings:**
    - **Einspeisung / Grid feed-in (kWh):** Energy exported to the grid (intervals where power < 0).
    - **Netzbezug / Grid consumption (kWh):** Energy imported from the grid (intervals where power ≥ 0).
    - **Eigenverbrauch / Self-consumption (kWh):** Calculated from other configured Shelly devices (total household consumption minus grid import). Requires at least one other device to be configured.
    - **Autarkiegrad / Self-sufficiency (%):** Self-consumption as a share of total household consumption.
    - **PV-Erzeugung / PV production (kWh):** Estimated total PV output (self-consumption + feed-in).
    - **Einspeisevergütung / Feed-in revenue (€):** Feed-in energy × configured tariff.
    - **Ersparte Kosten / Cost savings (€):** Self-consumed energy × electricity price.
  - **Period selector:** View statistics for Today, This Week, This Month, or This Year.
  - **Daily bar chart:** Visual breakdown of feed-in vs. grid import per day, with full light/dark theme support.
  - **Telegram & Webhook integration:** Solar data (feed-in, grid consumption, self-consumption, autarky, PV production, revenue, savings) is appended to daily and monthly summaries. Webhook payloads also include a structured `solar` sub-object with all numeric metrics.
  - **Full i18n support** in all 9 languages (de, en, es, fr, pt, it, pl, cs, ru).
  - **Graceful degradation:** When no PV meter is configured or no other devices exist, the tab shows informative messages rather than errors.

## 7.1.0 - 2026-03-19
### Added
- **Webhook / Home Assistant Integration.** A new generic HTTP POST webhook system allows sending real-time alarm notifications and scheduled daily/monthly summaries to any HTTP endpoint — fully independent of Telegram.
  - **Configurable URL and custom headers:** Supports arbitrary HTTP headers (as a JSON object), enabling Bearer token auth, API keys, and other authentication schemes.
  - **JSON payload** for all event types: alarms include `device_key`, `device_name`, `metric`, `value`, `op`, `threshold`, `duration_seconds`, `message`, and `timestamp`. Summaries include `period_start`, `period_end`, and the full summary `message`.
  - **Per-type enable/disable:** Alarm webhooks, daily summaries, and monthly summaries can be toggled independently.
  - **Alarm-level webhook action:** Each alert rule has a new "Webhook" checkbox column; when enabled, a webhook POST is fired whenever that rule triggers (requires global webhook alarm toggle to also be on).
  - **Scheduled summaries:** Daily and monthly webhook summaries fire at the configured time (reuses the Telegram daily/monthly time setting), with a grace window to prevent duplicates. State is persisted in `data/webhook_summary_state.json`.
  - **Test button** in settings to verify the webhook URL immediately.
  - **Compatible with:** Home Assistant webhooks, ntfy.sh, Node-RED, Zapier, Make, n8n, generic HTTP listeners, and any service accepting a JSON POST.
  - **Fully i18n-compatible** (German and English, other languages fall back to English via the existing fallback chain).
### Fixed
- **Update checker fails on 3-part versions (e.g. 7.0.0).** The version parser regex only accepted 4-part tags (X.Y.Z.W). Tags like `v7.0.0` were rejected, causing the updater to never find newer releases. Now accepts both 3- and 4-part versions.

## 7.0.0 - 2026-03-19
### Added
- **Consumption Heatmap tab.** A new "Heatmap" tab provides two visualizations:
  - **Calendar heatmap (GitHub-contribution-graph style):** Each day is shown as a colored cell (yellow → red), arranged in a week grid for the selected year. Color encodes daily consumption in kWh or €.
  - **Weekday × Hour heatmap:** A 7×24 grid showing when consumption is typically highest throughout the week. Rows = days of week (Mon–Sun), columns = hours (00:00–23:00).
- **Full i18n support** for the heatmap tab in all 9 supported languages (de, en, es, fr, pt, it, pl, cs, ru), including localized day-of-week abbreviations.
- **Light/Dark theme** integration: both heatmaps respect the global plot theme (Auto/Day/Night) and update on refresh.
- **Interactive controls:** device selector, unit toggle (kWh / €), and year selector with auto-refresh on selection change.

## 6.0.1.12 - 2026-03-19
### Fixed
- **CRITICAL: Gen1 switch toggle crashes with AttributeError.** `ShellyHttp` has no `get_json()` method. The Gen1 relay fallback in `set_switch_state()` called `client.get_json(url)`, causing an `AttributeError` on every switch attempt for Gen1 devices (e.g. Shelly Plug S). Fixed to `client.get(url).json()`.
- **Startup device probe resets `updates` and `demo` settings.** When device changes were detected during the startup probe, `AppConfig` was rebuilt without `updates=` and `demo=`, resetting both to defaults and saving to `config.json`. Demo mode users lost their demo configuration on every launch.
- **UI settings reset after restart (load/save gaps in config.py).** `live_daynight_mode`, `live_day_start`, `live_night_start` were saved to `config.json` but never loaded back. `plot_theme_mode`, `telegram_alarm_plots_enabled`, `telegram_summary_load_w` were loaded but never saved. All 6 fields are now correctly round-tripped.
- **Single-phase EM devices forced to 3 phases.** `phases=1` in `config.json` for an EM device was always overwritten to 3 on load. Single-phase EM configurations are now respected.
- **PDF invoice: lines overflow page margin.** With many invoice line items, there was no page break check per line. Lines are now continued on the next page when `y < 5 cm`.
- **Database: `n_avg_current` backfill processed rows without current data.** The WHERE clause used `COALESCE(x, 0)` which is never NULL, so all rows with `n_avg_current IS NULL` were selected — including rows with no current measurements at all. The condition now checks raw columns directly.

## 6.0.1.11 - 2026-03-18
### Added
- **Database retention policy.** Data older than 2 full calendar years is automatically compressed to monthly aggregates on startup. The current year and the previous year are kept at full resolution (down to the second). Older data is aggregated into a new `monthly_energy` table (kWh, avg/min/max power, per-phase voltage & current, neutral current, grid frequency) and the raw samples are deleted. Queries transparently merge monthly and raw data, so historical plots and cost calculations work seamlessly across all time ranges.

## 6.0.1.10 - 2026-03-17
### Fixed
- **False neutral current alarm on live start.** When live monitoring was restarted, the alert state retained `start_ts` from the previous session. The duration check passed immediately on the first sample, causing a false trigger. Alert state is now cleared when live monitoring starts.

## 6.0.1.8 - 2026-03-17
### Fixed
- **Night mode: white stripes on plot edges.** Canvas widget background color is now set at creation time, eliminating visible white edges on V, A, W, VAR, cos φ, and Hz plots in dark mode.

## 6.0.1.7 - 2026-03-17
### Fixed
- **Night mode: white stripes on plot panel edges.** Set canvas widget background to match the dark theme at creation time instead of only after the first redraw.

## 6.0.1.6 - 2026-03-17
### Fixed
- **N current showing 0 in plots.** Neutral current was not displayed in historical plot data.
- **VAR and cos φ plots empty.** Reactive power and power factor plots showed no data due to a query issue.

## 6.0.1.5 - 2026-03-17
### Added
- **Neutral current in historical plots.** The N current is now shown as a dashed gray line in the Plots tab (A / current charts) for historical data, matching the live view style.
- **Automatic backfill of `n_avg_current` in database.** On startup, any historical samples missing `n_avg_current` are computed from phase currents using the 120° displacement formula and stored permanently.
- **On-the-fly N current computation for plots.** Even without stored `n_avg_current`, the Plots tab computes N from L1/L2/L3 phase currents.

## 6.0.1.4 - 2026-03-16
### Changed
- **Global plot theme setting.** Day/Night theme moved from Live tab quick-controls to Settings → Live & Pricing → Display. Now applies to **all** plots (Live + History/Plots tab). Options: Auto (System), Day (light), Night (dark). Auto detects OS dark mode.
- **Removed per-plot theme toggle** from the Live tab control bar. Theme is now centrally managed in Settings.

### Added
- **History plots: day/night theming.** All kWh bar charts, W/V/A/cosφ/Hz time-series, and phase sub-plots in the Plots tab now respect the global theme setting.

## 6.0.1.3 - 2026-03-16
### Fixed
- **Night mode: grid lines now clearly visible.** Changed grid color from `#444444` (barely visible) to `#AAAAAA` and increased alpha from 0.25 to 0.4 in dark mode. Grid lines are now easy to read against the dark background.
- **Auto theme follows system dark mode.** The "Auto" day/night toggle now detects the OS-level dark mode setting (macOS `AppleInterfaceStyle`, Windows `AppsUseLightTheme` registry, Linux GNOME `color-scheme`) instead of relying solely on time-of-day. Falls back to time-based switching if system detection is unavailable.

## 6.0.1.2 - 2026-03-16
### Added
- **Alarm rules: neutral current (A_N) as trigger metric.** The `A_N` metric is now available in the alarm configuration dropdown (Settings → Devices → Alarms). It calculates the neutral conductor current via the same phasor vector sum used in the live views. Triggers, duration, cooldown, popup, beep, and Telegram notifications all work identically to other metrics.

## 6.0.1.1 - 2026-03-16
### Fixed
- **Web dashboard: neutral current now matches desktop app calculation.** Switched from simplified phasor sum to the full vector calculation with per-phase power-factor angles (`atan2(Q, P)`), identical to the desktop live view.
- **Web dashboard: neutral current shown as dashed gray line in current chart.** The `I (N)` series is now rendered as a dashed gray line (matching the desktop app's `N` series style) alongside the L1/L2/L3 phase current lines for 3-phase devices.

## 6.0.1.0 - 2026-03-16
### Added
- **Web dashboard: neutral conductor current (Neutralleiterstrom).** The live web dashboard now shows the calculated neutral current `I (N)` for 3-phase devices. Computed in real-time via phasor summation from phase currents (120° separation). Displayed between the current and phase balance rows in the KV panel.

## 6.0.0.10 - 2026-03-16

### Added
- **Neutral current & apparent power (3-phase).** For 3-phase devices, the neutral conductor current is now computed via vector sum of the three phase currents, correctly accounting for the phase displacement (cos φ / reactive power) between phases. The calculation uses `I_N = |I_a∠(-φ_a) + I_b∠(-120°-φ_b) + I_c∠(+120°-φ_c)|` where `φ_x = arctan2(Q_x, P_x)`. The result is:
  - Shown in the Live tab status line (Hz row): `N: X.XX A / Y VA`
  - Plotted as a dashed gray line ("N") in the Current (A) live chart
  - Stored in the live time-series buffer (`n_current`) for scrollback
- **Interactive legend toggle on all live plots.** Clicking a legend entry (L1, L2, L3, N) in the Voltage and Current live charts now toggles that series on/off. Hidden series are dimmed in the legend (alpha 0.3). State persists across the 1-second redraw cycle.

## 6.0.0.9 - 2026-03-13
### Changed
- **Release version corrected to 6.0.0.9.** Project metadata, package version strings, example config version, release folder name, and ZIP asset were all aligned from `6.0.0.7` to **`6.0.0.9`**.
- **Live tab: grid frequency remains on its own dedicated status row.** This release keeps the UI improvement introduced in the previous build, but publishes it as the corrected GitHub-ready release version **6.0.0.9**.

## 6.0.0.7 - 2026-03-13
### Changed
- **Live tab: grid frequency now has its own status row.** The desktop Live view previously appended `Hz` to the VAR / cos φ line, which became crowded on 3-phase devices. The Live cards now render a dedicated fourth line for grid frequency (`Netzfrequenz / Grid frequency`) so the status area is easier to scan.

## 6.0.0.6 - 2026-03-10

### Fixed
- **Plots: 1-second axis jitter on Hz / V / A tabs eliminated (root cause).** On macOS/Tk, `<Configure>` events fire not only on genuine widget resizes but also on internal Tk geometry re-layouts triggered by `update_idletasks()` calls (which occur inside `_resize_figure_to_widget`). These spurious events all carry the *same* `(width, height)` as before. The `_on_plots_canvas_configure` handler was reacting to every one of them, scheduling a full matplotlib figure redraw each time. This produced a ~1-2 second jitter loop — most visible on live-data tabs (Hz, V, A) where redraws already happen periodically. The fix: track the last-seen `(width, height)` per canvas widget and skip the redraw entirely when the size has not actually changed. A genuine window resize always delivers a new `(w, h)` pair and will still trigger the correct redraw.

## 6.0.0.5 - 2026-03-10

### Fixed
- **Plots: size jitter every ~1 second eliminated.** `fig.set_size_inches()` was called with `forward=True`, which tells matplotlib to resize the Tk canvas widget to match the figure. This fired a `<Configure>` event on the canvas → `_on_plots_canvas_configure` → `_resize_plots_figures_only` → `_resize_figure_to_widget` → another resize → infinite feedback loop visible as the plot alternating between two sizes every second. Changed to `forward=False` so the figure is fitted into the existing canvas without propagating a resize event back.

## 6.0.0.4 - 2026-03-10

### Added
- **Grid frequency (Hz) support.** The Shelly Pro 3EM measures grid frequency on each phase (`a_freq`, `b_freq`, `c_freq`). The average frequency is now:
  - Extracted in `parse_live_fields()` and stored in the new `LiveSample.freq_hz` field
  - Shown in the Tkinter live view (appended to the VAR/cos φ status line)
  - Shown in the web dashboard KV panel ("Netzfrequenz / Grid frequency")
  - Stored in the SQLite database as the new `freq_hz` column (schema migration is automatic)
  - Available as an **"Hz" tab** in the Plots view (live data fallback applies, same as V/A)
  - Usable in Telegram alerts (metric "Hz")

## 6.0.0.3 - 2026-03-10

### Fixed
- **Per-phase V and A plots now work.** The Shelly EMData CSV uses `a_avg_voltage` / `a_avg_current` (not `a_voltage` / `a_current`). The DB import now maps these to the base columns via fallback, so per-phase voltage and current plots are populated correctly. Auto re-import detects and fixes existing databases.

## 6.0.0.2 - 2026-03-09

### Fixed
- **V/A/VAR/cos φ plots now work with full Shelly EMData CSV data.** The DB schema was missing ~42 columns that the Shelly Pro 3EM EMData CSV format provides (voltage min/max/avg, current min/max/avg, apparent power, reactive energy, neutral current). All columns are now stored and used for plots.
- **Automatic re-import from csv_archive on upgrade.** When the app detects that existing DB data was imported with the old schema (missing voltage/current/apparent power columns), it automatically re-imports the archived CSVs to fill the new columns. No manual action required.
- **VAR and cos φ plots now work.** VAR (reactive power) and cos φ (power factor) are derived from active power (P) and apparent power (S) per phase. The expanded DB schema now includes the apparent power and reactive energy columns needed for this computation.
- **Live data fallback extended to VAR/cos φ.** Previously only V and A would fall back to live polling data when historical data lacked the needed columns. Now VAR, cos φ, and per-phase power also fall back to the in-memory live store (which has pre-computed Q and PF from the device).
- **Dead code removed.** Unreachable `elif` branches for VAR/COSPHI in `_wva_series()` that were shadowed by an earlier branch catching the same metric values have been removed and replaced with a clean post-computation override.

## 6.0.0.1 - 2026-03-09

### Fixed
- **Plots: V/A/per-phase W showed nothing after DB migration.** DB schema columns (a_voltage, a_current, …) were always present in query results even when all values were NULL, preventing the live-data fallback for V/A plots. Now drops all-NULL columns from query results.
- **Float 0.0 treated as missing data.** `or` operator on power readings treated a valid 0 W reading as falsy, silently discarding it. Fixed with explicit `is not None` checks.
- **Transaction safety.** Hourly aggregation update now runs inside the same DB transaction as the sample insert, preventing inconsistent state on crash.
- **Absurd energy values during data gaps.** Added 10-minute cap on sample intervals — gaps longer than that are treated as missing data instead of being integrated.
- **Unsorted timestamps.** `ts_min`/`ts_max` for hourly aggregation now computed from actual data instead of assuming sorted order.
- **DB read errors crash instead of CSV fallback.** `read_device_df()` now catches DB errors and falls back to CSV gracefully.
- **`base_dir` swap leaked stale DB connection.** `ensure_data_for_devices()` now resets the DB instance when switching data directories.
- **`save_meta()` crash on DB error.** Now falls back to JSON file if DB write fails.
- **Migration silently skipped.** `keys` variable could be unbound if auto-import raised before assignment, causing migration to silently fail.

## 6.0.0.0 - 2026-03-09

### Changed
- **CSV → SQLite migration**: All energy data is now stored in a SQLite database (`data/energy.db`) instead of individual CSV files. This dramatically improves read performance for plots, stats, and cost calculations.
- **Automatic migration on first startup**: Existing CSV data is automatically imported into the database. Original CSV files are moved to `data/csv_archive/` as backup.
- **New `EnergyDB` class** (`io/database.py`): Thread-safe SQLite wrapper with WAL mode, per-thread connections, pre-computed energy on insert, and hourly aggregation table.
- **Storage layer rewritten** (`io/storage.py`): `save_chunk()` now writes directly to DB. `read_device_df()` queries DB first with CSV fallback. Device metadata stored in DB.
- **Sync simplified** (`services/sync.py`): Removed `pack_csvs()` — DB handles deduplication via `INSERT OR IGNORE`.
- **Demo data** (`services/demo.py`): Demo generator now checks DB for existing data.

## 5.9.2.60 - 2026-03-08

### Improved
- **Performance & memory optimizations across core modules**:
  - `live.py`: Persistent `ThreadPoolExecutor` — avoids recreating threads every poll cycle and blocking on timed-out HTTP requests. Bounded queues prevent unbounded memory growth.
  - `webdash.py`: `LiveStateStore` uses `deque` (O(1) append) instead of list with O(n) slice. Lock released before JSON serialization to reduce contention.
  - `energy.py`: Removed redundant DataFrame copy on every energy calculation.
  - `csv_read.py`: Timestamp column detection moved to module-level function.
  - `storage.py`: Deduplicated legacy glob results across case variants.

## 5.9.2.59 - 2026-03-08

### Fixed
- **Web cost panel redesigned for proper dark/light visibility**. Cost cards now use layered backgrounds: panel uses `var(--card)`, device sections use `var(--bg)`, inner metric cards use `var(--card)` again — creating visible contrast in both themes. Previously cards used `var(--chipbg)` which was invisible in dark mode.
- Device names shown in accent color with separator line.
- € amounts: large (20px), bold (800), centered, accent color.
- Labels: uppercase, small, muted — matching the KV panel style.
- Refresh button styled as a proper button matching the dashboard controls.
- Proper responsive grid: 4 columns on desktop, 2×2 on phone, 1 column on small screens.

## 5.9.2.58 - 2026-03-08

### Fixed
- **Web cost panel CSS was completely broken**: The `.kv` CSS block was not closed, causing all cost panel classes (`.cost-panel`, `.cost-card`, etc.) to be nested inside `.kv` and therefore invalid. This made the cost panel render as unstyled plain text. Fixed by properly closing `.kv` before the cost CSS. Also fixed the `.kv` block itself which lost its `color` and `margin` properties.
- Cost panel now has proper card styling with rounded borders, uppercase labels, large € amounts in accent color, proper spacing and responsive grid layout matching the device cards above.
- Refresh button uses the same `.navlink` pill style as the theme toggle and other controls.

## 5.9.2.57 - 2026-03-08

### Fixed
- **Web cost panel: mobile responsive layout**. Cost cards now use CSS classes instead of inline styles. On phones (<600px): 2×2 grid for today/week/month/year cards, stacked projection/comparison. On very small screens (<360px): single column. Matches the responsive behavior of the rest of the web dashboard (device cards, plots).

## 5.9.2.56 - 2026-03-08

### Changed
- **Web dashboard: Full cost overview matching desktop app**. The cost panel now shows per 3-phase device: today/week/month/year cards (kWh + €), monthly projection, and previous month comparison (% change). Data is fetched via new `/api/costs` endpoint from CSV history (not just live data). Refreshes every 60 seconds + manual refresh button. Fully theme-aware (dark/light).
- New API endpoint `/api/costs` computes historical energy costs per device and time range.

## 5.9.2.55 - 2026-03-08

### Fixed
- **Web dashboard cost summary: theme support**. The cost overview panel now uses CSS variables (`--card`, `--border`, `--fg`, `--muted`, `--accent`) instead of hardcoded white/gray colors. Correctly adapts to dark and light theme, matching the style of device cards.

## 5.9.2.54 - 2026-03-08

### Fixed
- **Startup crash on Python 3.14**: `LivePoint` dataclass had default-valued fields (`pa`/`pb`/`pc`) before non-default fields (`va`/`vb`/`vc`), which is not allowed. Reordered fields so all non-default fields come first.

## 5.9.2.53 - 2026-03-08

### Added
- **Web dashboard: Phase balance indicator**. The live key-values section now shows phase balance for 3-phase devices (✅/⚠️/❌ with per-phase W breakdown), matching the desktop Live tab.
- **Web dashboard: Cost summary panel**. A new "Cost Overview (today)" section appears below the device cards, showing per-device power (W), kWh today, and cost (€) for all 3-phase devices. Includes a total row when multiple 3-phase devices are present. Updates live with each refresh cycle.
- **Per-phase power data** (`pa`/`pb`/`pc`) added to `LivePoint` and transmitted to the web dashboard for accurate balance calculation.

## 5.9.2.52 - 2026-03-08

### Changed
- **Cost dashboard redesigned**: Now shows only 3-phase devices (3EM, Pro 3EM). Each device gets its own section with today/week/month/year cards, monthly projection, and previous month comparison. Single-phase and switch devices are excluded. Scrollable layout for multiple devices.

## 5.9.2.51 - 2026-03-08

### Fixed
- **Phase balance always showed 0%**: The old calculation divided by 3 phases even when only 1 phase had load (e.g. single-phase consumer on a 3EM). Balance is now only calculated when at least 2 phases are active (>5W). With only 1 active phase, the per-phase power distribution is shown instead (e.g. `W: 1200/0/0`).

## 5.9.2.50 - 2026-03-08

### Added
- **Cost dashboard**: New "Costs" tab with overview cards for today/week/month/year, monthly projection, previous month comparison, and per-device breakdown with bar chart.
- **Phase balance indicator**: Live tab now shows phase symmetry for 3-phase devices (✅ ≥90%, ⚠️ ≥70%, ❌ <70%). Helps detect phase imbalance.
- **Telegram: previous period comparison**: Daily and monthly summaries now include the previous period's consumption and percentage change (📈/📉).
- **PDF logo upload**: Settings → Billing now has a company logo picker (PNG/JPG) that renders top-right on PDF invoices.

### Changed
- i18n: New translation keys for cost tab, phase balance, and logo picker (DE/EN/ES/FR).
- BillingConfig: New field `invoice_logo_path`.
- export_pdf_invoice: New parameter `logo_path`.

## 5.9.2.49 - 2026-03-08

### Added
- **Live cost display**: Live tab and web dashboard now show estimated daily cost in € next to "kWh today" (based on configured gross electricity price).
- **Standby detection in Telegram summaries**: Daily and monthly reports now include a standby base load analysis (10th percentile of power values), projected to kWh/year and €/year.
- **Log rotation**: Log files are now automatically rotated daily and deleted after 30 days. Old log files are cleaned up on startup.

### Changed
- i18n: New translation keys `live.cards.cost_today` and `web.kv.cost_today` for DE/EN/ES/FR.
- Web dashboard: `LivePoint` now includes `cost_today` field.

## 5.9.2.48 - 2026-03-08

### Fixed
- **Critical: Telegram summaries now sync data before sending.** Previously, summaries at 00:00 missed the last hours of data because `_build_telegram_summary()` read stale CSV files without calling `sync_all()` first. New method `_sync_before_telegram_summary()` ensures fresh data for both scheduled sends and "Send now" buttons.
- **Critical: Removed duplicate `_telegram_summary_tick()` implementation (~400 lines).** The method was defined twice; the second definition overwrote the first and bypassed the arm-logic state machine.
- **Removed ~500 lines of dead code** after the `return` statement in `_build_telegram_summary()`.
- Fix: `self.log.warning()` → `logging.getLogger(__name__).warning()` — `self.log` was never defined (`AttributeError`).
- Fix: Shadowed variable `t` in `export_pdf_summary()` — loop variable `for t in totals:` overwrote the imported `t()` translation function. Renamed to `row`.
- Fix: `self.root.after()` → `self.after()` in liveweb.py — `self.root` is not defined.
- Fix: `self._show_msgbox()` → `messagebox.showinfo()`/`showwarning()` — method was never defined.
- Fix: `self._save_settings_devices()` → `self._save_settings()` — method was never defined.
- Fix: `Optional[ReleaseInfo]` → `Optional[Any]` — `ReleaseInfo` type was not imported.

## 5.9.2.47

- Fix invoice PDF export: define totals (net_total/vat_amount/gross_total) for new layout.

## 5.9.2.46 - 2026-02-01
- Fix invoice PDF export: define missing `_fmt_qty` formatter (quantity column).

## 5.9.2.45 - 2026-02-01
- Fix: pyproject.toml formatting (version/description split) so pip install works.

## 5.9.2.44 - 2026-02-01
- Invoice PDF layout improved (address blocks, table alignment, totals).
- Invoice lines now correctly include device + period placeholders.
- Pricing footer VAT percent fixed.

## 5.9.2.43 - 2026-02-01
- Fix: invoice PDF export accepts `device_label` (and prints it in header).
- Fix: PDF invoice export accepts `period_label` again.

## 5.9.2.41 - 2026-02-01
- Fix: invoice PDF export per Shelly: pricing base fee now supports method attributes (no TypeError).
- Improvement: safer numeric pricing retrieval for vat/unit price/base fee.

## 5.9.2.40 - 2026-02-01
- Fix: invoice export period bounds now imports pandas (pd) to avoid NameError.

## 5.9.2.39
- Fix: Invoice PDF per Shelly export is robust again (no silent abort; per-device error logging).

## 5.9.2.37 - 2026-02-01
- Fix: Telegram alarm plots now use live ring-buffer data first (last 10 min), so plots are reliably attached even if CSV lagged.
- Fallback: If live buffer is unavailable, falls back to CSV as before.

## 5.9.2.36 - 2026-01-31
- Fix: updater helper is now spawned detached; app restarts automatically after update on macOS/Linux.

## 5.9.2.35 - 2026-01-31
- Fix: updater helper restarts reliably even if start.command loses executable bit.

## 5.9.2.34 - 2026-01-31
- Fix: after auto-updates on macOS/Linux, start scripts could lose executable permissions. Updater now re-applies chmod +x, clears macOS quarantine, and restarts via /bin/bash.

## 5.9.2.33 - 2026-01-31
- Fix: Telegram alerts were built but never sent; alarms now reliably send notifications (with optional plots).

## 5.9.2.32 - 2026-01-30
- Fix: Telegram daily summary plot hourly bucketing could become all-zero. Now uses `resample()` on a coupled `(timestamp, energy_kwh)` dataframe.

## 5.9.2.31 - 2026-01-30
- Fix: Telegram daily summary kWh hourly buckets now computed from the same filtered energy dataframe.

## 5.9.2.30 - 2026-01-30
- Fix: startup crash (IndentationError) in Telegram kWh series helper.

## 5.9.2.29 - 2026-01-30
- Fix: Telegram daily kWh plot now uses the same timestamp series as the summary.

## 5.9.2.28 - 2026-01-30
- Fix: Telegram daily summary plots no longer become all-zero when energy is computed via `calculate_energy()`.

## 5.9.2.27 - 2026-01-30
- Fix: Telegram daily plot could show 0.00 kWh due to timezone-index mismatch. Indices are now normalized to local tz-naive before reindexing.

## 5.9.2.25 - 2026-01-30
- Fix: Telegram daily kWh plots were still empty while monthly plots worked. Daily bucketing now uses a local-calendar-date filter (Europe/Berlin).
- Fix: Telegram daily summary and plots now derive interval energy from EMData phase Wh columns when present.

## 5.9.2.24 - 2026-01-30
- Fix: daily Telegram summary now always uses previous calendar day (00:00–23:59:59 Europe/Berlin) — including "Send now".
- Fix: daily kWh hourly bars were empty for EMData-style CSVs.

## 5.9.2.22 - 2026-01-30
- Fix: daily Telegram "Send now" now uses current calendar day (00:00..now) so hourly kWh plots are not empty.

## 5.9.2.21 - 2026-01-30
- Fix: Telegram daily summary plots now always attach images (fallback window if "previous day" yields no data).

## 5.9.2.20 - 2026-01-30
- Fix: Telegram kWh series timestamp parsing + robust tz/naive fallback.
- Fix: monthly "Send now" now uses Europe/Berlin timestamps consistently.
- Fix: consistent timezone handling for all Telegram summaries.

## 5.9.2.17 - 2026-01-30
- Telegram daily summary now uses the previous calendar day (00:00–24:00 local) instead of a rolling window.
- Fix: daily summary plots missing on some setups due to timezone/naive timestamp slicing.

## 5.9.2.16 - 2026-01-30
- Telegram summaries are now consistent: daily = last 24h (kWh per hour bar chart), monthly = last 30 days (kWh per day bar chart).
- Plots now include total kWh + total cost in the title.
- Added per-device summary plots for daily + monthly.
- Telegram summary text: per-device lines now include cost.

## 5.9.2.14 - 2026-01-30
- Telegram summaries: daily/monthly kWh plots now use bars and include total kWh + cost in the title.

## 5.9.2.13 - 2026-01-30
- Fix: crash on startup due to IndentationError in Telegram helper methods.

## 5.9.2.12 - 2026-01-30
- Fix: Telegram daily/monthly summary plots were not generated (missing `return`).
- Fix: Telegram send-with-images now reports failures correctly.
- Added: Telegram option to enable/disable alarm plots in alerts.

## 5.9.2.10
- Refactor: split oversized `ui/app.py` into `ui/app_main.py` + mixins for better maintainability.
- Added: Telegram plots as images for alarms (last 10 min V/A/W) and summaries (last 24h kWh / last 30 days kWh).

## 5.9.2.8 - 2026-01-29
- Fix: auto-restart after updates on macOS (ensure executable bits + clear quarantine).

## 5.9.2.6
- Version bump + packaging (start.command/start.sh executable).

## 5.9.2.4
- Fix: update page no longer installs when no newer release is available.
- Fix: prevent stale/slow update checks from overwriting newer results (sequence id).

## 5.9.2.3
- Fix: update page buttons now work (GitHub check used undefined function before).
- Fix: restore missing GUI entrypoint (`run_gui`).

## 5.9.2.1
- Add GitHub-based update checker and optional auto-update.
- Demo Mode: realistic live data with jitter/random-walk and deterministic appliance bursts.
- Demo Mode: generate demo CSV history (7 days) for plots/exports automatically.
- Setup Wizard: option to enable Demo Mode.

## 5.8.14.55
- Fix: setup wizard now persists added devices (AppConfig is frozen).
- Fix: ZIP start scripts ship with executable bits on macOS/Linux.

## 5.8.14.54
- Setup Wizard: Next/Finish auto-add selected devices before validating.

## 5.8.14.53
- Fix: setup wizard Next/Back navigation now works reliably.
- Setup wizard: add manual IP/host entry to add Shellys without discovery.

## 5.8.14.51 - 2026-01-27
- Setup wizard: first-run guided flow (Devices → Telegram optional → Finish).
- Auto-discovery: find Shelly devices via mDNS (zeroconf) and quick local /24 IP scan.
- First-run UX: other tabs stay disabled until at least one device is configured.

## 5.8.14.47
- Live: Day/Night auto mode; plot label/legend colors now switch with theme.

## 5.8.14.44
- Live: add Day/Night filter toggle for live plots (All/Day/Night), persisted in config.

## 5.8.14.40
- Fixed: startup crash due to indentation errors in plot UI helpers.

## 5.8.14.39
- Fixed: plot UI now keeps selected device stable when switching between metric tabs.
- Added: optional ◀/▶ buttons to cycle device pages quickly.

## 5.8.14.38
- Linux support: added `start.sh` (venv + install + run).
- GitHub Actions release workflow: tag `v*` builds ZIP assets and publishes a GitHub Release.

## 5.8.14.37
- Windows start via `start.bat` (creates `.venv`, installs requirements, starts the app).

## 5.8.14.36
- Telegram scheduler: spam protection when enabling + "last attempt" status.

## 5.8.14.35
- Alert triggers fix (alert logic active again).

## 5.8.14.34
- Telegram daily summary (midnight) fix.
