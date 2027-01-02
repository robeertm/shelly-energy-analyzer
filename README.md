<div align="center">

# ⚡ Shelly Energy Analyzer

**Self-hosted energy monitoring, cost tracking and smart automation for 115+ Shelly devices (Gen 1–4).**
No cloud. No subscription. No data lock-in.

[![License: Proprietary – Free to use](https://img.shields.io/badge/license-Proprietary%20%7C%20Free%20to%20use-blue)](LICENSE)
[![Python](https://img.shields.io/badge/python-3.10%2B-blue?logo=python&logoColor=white)](https://www.python.org/)
[![Flask](https://img.shields.io/badge/flask-3.0%2B-black?logo=flask&logoColor=white)](https://flask.palletsprojects.com/)
[![Release](https://img.shields.io/github/v/release/robeertm/shelly-energy-analyzer?logo=github)](https://github.com/robeertm/shelly-energy-analyzer/releases/latest)
[![Last commit](https://img.shields.io/github/last-commit/robeertm/shelly-energy-analyzer?logo=git&logoColor=white)](https://github.com/robeertm/shelly-energy-analyzer/commits/main)
[![i18n](https://img.shields.io/badge/i18n-9%20languages-brightgreen)](#languages)
[![Platforms](https://img.shields.io/badge/platform-Docker%20%7C%20macOS%20%7C%20Linux%20%7C%20Windows-lightgrey)](#quick-start-end-users)

![Hero](docs/screenshots/aurora_desktop_live.png)

</div>

---

> ### ⚠️ Please read before installing
>
> **This project is written with AI assistance.** Code, documentation and this
> README are largely AI-generated and reviewed by a human, not the other way
> round. Treat it as a hobby project, not as audited software.
>
> **It is provided "as is", with no warranty and no liability of any kind** —
> for errors, for wrong numbers, for lost or corrupted data, for damage to
> connected equipment, or for anything that follows from using it. **You use it
> at your own risk.**
>
> Two things deserve saying plainly, because they touch money and real hardware:
>
> - **The figures are estimates, not meter readings.** Consumption, cost, CO2
>   and the tenant sub-metering reports are derived from what the devices
>   report and from the tariff you configure. They are not calibrated,
>   billing-grade measurements. **Do not use them as the sole basis of a
>   utility bill, a tenant settlement or any other claim** — check them against
>   the official meter first.
> - **The automations switch real devices.** PV-surplus control turns boilers,
>   wallboxes and similar loads on and off. Wrong configuration switches the
>   wrong thing; set it up deliberately and watch it before you leave it alone.
>
> Not affiliated with, endorsed by, or supported by Shelly / Allterco. Product
> and brand names belong to their respective owners.


## 🎯 Why Shelly Energy Analyzer?

You bought Shelly EM / 3EM meters. You want to know **how much you spend**, **when you spend it**, and **what to change** — without your data leaving your home and without a monthly bill.

Commercial energy dashboards lock you into subscriptions, truncate history after a few months, ignore your actual tariff, and push you toward proprietary clouds. **Shelly Energy Analyzer** is a single **self-hosted Flask web app** that reads your Shellys directly over LAN and turns their data into 23 real dashboards with real-time cost, real-time CO₂ and real automation.

### What it does that others don't

- 🎨 **A dashboard you'll actually want to leave open** — the Aurora skin puts glass cards
  over an animated circuit whose current is *your* current: the charge travelling behind the
  interface speeds up and changes colour with the live load, from teal at idle to rose at peak.
  Prefer the old look? Settings → Display → Design → Classic. Nothing was removed.
- 🚗☀️ **Charging the car on sunshine costs nothing — and the log says so.** Every other
  charge log multiplies kWh by your tariff. This one asks where the energy actually came
  from: each charge is split into the part that came **from the sun**, **from your battery**
  and **from the grid**, minute by minute, and only the grid part is billed. Open a charge
  and its curve unfolds, the area under it coloured by what was feeding the car at that
  moment — including the case that turns out to be the most common of all, several sources
  at once. Measured on a real installation: **116.60 € → 15.21 €** for the same 90 days.
  [See it](#-where-the-energy-came-from)
- 💰 **Knows your exact tariff** — fixed, time-of-use, dynamic spot market (EU via Energy-Charts / aWATTar, **USA via EIA, Australia via AEMO**), multi-step schedules with future price changes — and shows live € cost per device, per second
- ⚖️ **One rule for every CO₂ figure** — within an hour the house is one bus: every consumed kWh (owner or tenant) carries that hour's mix of grid import (live grid mix), direct PV (panel manufacturing) and battery discharge (what was stored, plus the storage's manufacturing). Feed-in is charged nothing and credited as "avoided in the grid". CO₂ tab, Costs, Plots, heatmap, MQTT and digests all read the same chain, so they always add up
- ☀️ **Solar tab & PV forecast** — where the roof's energy went and what served the house, today hour by hour, 30 days stacked by origin, month by month, battery cycles and round trip, records, season-adjusted economics and CO₂ payback — plus a 7-day PV/battery/grid expectation that calibrates the roof on its own measured output against Open-Meteo irradiance (no panel data needed)
- 🔀 **Energy flow** — an SVG hub diagram of PV, battery, grid, house and every consumer with animated flows, live in watts or per period in kWh
- 🔋 **Battery tab** — the last 24 h of charge/discharge power with the state of charge, a 7-day charge history (measured, once the analyzer has stored it), 30 days stacked by origin against discharge, the rhythm of the day with typical full/empty times, cycles with depth and round-trip efficiency, time spent full or empty, and what the battery earns in euros per month and per year
- 🌱 **Real grid CO₂ intensity** — EU via ENTSO-E (with cross-border flow correction), **rest of the world via Electricity Maps (92 zones across North & South America, Asia, Oceania, Africa and the Middle East)** — never a flat 380 g/kWh average
- 🔮 **Trend + weather CO₂ forecast (6 h ahead)** — per-hour-of-day median of the last 14 days × Open-Meteo wind / sun / temp / rain × per-zone generation-mix profile (150+ zones). Rendered as a dashed continuation of the main CO₂ chart, plus a 6-cell strip with weather icons
- 🧠 **Built-in NILM** — confirmed power steps are paired into runs and classified on size, run length, rhythm and time of day (a fridge is its 20-minute runs around the clock, not its wattage). ~30 built-in device profiles; when nothing fits, the pattern is named honestly with the candidates and their scores
- ☀️ **PV surplus automation** — state machine that switches boilers / wallboxes on when solar excess is available, off when it drops, with priority-ordered consumer list and debounce
- ⏰ **Smart scheduling** — finds the cheapest 1–12 h time block tomorrow from day-ahead spot prices and can push the schedule to a Shelly Gen2 relay automatically
- 🔐 **Password-protected Shellys supported** — Gen 1 (Basic auth), Gen 2 / 3 / 4 Plus / Pro (Digest auth), all on Windows / macOS / Linux. Per-host credentials with auto-detection of the correct scheme; setup wizard and device card prompt for the password whenever a device responds 401
- 🏠 **Native Home Assistant integration** via MQTT auto-discovery — sensors appear automatically, no extra YAML
- 📲 **Install as an app** — one link puts the dashboard on the home screen of an iPhone, iPad or Android phone (and installs it from desktop Chromium); it opens like an app, without browser bars. Android/desktop use the browser's install prompt; on iOS the link shows a short Share → Add to Home Screen guide. Installing as a full app needs HTTPS
- 📱 **iOS & Android home-screen widgets** — iOS via Scriptable (3 sizes), Android/any browser via PWA web widget (`/w`). Configurable profiles: choose which data sections to show (power, cost, spot price, CO₂, charts), filter by device, set refresh interval. Live preview in Settings before deploying
- 🌐 **Full REST API v1** + **InfluxDB line-protocol push** + **Prometheus `/metrics`** for your own stack
- 🔒 **100 % self-hosted** — your energy data never leaves your LAN
- 🆓 **Zero subscription** — no cloud, no accounts, no analytics
- ⬆ **Self-updating** — background thread polls GitHub every hour for new releases; the Live tab shows a one-click banner to install or roll back to any of the last 10 versions, entirely from the browser. The Docker image and the Home Assistant add-on update through their own channel instead — see [Updates](#updates)

### Who it's for

- 🏠 **Home owners** with any Shelly device — EM / 3EM, Plus 1PM, Pro 4PM, Plug S, dimmers, RGBW lights, roller shutters, and 115+ more models (Gen 1 through Gen 4)
- ☀️ **PV / solar prosumers** tracking self-consumption, autarky, feed-in and investment amortisation
- 🏢 **Landlords** needing per-tenant sub-metering and Nebenkostenabrechnung PDFs
- ⚡ **Dynamic-tariff customers worldwide** — Tibber, aWATTar, Ostrom, 1Komma5°, E.ON Spot in Europe; Griddy/Rhythm/ERCOT Retailers in Texas; Amber Electric in Australia; and anyone comparing their fixed contract against live wholesale prices
- 🔧 **Home Assistant / Node-RED tinkerers** pulling metrics into MQTT, InfluxDB or Prometheus
- 📊 **Data nerds** who want raw SQLite access, CSV/PDF/Excel exports and a REST API

---

## ⚡ Quickstart

### 🐳 Docker — one command (recommended)

```bash
curl -fsSL https://raw.githubusercontent.com/robeertm/shelly-energy-analyzer/main/deploy/install.sh | sh
```

That writes a `docker-compose.yml` into `./shelly-energy-analyzer`, pulls the
image (amd64 and arm64 — a NAS, a Raspberry Pi, a Mac) and starts it, together
with a Watchtower that installs new versions every night. Open
`http://<this machine>:8765` and follow the setup wizard. Everything the app
keeps lives in `./shelly-energy-analyzer/data`.

| Option (in front of `sh`) | Effect |
|---|---|
| `SEA_DIR=/volume1/docker/shelly` | install somewhere else (e.g. on a Synology) |
| `SEA_PORT=8080` | another port for the dashboard |
| `SEA_HOST_NETWORK=1` | host network — mDNS discovery of Shellys works (Linux). On the default bridge network, add Shellys by IP address |
| `TS_AUTHKEY=tskey-auth-…` | also reach it over Tailscale (HTTPS); stored in `.env`, readable only by you |

Running it again is safe — an existing `docker-compose.yml` is kept. Prefer
doing it by hand? `docker-compose.yml` and `env.example` are in the
repository root: `docker compose up -d`.

### Without Docker

```bash
git clone https://github.com/robeertm/shelly-energy-analyzer.git
cd shelly-energy-analyzer

# macOS
./start.command

# Linux
chmod +x start.sh && ./start.sh

# Windows
start.bat
```

Open <https://localhost:8765> (Docker: `http://…:8765`) and follow the 12-step setup wizard — pick demo mode for a zero-hardware tour, or connect real Shellys via mDNS, set your tariff, and you're live. Every optional step is skippable.

> **No Shellys yet?** Enable **Demo Mode** in Settings → Advanced to explore the full UI with realistic generated data. Great for seeing what the tool can do before buying hardware.

---

## Screenshots

**Every image on this page comes from simulated data** — the app's own demo mode (Settings →
Demo mode, or the setup wizard's "Try it with demo data"), or the reproducible installation
`scripts/simulate_dataset.py` builds: a 9.8 kWp roof, a 10 kWh battery, a house meter, a tenant
flat, an 11 kW wallbox and a signed grid meter over 60 days, written through the app's own storage
layer. No real installation, meter reading or name appears here.

### Aurora — desktop

<p><img src="docs/screenshots/aurora_desktop_live.png" width="640" alt="Live"><br><sub><b>Live</b> &mdash; The live hero: what the house draws right now, over a circuit board whose charge runs at the speed of that same number — teal and slow when idle, red and fast under load.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_costs.png" width="640" alt="Costs"><br><sub><b>Costs</b> &mdash; Today / week / month / year with per-device breakdown and the month projection.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_heatmap.png" width="640" alt="Heatmap"><br><sub><b>Heatmap</b> &mdash; A year of consumption as a calendar, plus the hour-of-day grid.</sub></p>

<details>
<summary>6 more pictures</summary>

<p><img src="docs/screenshots/aurora_desktop_nilm.png" width="640" alt="NILM"><br><sub><b>NILM</b> &mdash; Appliance signatures learned from the load curve alone.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_goals.png" width="640" alt="Goals"><br><sub><b>Goals</b> &mdash; Streaks, levels and savings targets.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_standby.png" width="640" alt="Standby"><br><sub><b>Standby</b> &mdash; What the house costs while nobody is using it.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_forecast.png" width="640" alt="Forecast"><br><sub><b>Forecast</b> &mdash; Consumption forecast with a confidence band.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_co2.png" width="640" alt="CO2"><br><sub><b>CO₂</b> &mdash; Live grid intensity, the 6 h forecast and the footprint by period.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_calibration.png" width="640" alt="Calibration"><br><sub><b>Calibration</b> &mdash; Meter structure and dated correction factors.</sub></p>

</details>


### ⚖️ One rule for every CO₂ figure

Within an hour the house is one bus: every consumed kWh — owner or tenant — carries that hour's
mix of grid import, direct PV and battery discharge. Feed-in is charged nothing and credited as
*avoided in the grid*. The same chain feeds the CO₂ tab, Costs, Plots, the heatmap, MQTT and the
digests, so they always add up.

<p><img src="docs/screenshots/aurora_desktop_co2_origin.png" width="640" alt="CO2 origin"><br><sub><b>Origin & manufacturing</b> &mdash; Grid, PV (panel manufacturing) and battery (what was stored + storage manufacturing) per period; owner + tenant = house, always.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_solar_days.png" width="640" alt="Solar days"><br><sub><b>The last 24 hours, by source</b> &mdash; The Solar tab's 30 days: PV split into direct use, storage and feed-in, grid import under the line, autarky as a dashed curve.</sub></p>

<table>
<tr><td width="50%" align="center" valign="top"><img src="docs/screenshots/aurora_phone_co2_origin.png" width="150" alt="CO2 phone"><br><sub><b>Phone</b> &mdash; The same table at phone width.</sub></td><td width="50%"></td></tr>
</table>


### ☀️ Solar, energy flow, outlook

<p><img src="docs/screenshots/aurora_desktop_solar.png" width="640" alt="Solar"><br><sub><b>Solar</b> &mdash; From the roof into the house: what the production became and what served the load, autarky, self-consumption, money.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_energy_flow.png" width="640" alt="Energy flow"><br><sub><b>Energy flow</b> &mdash; PV, battery, grid, house and every consumer as one hub — line width is energy, the dots run with the flow; live in watts or per period in kWh.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_forecast_solar.png" width="640" alt="Outlook"><br><sub><b>Solar & storage outlook</b> &mdash; Seven days from the irradiance forecast, calibrated on the roof's own measured yield, then the season's average: PV, import, export, autarky and the month's end.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_solar_surplus.png" width="640" alt="Spare solar power"><br><sub><b>Using spare solar power</b> &mdash; The typical surplus by month and hour from your own measurements, the best three hours of the month, and what running the marked consumers then would save.</sub></p>

<table>
<tr><td width="50%" align="center" valign="top"><img src="docs/screenshots/aurora_phone_solar.png" width="150" alt="Solar phone"><br><sub><b>Solar — phone</b></sub></td><td width="50%" align="center" valign="top"><img src="docs/screenshots/aurora_phone_energy_flow.png" width="150" alt="Flow phone"><br><sub><b>Energy flow — phone</b></sub></td></tr>
</table>

<details>
<summary>1 more picture</summary>

<p><img src="docs/screenshots/aurora_light_solar.png" width="640" alt="Solar light"><br><sub><b>Solar — light</b></sub></p>

</details>


### 🔋 Battery

<p><img src="docs/screenshots/aurora_desktop_battery.png" width="640" alt="Battery"><br><sub><b>Now, 24 h, 7 days</b> &mdash; State of charge, power, today's in/out and the round-trip efficiency; the last 24 h of charge and discharge with the SOC on the right axis; a week of charge history — measured once the analyzer has stored it.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_battery_days.png" width="640" alt="Battery days"><br><sub><b>Day by day, rhythm of the day</b> &mdash; Thirty days of charged-from-the-sun / from-the-grid against discharged with each day's SOC range; the average day hour by hour, and when the battery is typically full or empty.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_battery_cycles.png" width="640" alt="Battery cycles"><br><sub><b>Cycles, use, what it earns</b> &mdash; Full cycles with a per-year estimate, depth of discharge, capacity turnover, time spent full or empty, every detected cycle — and the euros: grid power replaced, feed-in given up, net benefit per month and per year.</sub></p>

<table>
<tr><td width="50%" align="center" valign="top"><img src="docs/screenshots/aurora_phone_battery.png" width="150" alt="Battery phone"><br><sub><b>Phone</b></sub></td><td width="50%"></td></tr>
</table>

<details>
<summary>3 more pictures</summary>

<p><img src="docs/screenshots/aurora_light_battery.png" width="640" alt="Battery light"><br><sub><b>Light</b></sub></p>

<p><img src="docs/screenshots/aurora_desktop_plots.png" width="640" alt="Plots"><br><sub><b>Plots</b> &mdash; One row per device, its metrics side by side.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_settings.png" width="640" alt="Settings"><br><sub><b>Settings</b> &mdash; Every option the app has, including the skin picker, one group per page (each group has its own link; <i>Show all</i> brings back the long page).</sub></p>

</details>


### ☀️ Where the energy came from

The EV log does not multiply kWh by a tariff. It reconstructs, from the grid meter, the PV
series and the battery, **what was feeding the car at every minute** — and charges only what
was bought.

<p><img src="docs/screenshots/aurora_desktop_ev_log.png" width="640" alt="EV log"><br><sub><b>Charge log</b> &mdash; Solar / battery / grid for the window, what it cost, and what it would have cost bought entirely from the grid. Every charge carries its own three-colour bar and a *Surplus charge* badge when almost nothing was bought.</sub></p>

<p><img src="docs/screenshots/aurora_desktop_ev_curve.png" width="640" alt="Charge curve"><br><sub><b>One charge, unfolded</b> &mdash; The curve of one charge, the area under it stacked by source: the sun carries it, the battery takes over as the sun drops, and the grid finishes the job. Hover for the exact kW per source at that minute; below it, how long each source actually ran.</sub></p>

<p><img src="docs/screenshots/aurora_light_ev_log.png" width="640" alt="EV log light"><br><sub><b>Light</b></sub></p>

<table>
<tr><td width="50%" align="center" valign="top"><img src="docs/screenshots/aurora_phone_ev_log.png" width="150" alt="EV log phone"><br><sub><b>Phone</b></sub></td><td width="50%" align="center" valign="top"><img src="docs/screenshots/aurora_phone_ev_curve.png" width="150" alt="Charge curve phone"><br><sub><b>Phone — curve</b></sub></td></tr>
</table>


Set it under **Settings → EV Charging → Surplus charging**: *detect automatically* (default),
*always split by source*, or *off*. A charge the meters did not cover keeps the full tariff
and says so — an unmeasured charge is never presented as free sunshine.

### Aurora — light

Catppuccin Latte, not an inverted dark theme: its own palette, with accents darkened enough to
hold contrast on a pale ground.

<p><img src="docs/screenshots/aurora_light_live.png" width="640" alt="Live light"><br><sub><b>Live</b></sub></p>

<p><img src="docs/screenshots/aurora_light_costs.png" width="640" alt="Costs light"><br><sub><b>Costs</b></sub></p>


### Aurora — phone

<table>
<tr><td width="50%" align="center" valign="top"><img src="docs/screenshots/aurora_phone_live.png" width="150" alt="Live"><br><sub><b>Live</b></sub></td><td width="50%" align="center" valign="top"><img src="docs/screenshots/aurora_phone_costs.png" width="150" alt="Costs"><br><sub><b>Costs</b></sub></td></tr>
<tr><td width="50%" align="center" valign="top"><img src="docs/screenshots/aurora_phone_heatmap.png" width="150" alt="Heatmap"><br><sub><b>Heatmap</b></sub></td><td width="50%" align="center" valign="top"><img src="docs/screenshots/aurora_phone_goals.png" width="150" alt="Goals"><br><sub><b>Goals</b></sub></td></tr>
</table>


### Classic

The design shipped up to v16.70, still selectable in **Settings → Display → Design**. With the
skin off the dashboard is byte-for-byte what it was — this is not a compatibility mode.

<p><img src="docs/screenshots/classic_desktop_live.png" width="640" alt="Classic"><br><sub><b>Classic live</b></sub></p>


<details>
<summary>More classic screenshots (desktop and phone, light and dark)</summary>

<p><img src="docs/screenshots/desktop_01_live.png" width="640" alt="Live"><br><sub><b>Live</b></sub></p>

<table>
<tr><td width="50%" align="center" valign="top"><img src="docs/screenshots/desktop_02_costs.png" width="150" alt="Costs"><br><sub><b>Costs</b></sub></td><td width="50%"></td></tr>
</table>

<p><img src="docs/screenshots/desktop_03_heatmap.png" width="640" alt="Heatmap"><br><sub><b>Heatmap</b></sub></p>

<table>
<tr><td width="50%" align="center" valign="top"><img src="docs/screenshots/desktop_05_weather.png" width="150" alt="Weather"><br><sub><b>Weather</b></sub></td><td width="50%" align="center" valign="top"><img src="docs/screenshots/desktop_06_co2.png" width="150" alt="CO2"><br><sub><b>CO₂</b></sub></td></tr>
</table>

<p><img src="docs/screenshots/desktop_07_anomalies.png" width="640" alt="Anomalies"><br><sub><b>Anomalies</b></sub></p>

<table>
<tr><td width="50%" align="center" valign="top"><img src="docs/screenshots/desktop_14_nilm.png" width="150" alt="NILM"><br><sub><b>NILM</b></sub></td><td width="50%" align="center" valign="top"><img src="docs/screenshots/desktop_04_plots.png" width="150" alt="Plots"><br><sub><b>Plots</b></sub></td></tr>
</table>

<details>
<summary>12 more pictures</summary>

<p><img src="docs/screenshots/desktop_08_forecast.png" width="640" alt="Forecast"><br><sub><b>Forecast</b></sub></p>

<p><img src="docs/screenshots/desktop_09_standby.png" width="640" alt="Standby"><br><sub><b>Standby</b></sub></p>

<p><img src="docs/screenshots/desktop_10_energy_flow.png" width="640" alt="Energy Flow"><br><sub><b>Energy Flow</b></sub></p>

<p><img src="docs/screenshots/desktop_12_goals.png" width="640" alt="Goals"><br><sub><b>Goals</b></sub></p>

<p><img src="docs/screenshots/desktop_11_compare.png" width="640" alt="Compare"><br><sub><b>Compare</b></sub></p>

<p><img src="docs/screenshots/desktop_13_schedule.png" width="640" alt="Schedule"><br><sub><b>Schedule</b></sub></p>

<p><img src="docs/screenshots/desktop_16_tariff.png" width="640" alt="Tariff"><br><sub><b>Tariff comparison</b></sub></p>

<p><img src="docs/screenshots/desktop_15_export.png" width="640" alt="Export"><br><sub><b>Export</b></sub></p>

<p><img src="docs/screenshots/desktop_17_control.png" width="640" alt="Control"><br><sub><b>Control</b></sub></p>

<p><img src="docs/screenshots/desktop_18_sync.png" width="640" alt="Sync"><br><sub><b>Sync</b></sub></p>

<p><img src="docs/screenshots/desktop_19_settings.png" width="640" alt="Settings"><br><sub><b>Settings</b> &mdash; The Notifications group on its own page</sub></p>

<p><img src="docs/screenshots/desktop_01_live_detail.png" width="640" alt="Live detail"><br><sub><b>Live (chart zoom)</b></sub></p>

</details>


Mobile:

<table>
<tr><td width="50%" align="center" valign="top"><img src="docs/screenshots/mobile_01_live.png" width="150" alt="Live"><br><sub><b>Live</b></sub></td><td width="50%" align="center" valign="top"><img src="docs/screenshots/mobile_02_costs.png" width="150" alt="Costs"><br><sub><b>Costs</b></sub></td></tr>
<tr><td width="50%" align="center" valign="top"><img src="docs/screenshots/mobile_03_heatmap.png" width="150" alt="Heatmap"><br><sub><b>Heatmap</b></sub></td><td width="50%" align="center" valign="top"><img src="docs/screenshots/mobile_08_forecast.png" width="150" alt="Forecast"><br><sub><b>Forecast</b></sub></td></tr>
<tr><td width="50%" align="center" valign="top"><img src="docs/screenshots/mobile_09_standby.png" width="150" alt="Standby"><br><sub><b>Standby</b></sub></td><td width="50%" align="center" valign="top"><img src="docs/screenshots/mobile_10_energy_flow.png" width="150" alt="Energy Flow"><br><sub><b>Energy Flow</b></sub></td></tr>
</table>


</details>

### Install as an app (iPhone, iPad, Android, desktop)

<table>
<tr><td width="33%" align="center" valign="top"><img src="docs/screenshots/app_icon.png" width="110" alt="App icon"><br><sub><b>App icon</b></sub></td><td width="33%" align="center" valign="top"><img src="docs/screenshots/app_install_phone_link.png" width="150" alt="Install link"><br><sub><b>"Install as app" link at the end of the Live tab</b></sub></td><td width="33%" align="center" valign="top"><img src="docs/screenshots/app_install_phone_guide.png" width="150" alt="iOS guide"><br><sub><b>iPhone / iPad guide</b></sub></td></tr>
</table>

The dashboard is an installable web app: it opens from the home screen like an app, without browser bars.

- **Android and desktop Chromium (Chrome, Edge, Samsung Internet):** the link at the end of the Live tab triggers the browser's own install prompt.
- **iPhone and iPad:** Apple offers no install API, so the link opens a short guide: Share, *Add to Home Screen*, *Add* (on iPad the Share button is at the top of the screen).
- The link only shows while the page is not yet running as an app; "x" hides it for good. Texts follow the app language.
- The one-click install on Android and desktop needs **HTTPS** (browsers only offer it on a secure context); over plain http Android shows the same guide. The login session lives in the app's own storage on iOS, so a token-protected installation asks for the token once inside the installed app.
- Manifest `/manifest.webmanifest`, icons under `/app-icons/`, a pass-through service worker `/sw.js` (live data is never cached).

### Widgets (iOS Scriptable / Android PWA)

<table>
<tr><td width="50%" align="center" valign="top"><img src="docs/screenshots/widget_web.png" width="150" alt="Web widget"><br><sub><b>Web widget (`/w`)</b></sub></td><td width="50%"></td></tr>
</table>


The iOS Scriptable widget shows the same figures in three sizes (small, medium, large).

Android / any browser: open `/w` and add to home screen — no app required.

---

## Key Features

### 🎨 Two designs, one click apart

- **Aurora** (default since v16.71.0) — Catppuccin palette, glass cards, a floating navigation
  rail, tabular figures, and a **live hero** above the device cards: what the house is drawing
  right now on a banded gauge, next to today's energy, today's cost, the solar share and the
  biggest consumer.
- **The background is the house's own current.** Conductors with 45° elbows, junction nodes and
  charge travelling along them — the rate, the brightness and the hue all come from the live
  draw. At night it is nearly still; when the oven goes on it comes alive. A mains waveform
  along the bottom edge grows with the same number.
- **Classic** — the flat card design shipped up to v16.70, unchanged and still selectable in
  **Settings → Display → Design**. It is not a compatibility mode: every rule of the new skin is
  scoped to an attribute the classic page never carries, so with the skin off the dashboard is
  byte-for-byte what it was.
- Both designs have a **light and a dark variant** (Catppuccin Mocha and Latte), and the existing
  Theme setting keeps working across both.
- Kind to the machine it runs on: at most about 30 draws a second whatever the refresh rate of the
  display, capped pixel ratio, paused in a background tab, no backdrop blur in Firefox (firmer glass
  instead), and no motion at all when the system asks for `prefers-reduced-motion`.

### 📊 Live Monitoring
- Real-time power, voltage, current and **grid frequency (Hz)**
- **Neutral conductor current (I_N)** for 3-phase devices — computed via phasor vector sum with per-phase power-factor angles
- 1-phase and 3-phase devices (L1 / L2 / L3 + total)
- Live cost display (kWh x configured price)
- Phase balance indicator for 3-phase devices (detects imbalance)
- Interactive legend toggle on live plots (click L1/L2/L3/N to show/hide)
- Day / Night / Auto theme switching — all tabs and charts respect the selected theme
- **Rolling 2 h history survives restarts and in-app updates** — the live buffer is snapshotted every 30 s and restored on startup, so the chart comes back fully populated instead of refilling from scratch
- **Tariff schedule** — define future price changes with start dates; the app automatically uses the correct price for any date range

### 💰 Cost Dashboard
- Dedicated "Costs" tab with today / week / month / year overview
- Monthly cost projection based on current usage
- Previous month comparison (% change)
- Per-device breakdown with cost share and bar chart
- **Solar-aware energy balance** — with a PV and/or grid source configured, an **Energy balance** table breaks down each period into PV production, self-consumption, grid import, feed-in, battery discharge and self-sufficiency (kWh), then the money: grid drawn, feed-in earned, self-consumption saved, and the **net electricity cost** (grid drawn − feed-in earned). A separate **tenant (billed)** line prices any configured tenant sub-circuits at the full consumer tariff. Derived generically from the configured grid meter, PV/battery series and tenant device keys, so it works with any inverter/battery — Shelly-measured or bridged in via the external PV source.
- **CO2 tracking with real grid data** — per-device CO2 footprint (Today / Week / Month / Year / Forecast in kg) using real hourly grid intensity. **EU** via ENTSO-E (EIC bidding zones + cross-border flow correction), **rest of the world** via Electricity Maps (92 global zones — USA CAISO/ERCOT/ISO-NE/NYISO/PJM/MISO, all Canadian provinces, Mexico, Brazil regions, Argentina, Chile, Japan by region, South Korea, Taiwan, China, India, Indonesia, Australia NEM, NZ, South Africa, Israel, Turkey, UAE, Saudi Arabia, …). Falls back to a configurable static intensity (g/kWh) if neither provider is configured.
- **Embodied CO₂ / solar footprint** — self-consumed PV and battery output are not zero-carbon: the CO₂ tab shows the **embodied** (manufacturing) emissions of the panels and cells amortised over their output, the net footprint and effective intensity (g/kWh), and the CO₂ **avoided by solar** versus buying the same energy from the grid. Lifecycle factors are configurable (default 40 g/kWh for PV, 60 g/kWh for battery throughput).
- **Dynamic spot price comparison** — shows what each period would cost with a dynamic tariff (EPEX Spot + configurable markup + VAT) alongside your fixed tariff; orange-highlighted delta per card
- **24h spot market price chart** — rolling bar chart with colour-coded bars (green = cheap, red = expensive) and fixed-price reference line; shown in both desktop and web dashboard

### ⚡ Dynamic Spot Market Prices — Worldwide
- **Automatic price import** from free public APIs — provider is auto-selected based on the chosen bidding zone:
  - 🇪🇺 **Europe** — Energy-Charts (Fraunhofer ISE, 15-min resolution from Oct 2025) and aWATTar (hourly, history from 2015). 45 bidding zones: DE-LU, AT, CH, BE, BG, CZ, DK1/DK2, EE, ES, FI, FR, GB, GR, HR, HU, IE, IT (7 regions), LT, LV, ME, MK, NL, NO1–NO5, PL, PT, RO, RS, SE1–SE4, SI, SK. **No API key needed.**
  - 🇺🇸 **USA** — [EIA open data](https://www.eia.gov/opendata/) wholesale daily LMP per NERC region: `US-CAL`, `US-CAR`, `US-CENT`, `US-FLA`, `US-MIDA` (PJM), `US-MIDW` (MISO), `US-NE` (ISO-NE), `US-NW` (BPA), `US-NY` (NYISO), `US-SE`, `US-SW`, `US-TEN`, `US-TEX` (ERCOT). Free API key required (register at eia.gov/opendata/register.php).
  - 🇦🇺 **Australia** — AEMO NEM dispatch feed: `AU-NSW`, `AU-QLD`, `AU-SA`, `AU-TAS`, `AU-VIC`. **No API key needed.**
- **Automatic currency conversion** — USD and AUD prices are converted to EUR/MWh via daily ECB rates so all cost math and dashboards work unchanged regardless of which region you're in.
- Background service backfills from oldest measurement timestamp, auto-dispatches by zone prefix — you pick a zone, the app picks the right provider.
- Configurable markup (default 16 ct/kWh net) covering grid fees, taxes, and supplier margin
- VAT toggle — apply your configured VAT rate on top of spot price + markup
- **Plots sub-tab "Dyn. Preis"** — grouped bar chart comparing fixed vs. dynamic tariff costs per hour/day/week/month
- **Compare tab "vs. Dynamic Tariff"** — one-click toggle to compare your fixed tariff against spot prices for any period
- **Negative wholesale hours are visible** — the spot-price chart renders bidirectional bars (positive bars grow up from a zero line, negative ones hang below in a distinct purple), so the "you earn money" slots on a dynamic tariff are obvious at a glance. Cost math passes negative prices through 1:1, in line with how Tibber / aWATTar bill them

### 💱 Time-of-Use (TOU) Tariffs
- Define multiple time-based price windows (peak, off-peak, etc.) by hour range, optionally for weekdays only; the first window that matches the hour wins, and a window with the same start and end hour covers the whole day
- With TOU on, two prices follow the active window: the current price published over MQTT (`tariff_price_eur_kwh`, which Home Assistant's Energy dashboard can use) and the live part of today's cost on the Costs tab (energy since the last synced hour). The other Costs-tab totals, reports and invoices use the price from Settings → Pricing & tariff
- TOU windows use the local time of the app. In Docker, set `TZ` to your time zone (for example `TZ=America/Chicago`)

#### US utility rates (URDB)
In Settings → Pricing & tariff, the optional block **US utility rate (URDB)** loads your rate from the OpenEI [Utility Rate Database](https://apps.openei.org/IURDB/):

1. Enter your address or ZIP code (or leave it empty to use the latitude/longitude from Settings → Weather) and click **🔍 Find rates**. The list shows the residential rates in effect today, grouped by utility; it includes the utilities within 5 miles.
2. Select the rate on your bill. The import sets the electricity price (for a time-of-use rate: the average over the week) and the base fee from the rate's fixed charge, and for a time-of-use rate it also fills the TOU windows of the current month and turns TOU on.
3. Alternatively, paste a rate label or rate page URL and click **⬇ Import from URDB**.

The app applies the rate again about once a day and right after the month changes, so summer and winter prices switch on their own. Clear the URDB rate field to keep a price of your own. Get a free [OpenEI API key](https://openei.org/services/api/signup/); without one the app uses `DEMO_KEY`, which allows only 10 requests per day.

Limits: the first tier of each period (rate + adjustment) is used; minimum and demand charges are not imported, and holidays count as ordinary days.

Privacy: nothing is sent to OpenEI unless a URDB rate is set or you click one of the two buttons. Your address (or the weather coordinates) is sent only when you click **🔍 Find rates**; the daily refresh sends only the rate label and the API key. The key is sent in a request header, never in a URL.

![Settings: US utility rate (URDB) after importing a time-of-use rate](docs/screenshots/desktop_20_us_rate.png)

### 📈 Historical Analysis & Consumption Forecast
- Plots for W / V / A / kWh / VAR / cos phi / Hz (grid frequency) / CO2 emissions / **dynamic prices**
- CO2 emissions plot tab — hourly energy x real grid CO2 intensity (ENTSO-E), colour-coded bars by intensity level
- **Dynamic price plot tab** — grouped bar chart comparing fixed tariff cost vs. spot market cost per period, with totals and delta display
- Per-device and per-phase views
- SQLite-based storage (fast range queries, WAL mode)
- **Consumption forecasting** — linear regression with weekday/hourly seasonality on historical daily data; trend analysis (rising/falling/stable in %/month); projected costs for next month and next year; confidence bands; weekday and hourly profile charts with color-coded patterns (red = above average, green = below average)

### 🗓 Heatmap Calendar
- Calendar-style heatmap showing daily energy consumption at a glance
- Hourly heatmap view — spot usage patterns by hour-of-day vs. day-of-week
- **Two unit modes**: kWh and g CO2 — CO2 mode uses real ENTSO-E hourly grid intensity data with distinct colour scheme
- Colour intensity scales automatically to the selected period

### 🔍 Comparison Mode
- Compare two arbitrary date ranges side-by-side (e.g. this week vs. last week)
- **Quick-compare buttons** — one click to compare Month, Quarter, Half-Year or Year against the previous period
- **"vs. Dynamic Tariff" toggle** — compare your fixed tariff costs against spot market prices for any period
- Overlaid line charts for any metric (kWh, W, cost, ...)
- Weekly granularity — aggregate daily data into ISO calendar weeks
- Percentage delta indicators for quick at-a-glance diff

### ⚠️ Automatic Anomaly Detection
- Rolling mean +/- N x sigma (configurable sigma multiplier) algorithm
- Detects consumption spikes and unexpected dips in real time and in history
- Anomaly log with timestamp, device, metric and deviation magnitude
- Automatic periodic detection with configurable interval
- Notification via Telegram, Webhook and E-mail

### ☀️ PV / Solar Dashboard & Amortization
- Feed-in energy tracking (kWh exported to grid)
- Self-consumption calculation (solar energy used locally)
- **Autarky rate** (% of demand covered by own solar production)
- Time-series chart of production, consumption and net grid draw
- **CO2 savings** — displays avoided CO2 (kg), tree-day and car-km equivalents using real ENTSO-E grid intensity
- **PV amortization calculator** — investment payback analysis with configurable investment amount, installation year, and panel degradation rate; shows annual savings, payback period, ROI after 20 years, total CO2 saved; amortization timeline chart with cumulative savings vs. investment crossover point
- System config — configurable installed capacity (kWp), battery storage (kWh), embodied CO2 per kWp
- **Using spare solar power**: on the Solar tab (needs a meter at the grid connection), the typical surplus by month and hour from your own measurements; tick the consumers you could run at another time and see an estimate of the extra self-consumption and money saved (no forecast or price service)
- **External PV / battery data source** — for systems not measured by a Shelly, pull PV production, battery power, battery state-of-charge and (optionally) the grid connection from **Home Assistant entities** (works with any inverter integrated in HA — Huawei, SolarEdge, Fronius, SMA, Kostal, Sungrow, …) or from **MQTT** topics. Ingested as synthetic `pv` / `battery` / `grid_ext` devices so autarky, self-consumption, energy-flow and battery SOC use real data. As an HA add-on it uses the Supervisor proxy — no URL or token needed

### 🔌 Standby Killer Report
- Identifies devices with constant base load (standby consumers)
- Per-device analysis: base load (W), annual standby kWh, annual standby cost, share of total
- Risk classification (high / medium / low) based on annual standby cost
- 24h load profile per device with standby threshold line
- Cost comparison bar chart sorted by savings potential
- **Device sheet**: tap a device in the base-load list for its consumption and cost today, over 7 days and for the year, a month-by-month table, its standby share and the change against the previous year (only where both periods are measured to a comparable extent)

### 🌡️ Weather Correlation
- Three weather sources, picked in Settings → Weather: **Open-Meteo** (default) and **MET Norway** need no account and no key — they only use the latitude/longitude; **OpenWeatherMap** needs an API key
- Current weather display (temperature, humidity, wind, clouds, pressure, feels-like), with the source named under the tiles (Open-Meteo and MET Norway data are CC BY 4.0)
- With Open-Meteo the last 30 days are filled in hour by hour, so the correlation has data from the first day instead of after weeks of collecting
- **Interval (min)** is the shortest time between two live requests; MET Norway is never asked more often than every 30 minutes, and every request carries an identifying User-Agent as their terms ask
- **Temperature vs. consumption correlation** — Pearson correlation coefficient (r), scatter plot with trend line
- Correlates the **whole home** by default (every consumer counted once, a device behind another one is not added twice); a list above the tab picks a single device instead
- kWh axes choose their decimals from the size of the values, so small loads stay readable
- Heating Degree Days (HDD) and Cooling Degree Days (CDD) analysis
- kWh per HDD/CDD for heating/cooling efficiency assessment
- Automatic interpretation (heating correlation / cooling correlation / no dependency)
- Weather data persisted hourly in SQLite for historical correlation
- Graceful handling when paired data is still being collected

### ⚡ Energy Flow Diagram
- Visual energy flow: Grid -> House -> Devices and PV -> Self-consumption / Feed-in
- Per-device consumption breakdown with percentage shares
- Period selector (Today / Week / Month / Year)

### 📡 Home Assistant MQTT Integration
- **MQTT publisher** for any MQTT broker (Mosquitto, HiveMQ, etc.)
- **Home Assistant auto-discovery** — creates sensor entities automatically for each Shelly device
- Publishes: power (W), voltage (V), current (A), energy (kWh), frequency (Hz), power factor, CO2 rate (g/h)
- Per-phase metrics (L1/L2/L3) for 3-phase devices
- Configurable broker, port, username/password, TLS, topic prefix, publish interval
- Graceful fallback when `paho-mqtt` is not installed

### 🏠 Tenant Utility Billing (Nebenkostenabrechnung)
- **Multi-tenant support** — assign Shelly devices to tenants via checkbox UI in settings
- **Per-tenant contact data** — address, phone, email, VAT ID stored per tenant; automatically used as invoice recipient (no separate "customer" field needed)
- Per-tenant annual utility bill with line items, subtotal, VAT, and gross total
- **Common area electricity** — split among all tenants by person count
- Pro-rated base fee allocation
- **Move-in date** — billing calculation starts from the configured move-in date
- Device exclusivity — devices assigned to one tenant are grayed out for others
- **PDF invoice export** per tenant — customer data pulled from tenant profile
- **Invoice logo upload** — upload PNG/JPG directly from Settings, no manual path entry
- Cost comparison bar chart and kWh share pie chart
- Donut chart for single-tenant view

### 🔌 ML-Enhanced NILM Appliance Detection
- Non-Intrusive Load Monitoring — identifies which appliances are running from live wattage alone
- ~25 built-in device profiles (fridge, washing machine, dishwasher, EV charger, heat pump, etc.)
- **ML learning engine** — k-means clustering on power transitions (step changes) to discover recurring appliance patterns automatically
- Learned clusters matched against built-in database with confidence scoring
- Cluster data persisted across sessions
- **Dedicated NILM statistics tab** — top-10 pattern cards with sparkline plots, hourly activity heatmap, category donut chart, per-device breakdown, recent transitions timeline, appliance signature database reference

### 📤 Exports & E-mail Reports

#### CSV / PDF / Excel
- CSV export for further analysis
- **Excel export** — `.xlsx` with one sheet per device, optionally filtered by date range
- **Rich daily PDF report**: 6 KPI tiles, device breakdown, stacked 24h chart, per-device mini-charts
- **Rich monthly PDF report**: KPI tiles, comparison to previous month, weekday vs. weekend analysis, Top-5 consumer ranking

#### Invoices (PDF)
- Professional A4 invoice with sender/recipient from `BillingConfig`
- Invoice number format `{Prefix}-{YYYY}-{MM}-001` (configurable prefix)
- Optional company logo, coloured table header, alternating row shading
- **Per-device invoices**: each device gets its own individual invoice PDF

#### Scheduled E-mail
- Automated daily and monthly e-mail reports via SMTP with rich PDF attachments
- Monthly e-mail invoice attachment — optional per device + combined
- Send-now buttons for immediate on-demand delivery

### 🔔 Notifications
- **Telegram bot** — threshold alerts (W, V, A, VAR, cos phi, Hz) with optional plots; daily & monthly summaries with kWh bar charts, CO2 charts, and **dynamic spot price comparison** (total spot cost, average price, per-device delta vs. fixed tariff)
- **E-mail reports** — automated daily and monthly PDF reports now include spot price KPIs (total spot cost, average ct/kWh, current price, fixed tariff comparison)
- **Webhook notifications** — HTTP POST to any endpoint (Home Assistant, n8n, Zapier, ...) on threshold breach or scheduled events; configurable JSON payload template

### 📦 Device Grouping
- Logical groups across multiple physical Shelly devices
- Aggregated energy, power and cost view per group

### ⏰ Device Scheduling
- Create on/off schedules for Shelly Gen2 devices via the official RPC API
- Visual schedule editor (time slots, days-of-week)
- Manage and delete existing schedules directly from the app

### 🎛 Device Control
- **Control tab** for directly operating Shelly devices from the dashboard (enable in Settings → Features)
- **Room assignment** — organize devices into rooms (living room, kitchen, basement, …) with 58 selectable emoji icons; devices grouped by room in the Control tab, unassigned devices shown separately
- **Switches & plugs** — on/off toggle with live power readout. They have no EMData history to download, so the app writes one row per minute from their live readings (power, voltage, current and the energy counter where the device has one). Plots, heatmap, comparison and the per-device cost card then work for a plug like for a meter. A plug that hangs behind a meter (set its *parent*) is shown on its own but never added to a house total, because its energy is already inside that meter's reading. An installation of plugs only, with no meter at all, uses the sum of its top-level plugs as the house for Energy Flow, CO2, Costs and the balance; no grid import or feed-in is shown, since none is measured. History starts when the app first runs with this version; a plug cannot give back the past. Minutes in which a plug does not answer stay empty (a gap in the charts, nothing counted), and its live card shows "Offline" once its last reading is more than two minutes old (the device status in Settings follows the same rule, also right after a Host/IP change). Until a device has answered after a restart, it is shown as "Waiting" (no power figure; "Waiting for the first reading" in Settings) instead of passing off the last reading from before the restart as live, and a plug's switch state is shown as a dash, not as "Off".
- **Dimmers** — brightness slider (0–100%) via `Light.Set` RPC (Gen 2+) with Gen 1 REST fallback
- **RGBW lights** — colour picker (RGB), colour temperature slider (2700–6500 K), brightness
- **Roller shutters / covers** — Open / Stop / Close buttons + position slider (0–100%) via `Cover.GoToPosition` RPC
- Auto-detects device category from model ID and shows the appropriate controls
- Works with password-protected devices (credentials from device config)

### 🗂 Supported Device Registry
- **115 Shelly models** catalogued across all generations: Gen 1 (Classic), Gen 2 (Plus & Pro), Gen 3, Gen 4
- Categories: energy meters, switches, plugs, dimmers, RGBW / lighting, covers / shutters, sensors, displays
- Each entry carries: model ID, product name, generation, series, category, power metering flag, phase count, channel count, EMData history support
- **Searchable & filterable list** in Settings → Advanced → Supported Devices — browse every recognized model with capability badges (⚡ Power, 📊 EMData, phase count, channels)
- Discovery enriched: `probe_device()` resolves model IDs to human-readable product names (e.g. "Shelly Pro 3EM" instead of "SPEM-003CEBEU")

### 🔄 Data Sync
- Pull historical data from Shelly devices into the local SQLite database
- Sync progress bar with real-time status (e.g. "Device 2/3 - Chunk 5/12")
- Retention policy: raw data compressed to monthly aggregates after 2 years

### 🧙 First-Run Setup Wizard (Web)
Browser-based 12-step wizard at `/setup` (auto-redirected on first launch when no devices are configured). Every optional step is skippable — you can race through the minimum setup in a handful of clicks or take your time and configure everything up-front:

1. **Welcome** — intro
2. **Language & theme** — 9 UI languages, dark/light/auto
3. **Mode** — pick demo mode (2 simulated Shellys, zero hardware) or real devices
4. **Devices** — mDNS auto-scan or manual IP (skipped in demo mode)
5. **Tariff** — price per kWh, base fee, VAT
6. **Spot prices** *(optional)* — bidding zone for Tibber/aWATTar/Ostrom
7. **CO₂** *(optional)* — ENTSO-E / Electricity Maps zone and token
8. **Solar** *(optional)* — peak kWp, feed-in tariff, battery capacity
9. **Notifications** *(optional)* — Telegram bot token + chat ID, with live **test button**
10. **Integrations** *(optional)* — MQTT (Home Assistant), InfluxDB, Prometheus, all with **test buttons**
11. **Widget** *(optional)* — direct links to iOS (Scriptable) and Android/Web widget
12. **Summary** — checklist of what was configured vs skipped

### 🎭 Demo Mode
- Activated with one click from the setup wizard ("Mode" step) or via `POST /api/setup/enable-demo`
- Creates 4 simulated Shellys — a 3-phase house meter, a 1-phase garage switch, a **wallbox** and a **signed grid meter** (+ import / − export) — with realistic consumption profiles (morning + evening peaks, base load, stochastic jitter)
- Adds the **supply side** too: a 4.2 kWp PV array and a 5 kWh battery, written to the same synthetic series an external inverter source uses. So the Solar dashboard, the Battery tab and the EV log's **source split** all work — the pages that need to know what *fed* the house, not just what it drew
- The simulated month deliberately contains all three stories a source split has to tell apart: sunny midday surplus charges, afternoon charges that run into the evening (sun → battery → grid), and night charges that are pure grid
- Populates historical CSVs so the dashboard shows real patterns immediately
- Great for testing all features, screenshots, and demos without Shelly hardware
- Toggle off anytime in Settings

### 🌐 Web Dashboard (Mobile-Friendly SPA)
- Full single-page app (SPA) accessible from any device on the local network — the **sole UI** of the application
- **24 tabs**:
  - **Live** — real-time device cards with colour-coded power, sparkline charts, collapsible detail rows, NILM appliance chips, freeze button, time-scale selector
  - **Plots** — interactive historical charts (W/V/A/VAR/cos φ) with phase selection, time ranges, and kWh totals (Plotly.js)
  - **Costs** — per-device cost overview with ENTSO-E CO2 tracking, dynamic spot price comparison, and 24h spot market price chart; current spot price prominently displayed with color-coded delta
  - **Heatmap** — interactive yearly calendar heatmap and weekday x hour heatmap; horizontally scrollable on mobile with readable 3-char month labels
  - **Solar** — PV dashboard with feed-in, self-consumption, autarky %, CO2 savings, inline settings
  - **Weather** — weather correlation analysis: consumption vs. temperature timeline
  - **Comparison** — period-over-period comparison with device selectors, grouped bar chart, delta display
  - **CO2** — live grid intensity, 24h chart, fuel mix, per-device CO2 rates, summary cards
  - **Anomalies** — detected events with type, timestamp, sigma, description
  - **Forecast** — consumption forecast with history + prediction bar chart, weekday and hourly profile charts (Canvas-based, matching CO2 tab style)
  - **Standby** — standby cost summary, per-device cards with risk badges, cost bar chart and 24h load profile (Canvas-based)
  - **Energy Flow** — summary cards + per-device consumption breakdown chart with period selector
  - **NILM** — ML pattern statistics: top-10 patterns with sparkline plots, hourly activity heatmap, category donut, per-device breakdown, transitions timeline, appliance signature database
  - **Export** — PDF summaries, reports, invoices, Excel, ZIP bundles; inline preview
  - **Schedule** — smart time-based scheduling for Shelly switches
  - **EV Log** — electric vehicle charging session history, each charge split into the energy that came from PV, from the battery and from the grid, with only the grid share billed (surplus charging: auto / always / off)
  - **Tariff** — electricity tariff comparison
  - **Battery** — home battery / storage simulation
  - **Advisor** — AI energy advisor with personalised tips
  - **Goals** — energy saving goals with progress tracking
  - **Tenants** — multi-tenant sub-metering and utility cost allocation
  - **Control** — direct device control: switch toggles, dimmer sliders, RGB colour picker, roller shutter open/stop/close with position slider
  - **Sync** — live data synchronisation log with status panel
- **Two designs** — Aurora (glass + animated circuit, default) and Classic (up to v16.70),
  switchable in Settings → Display → Design
- **Dark / Light mode** toggle with auto-detection and localStorage persistence
- **Full i18n** — all 9 supported languages
- Device order & visibility settings via gear icon modal
- Gzip-compressed HTML (~75% smaller payload) for fast mobile page loads
- **Single-row horizontal scrolling nav bar** — all tabs accessible without wrapping
- Mobile-first design: bottom navigation, min 44px touch targets, 360px to 1920px viewport
- **SSL/HTTPS support** — three modes: Auto (self-signed), Custom (Let's Encrypt / own certs), Off (plain HTTP)

### 📱 Widgets (iOS, Android, Web)

#### Configurable Widget Profiles
- **Multiple profiles** — create unlimited widget profiles in Settings, each with its own data sections, device filter, and refresh interval
- **12 toggleable sections** — Power, Today, Month, Forecast, Spot price, Spot chart, CO₂, CO₂ chart, Device list, Power 24h chart, Daily 7d chart, Hourly today chart
- **Device filter** — per-profile checkbox selection of which Shellys to include
- **Live preview** — see exactly how the widget will look (Small / Medium / Large) before deploying, with real data from your server
- **`/api/widget?profile=<id>`** — API returns only the data sections enabled in the profile

#### iOS (Scriptable)
- Native iOS home screen widget via the **Scriptable** app
- **Three widget sizes** (small / medium / large) with progressively more detail
- **Spot price chart** — color-coded bars relative to fixed tariff with reference line
- **CO₂ intensity chart** — color-coded bars with green/dirty threshold lines
- **Power / Daily / Hourly charts** — DrawContext mini bar charts on medium + large widgets
- **Tap-to-refresh** — tapping opens a live detail view in Scriptable with per-device breakdown
- **Auto-refresh** — configurable interval per profile (default 5 min)
- **Per-profile scripts** — each profile generates its own Scriptable script (Copy / Download buttons)
- Dark/Light mode support (follows iOS system appearance)

#### Android / Web (`/w`)
- **Standalone widget page** at `/w` (or `/w?profile=<id>`) — works in any browser
- **PWA support** — "Add to Home Screen" on Android/Chrome for a native app-like experience with ⚡ icon
- **Auto-refreshing** — updates at the profile's configured interval
- **Dark/Light auto-detection** — follows system `prefers-color-scheme`
- **All widget sections** — power, spot price, CO₂, SVG mini charts, device list, link to full dashboard
- **No third-party app required** — just open the URL and bookmark it

### 🔒 SSL / Let's Encrypt
- **SSL mode selector** in Settings → Web Dashboard: Auto (self-signed), Custom (own certs), Off (HTTP only)
- **Let's Encrypt integration** — use certbot certificates for trusted HTTPS without browser warnings
- **Certificate monitoring** — daily background check of certificate expiry with color-coded status indicator (green >30d, orange ≤30d, red ≤7d)
- **Auto-renewal** — optional automatic `certbot renew` when certificate is within configured threshold (default: 30 days); copies renewed certs to app directory

### ⏱ Smart Scheduling (Spot Price Optimizer)
- **Find cheapest time blocks** from day-ahead spot market prices for running large appliances
- Configurable duration (0.5–12 hours), shows average price and savings vs. daily average

### 🎚 Auto-Switching Rules (Spot-Price-Driven)
- **One rule per Shelly relay** — "find today's cheapest N-hour block within hours X..Y on these weekdays, drive this relay ON during it and OFF outside"
- Optional **max-price filter** so the rule only fires when the cheapest block actually drops below your threshold
- **Two safety layers** before anything switches: each rule defaults to *dry-run* (decisions logged + shown in UI, no relay touched), and a global *live switch* sits above all rules. Both off by default — upgrading can never start toggling hardware unexpectedly
- **Never fights manual user toggles** — the controller only turns a relay off if it itself turned it on. Daily run cap (default 1) prevents oscillation
- **Live decision panel in Settings** with current decision badge (ON / OFF / IDLE / SKIP / NO DATA), the cheapest block found, today's run counter and any switching errors — auto-polls every 30 s so you can verify in dry-run that a rule fires when expected before going live

### ☀️ PV Surplus Control
- **Automatic relay switching** based on solar excess power with state machine (IDLE → PENDING_ON → ON → PENDING_OFF)
- Configurable thresholds (on/off), debounce timer, and **priority-ordered consumer list**
- Switches on consumers (boiler, wallbox) when surplus exceeds threshold; switches off when surplus drops

### 🚗 EV Charging Log
- **Automatic detection** of electric vehicle charging sessions from wallbox power patterns
- Logs each session: start/end time, energy (kWh), peak power, duration, and cost
- Monthly summary with total sessions, kWh, and cost breakdown
- **Charge-log link for a car app** — a read-only `/api/v1/ev/*` a car tracker
  (e.g. [EV Charge Tracker](https://github.com/robeertm/ev-charge-tracker)) can
  *pull* finished charges from: kWh, the split into sun / battery / grid, the
  cost of that mix, and the charge curve itself. It has a key of its own, which
  opens nothing but the charge log, and only hands out charges that have been
  over for a while — while a car is still drawing, the entry keeps growing and
  its id moves with it. Off by default; the switch in Settings brings its own key

### 💱 Tariff Comparison
- Compare actual consumption costs across **8 pre-defined German electricity tariffs** (Stadtwerke, Tibber, 1Komma5°, Ostrom, E.ON, Vattenfall, EnBW, HT/NT)
- Simulates **fixed, time-of-use, and dynamic spot** tariff models
- Shows annual savings potential per tariff

### 🔋 Battery Storage Monitoring
- Track battery **state of charge (SOC)**, charge/discharge cycles, and round-trip efficiency
- SOC timeline chart, cycle detection, optimal charging time recommendations based on spot prices

### 📊 InfluxDB / Prometheus Export
- **InfluxDB**: Push energy metrics via HTTP line protocol (v1.x + v2.x). Configurable interval, measurement name, authentication
- **Prometheus**: Expose `/metrics` endpoint in text exposition format. Gauges for power, voltage, current, frequency per device/phase

### 🔌 REST API v1
- Formalized API: `/api/v1/devices`, `/api/v1/devices/{key}/samples`, `/api/v1/costs`, `/api/v1/spot_prices`, `/api/v1/co2`, `/api/v1/openapi.json`
- `/api/v1/ev/info`, `/api/v1/ev/charges`, `/api/v1/ev/curve` — the charge-log link above, behind its own token
- With an access token set (see below), every call needs it as `Authorization: Bearer <token>` or `X-API-Key: <token>`

### 🔐 Access token
Set one under **Settings → Web server → Access token** to require a login. It applies at once: you stay signed in, every other browser and every API client needs the new token. An empty field removes the login.

Without a login, only these stay readable, because home-screen widgets and Prometheus cannot sign in:

| Address | Shows |
|---|---|
| `/w`, `/widget.js`, `/widget-manifest.json`, `/api/widget` | the widget: current power, consumption and cost, prices, CO₂, device names |
| `/metrics` | current readings per device |
| `/login`, scripts, styles, icons, app manifest | no data |

The charge-log link (`/api/v1/ev/`) has a key of its own that opens nothing else. If the app can be reached from outside your network and these readings must stay private too, block `/api/widget` and `/metrics` in the proxy in front of it.

The log carries no tokens, keys or passwords. **Home Assistant add-on:** before 17.22.0 its log listed the options including tokens and API keys, so renew them (access token, weather, ENTSO-E, EIA, Home Assistant) after the update if anybody else can read old logs or you have shared one.

`config.json` holds these secrets in plain text; the app keeps it readable for its own user only.

### 🤖 AI Energy Advisor
- **Rule-based tips** from standby analysis, spot price spreads, consumption trends, and weather data
- Optional **LLM enrichment** via Ollama (local), OpenAI, or Anthropic API for natural language summaries
- Sorted by savings potential (€/year)

### 🏆 Gamification (Goals & Achievements)
- Weekly and monthly **consumption goals** with auto-calculated targets (90% of previous period)
- **10 badges**: Energy Saver, Standby Killer, Solar Champion, 7/30-day Streak, Night Saver, Peak Avoider, and more
- **Streak tracking** with progress visualization

### 🏠 Multi-Location Support
- Manage **multiple sites** (home, office, vacation home) with separate device sets
- Optional **separate databases** per location
- Location switcher in the web dashboard; aggregate view across all locations

### 🖥 Cross-Platform
- macOS / Windows / Linux
- One-click start scripts — opens dashboard at `https://localhost:8765` in your default browser

### 💾 Light on the disk
- Safe for SD cards and small SSDs: with eight plugs polled every second and an open Live tab
  the whole process writes about 0.2 GB a day — mostly the minute history itself. Every push
  measures it against the real server (`tests/e2e/write_load.py`) and fails above 0.5 GB a day.
- A restart or update writes the Live tab's 2-hour window once (a compressed snapshot, also every
  5 minutes while running) and rewrites nothing in the history.
- Check your own installation: read `write_bytes` twice, ten minutes apart, and multiply the
  difference by 144 for a day:
  ```bash
  grep write_bytes /proc/$(pgrep -f "shelly_analyzer" | head -1)/io      # git / local install
  grep write_bytes /proc/$(docker inspect -f '{{.State.Pid}}' shelly-energy-analyzer)/io   # Docker
  ```

---

## Quick Start (End Users)

### Docker
See [Quickstart](#-quickstart) — one command, any machine with Docker.

### macOS
```
Double-click start.command
```
If macOS blocks it: run `chmod +x start.command` in Terminal first.

### Windows
```
Double-click start.bat
```

### Linux
```bash
chmod +x start.sh
./start.sh
```

---

## Demo Mode

Demo Mode lets you test the full application **without any Shelly devices** — enable it in Settings → Advanced. It generates realistic live data (with jitter + load spikes) and CSV history for plots and exports.

---

## Languages

The UI supports 9 languages. **The app always starts in English** — switch to any other language in **Settings → Language** during the session; the next restart resets back to English.

| Code | Language   |
|------|------------|
| `en` | English (default) |
| `de` | German     |
| `es` | Spanish    |
| `fr` | French     |
| `pt` | Portuguese |
| `it` | Italian    |
| `pl` | Polish     |
| `cs` | Czech      |
| `ru` | Russian    |

---

## Password-Protected Shellys

If you have set an admin password on your Shelly's web UI, the analyzer will reach it transparently — both the **setup wizard** and the **Settings → Devices** page prompt for the password whenever a device responds `401 Unauthorized`.

| Generation | Models                                    | Auth scheme |
|------------|-------------------------------------------|-------------|
| **Gen 1**  | Shelly 1, 1PM, 2.5, EM, 3EM, Plug S       | HTTP Basic  |
| **Gen 2**  | Plus 1, Plus 1PM, Plus 2PM, Plus Plug S   | HTTP Digest |
| **Gen 3**  | Pro 1, Pro 1PM, Pro 4PM, Pro 3EM          | HTTP Digest |
| **Gen 4**  | latest Plus / Pro firmware                | HTTP Digest |

The HTTP client (`io/http.py`) registers per-host credentials, tries Digest first, parses the `WWW-Authenticate` header on 401, falls back to Basic if needed, and caches the working scheme so subsequent calls go through with one round trip. Works on Windows / macOS / Linux without any platform-specific code (built on `requests.auth.HTTPDigestAuth` / `HTTPBasicAuth`).

Credentials are stored in `config.json` per-device (`username` + `password`) and never returned to the browser — `GET /api/devices` only exposes the username and a `has_password: bool` flag, and `PUT /api/devices/<key>` honours the `***` masked placeholder so the saved password isn't accidentally overwritten when you edit other fields.

All HTTP touch-points pick up the credentials automatically: the live poller, historical CSV sync, the local scheduler, switch toggling, firmware OTA, mDNS rescan and the "Probe" button on the Settings page.

---

## Running From Source (Developers)

Requirements: Python 3.10+ (3.11+ recommended)

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -U pip
pip install -r requirements.txt
python -m shelly_analyzer
```

---

## Updates

How a new version arrives depends on how you installed it — each install keeps
its own path:

| Install | Updates |
|---|---|
| **Docker** (`deploy/install.sh`, `docker-compose.yml`) | a new image. The bundled Watchtower installs it every night at 04:00; by hand: `docker compose pull && docker compose up -d`. The in-app updater is switched off inside the container — a file swap there would be gone with the next restart. |
| **Home Assistant add-on** | the add-on is rebuilt from the add-on store. The in-app updater is switched off there as well. |
| **Git clone** (`git clone` + service) | the built-in updater, through git — see below. |
| **ZIP / start script** (macOS, Linux, Windows) | the built-in updater below. |

### Built-in updater (installs without Docker)

The built-in updater checks the latest release on GitHub automatically.

- If you are offline or GitHub is blocked by DNS/VPN/firewall, the app will show an "offline/timeout" message.
- **Download & install** is only enabled when a newer version than the current one is available.
- **Version history** — the updater shows the last 10 releases; you can install any of them, including older versions (downgrade).

### Updating a git installation

If the install directory is a git clone (a `.git` folder with a remote pointing at this repository), the built-in updater updates it through git instead of unpacking a ZIP:

1. It fetches the tags and checks that the release tag carries the new version.
2. It saves your local state under `data/update-backups/<time>-<version>/` (the last 5 are kept): `git diff --binary HEAD` as a patch, a second patch against the tag of the running version if git and the app had drifted apart, and any untracked files.
3. It switches with `git checkout --force --detach <tag>`.
4. It verifies the result by importing the new version; on failure it jumps back to the previous commit and re-applies the patch.

`config.json`, `data/`, `logs/` and `.venv` are gitignored and stay untouched; there is no `git clean`. A clone that older versions had let drift apart is healed by the next update (a single entry in `logs/updater.log`).

This path arrived in 17.10.3. The step *to* 17.10.3 is still carried out by the updater of the version you run, which copies the ZIP; the update after that brings the clone back onto its tag. To skip that intermediate state, switch by hand once (see below).

The same works by hand: save local changes with `git diff > my.patch`, then run `git fetch --tags && git checkout --force v<version>` (or `git reset --hard v<version>`). To re-apply an old backup: `git apply data/update-backups/<dir>/local-changes.patch`.

To publish an update:
```bash
git add -A
git commit -m "Description of changes"
git push
git tag v14.3.6
git push origin v14.3.6
```

The GitHub Actions workflow will automatically build the release ZIP and publish it.

---

## Network connections and privacy

The dashboard runs entirely on your own machine. All scripts, styles, fonts and charts of the web interface are served by the app itself (the chart library comes with the `plotly` Python package); no page loads anything from a CDN or another third-party host. Your readings, database and configuration stay on your machine.

**Never sent:** there is no telemetry, no analytics, no crash reporting and no account. The app does not contact any server of the developer.

**Always local:** the connections to your Shelly devices, to a Home Assistant or Modbus PV source and to your own MQTT broker, InfluxDB or mail server stay on the networks you configure.

**Optional outbound connections.** Each of these happens only when you switch the feature on (all of them are off by default unless noted):

| Feature | Contacts | What is sent |
|---|---|---|
| Update check (local ZIP/git installs, **on by default**) | GitHub (`api.github.com`), every 30 minutes, started 5 seconds after launch | an ordinary HTTPS request for the latest releases of the configured repository; your IP address is visible to GitHub as with any web request |
| Spot prices (`spot_price.enabled`) | Energy-Charts, aWATTar, EIA (needs your key) or AEMO, depending on the chosen provider; Frankfurter for the EUR exchange rate of non-EUR zones | the bidding zone (and your key for EIA) |
| Grid CO₂ (`co2.enabled`) | ENTSO-E (token) or Electricity Maps (key); Open-Meteo for the CO₂ forecast | the zone, your token or key; for Open-Meteo the centre coordinates of the zone, rounded to 0.01° |
| Weather (`weather.enabled`) | Open-Meteo (default), MET Norway or OpenWeatherMap (key), as chosen; OpenWeatherMap geocoding when you look up a city | the latitude/longitude from Settings (and the key, or the city name for geocoding) |
| Solar outlook (PV system set up) | Open-Meteo | hourly irradiance request for the weather location from Settings, or the centre of the selected bidding zone if none is set, rounded to 0.001° |
| US utility rate (see above) | OpenEI | only as described in the privacy note above |
| Notifications (Telegram, e-mail) | the Telegram Bot API, or the SMTP server you enter | the notification text, your bot token or mail login |
| AI Energy Advisor | a local language-model endpoint (default `127.0.0.1`), or a cloud language-model API if you pick one and enter a key | the advisor prompt and your key |
| Container image with Tailscale | Tailscale, only if you give the container a key or identity | the usual Tailscale traffic of a device on your own tailnet |
| Container updates | the container registry, by the Watchtower container of `docker-compose.yml` (optional, nightly) | an image pull |

**Switching the update check off:** untick *Check on start* under Settings → Updates (`updates.check_on_start` in `config.json`). In the Docker image and in the Home Assistant add-on the in-app update check does not run at all. With the option off, GitHub is still contacted when you open the Updates section of the settings, press *Check now* or install a version.

---

## Changelog

See [CHANGELOG.md](CHANGELOG.md) for the full version history.

---

Copyright (c) 2026 Robert Manuwald. Free to use. See `LICENSE` for details. Third-party components and their licences are listed in [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md).
