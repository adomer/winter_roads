# Setup

[Back to the README](../README.md)

## Run it on made-up data

You need Python 3.13. From the project folder, in PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
python -m winter_roads.sample
```

On macOS or Linux, create the environment with `python3 -m venv .venv` and activate it with `source .venv/bin/activate`.

This invents a storm, runs every step on it, and writes the results to `data_sample/`. No accounts are needed.

To run dbt on its own on this data, stay in the project folder and point dbt at it first. Without the first line, dbt looks for live data in `data/`.

```powershell
$env:WINTER_ROADS_DATA_DIR = "$PWD\data_sample"
cd dbt
dbt debug
dbt build
```

On macOS or Linux, the first line is `export WINTER_ROADS_DATA_DIR="$PWD/data_sample"`. Open a new terminal before you work with live data.

## Run it on live data

```
python -m winter_roads.collect --every 5
```

This saves the live feeds to `data/` every five minutes until you stop it. You do not need it once the Cloudflare collector below is online. In a second terminal, activate the environment again and start Dagster:

```
python -m winter_roads.dev
```

Open http://localhost:3000. The sensor looks for new files every 15 minutes, and tries a failed day up to three times. To load a day straight away, open the `refresh` job and materialize that day's partition.

To run dbt on its own on live data, load at least one day first. Then activate the environment, go to the folder with `cd dbt`, then use `dbt debug` or `dbt build`. Close Dagster or let its run finish first, because DuckDB allows one writer at a time.

## Put the collector online

The Worker collects without your computer being on. It needs Node.js 22 or later and a Cloudflare account with R2 turned on.

```
cd collector
npm install
npx wrangler login
npx wrangler r2 bucket create winter-roads-raw
npx wrangler deploy
```

Each run fetches one feed. Chain controls for each district are saved every 5 minutes, lane closures every 15, and each pass forecast every 40.

The collector is built to stay inside R2's free limits. It writes at most one file a minute, refuses any file over 40 KB, and stops for good on 1 May 2027 UTC. That caps storage at 7.3 GB, and it should really use about 2 GB. Dagster downloads each file once and keeps a copy in `data/raw`. The free limits cover your whole Cloudflare account, so other R2 buckets count too.

To make Dagster read from R2, create an R2 API token with **Object Read only** access to the bucket. Then run this from the main folder and paste in the values:

```
python -m winter_roads.r2_login
```

It checks the token, then saves it in Windows Credential Manager (or the equivalent on macOS). The project folder never holds a key. On a server, set the environment variables `R2_BUCKET`, `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` instead. Set `WINTER_ROADS_LOCAL_ONLY=1` to make Dagster ignore R2 and use only local files.

## Update it every day on GitHub

`.github/workflows/daily.yml` loads the new files every morning at about 5:17 Pacific, from December to April, without your computer being on. It then puts `pass_report.json` on a branch called `report`, which holds only that file. Anyone can read it at:

```
https://raw.githubusercontent.com/adomer/winter_roads/report/pass_report.json
```

To set it up:

1. In Cloudflare, create a second R2 API token, with **Object Read only** access to the `winter-roads-raw` bucket alone. A separate token can be cancelled without affecting your computer.
2. In the GitHub repository, open **Settings > Secrets and variables > Actions** and add three repository secrets: `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY`.
3. Open **Actions > Daily update** and choose **Run workflow** to run it for the first time.

GitHub keeps the loaded data between runs in its cache, so each run downloads only the days that have new files. If the cache is lost, or the code or settings change, the next run rebuilds the whole season from R2. Even if that happened on every daily run, it would stay inside R2's free limit on reads.

A run fails if there are no new files, because that means the collector has stopped. GitHub emails you about a failed run, and the last good report stays up. GitHub also turns off a public repository's schedule after 60 days without activity; turn it back on from the same page. When the season is over, turn it off there yourself.

## Settings

`config/feeds.json` holds the Caltrans districts and the passes, and the collectors read it directly. If you change the passes, make the same change in `dbt/seeds/passes.csv`; a test checks that they match. `radius_km` in that file sets how far from the summit a chain control point or lane closure can be and still count towards the pass. The weather service sometimes redraws its forecast grid. To look up a pass again, open `https://api.weather.gov/points/<latitude>,<longitude>`.
