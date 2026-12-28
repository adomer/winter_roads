# Winter Roads

A pipeline that records chain controls and closures on California's mountain passes, and scores how well the snow forecast predicted them.

Caltrans publishes the current status of each chain control point but not its history. This project builds that history from regular snapshots.

```
Caltrans + National Weather Service
        |
        v
collector      Cloudflare Worker saves raw files to R2, one feed a minute
        |
        v
Dagster        a sensor spots new files and loads them by day into Parquet
        |
        v
dbt + DuckDB   snapshots become episodes, lane closures and forecast scores
        |
        v
pass_report.json for the website
```

## Run it on made-up data

You need Python 3.11, 3.12 or 3.13. From this folder, in PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
python -m winter_roads.sample
```

On macOS or Linux, create the environment with `python3 -m venv .venv` and activate it with `source .venv/bin/activate`.

This invents a storm, runs every step on it, and writes the results to `data_sample/`. No accounts are needed.

## Run it on live data

```
python -m winter_roads.collect --every 5
```

This saves the live feeds to `data/` every five minutes until you stop it. You do not need it once the Cloudflare collector below is online. In a second terminal, activate the environment again and start Dagster:

```
python -m winter_roads.dev
```

Open http://localhost:3000. The sensor looks for new files every 15 minutes. To load a day straight away, open the `refresh` job and materialize that day's partition.

To run dbt on its own, activate the environment, go to the folder with `cd dbt`, then use `dbt debug` or `dbt build`. Close Dagster or let its run finish first, because DuckDB allows one writer at a time.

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

## What gets built

| Table | One row per |
| --- | --- |
| `fct_chain_control_episodes` | unbroken stretch of one status at one point |
| `dim_chain_control_points` | version of a point's details (type 2 history) |
| `fct_lane_closures` | lane closure, with its final known state |
| `forecast_vs_actual` | pass and day: hit, miss, false alarm or correct quiet day |
| `pass_status` | pass, with its worst current status and snow in the next 24 hours |

## Design choices

- **Raw files are never changed.** Any day can be rebuilt from them, and rebuilding it replaces that day instead of adding duplicates.
- **No dbt snapshots.** Here a "snapshot" is one saved copy of a feed. `dbt snapshot` only records what it sees when it runs, so it would miss changes between runs, and its history can't be rebuilt if it is lost. The collector keeps every copy instead, and the models work out the history from those files, including the Type 2 `dim_chain_control_points`.
- **Gaps stay visible.** If collection stops for more than 30 minutes, an episode ends at its last sighting and a new one starts afterwards.
- **Change times come from Caltrans** when they are later than the last file that still showed the old status, which is more precise than the polling time. Otherwise the first sighting is used.
- **The forecast call is simple.** An inch or more of snow, forecast before midnight, counts as predicting chain controls. The inch is a starting assumption, to be tuned once there is a season of data. Change `snow_threshold_in` in `dbt/dbt_project.yml`.
- **A point closed all day is left out of the scoring**, because it is usually a seasonal gate. A storm that shuts a point for a full day is left out too.
- **DuckDB allows one writer,** so Dagster runs one job at a time.

## Tests

```
pytest
ruff check .
cd collector
npm test
```

`pytest` runs the whole pipeline on the made-up storm and takes a minute or two. GitHub Actions runs these, plus formatting and type checks, on pull requests and on pushes to `main`.

## Settings

`config/feeds.json` holds the Caltrans districts and the passes, and the collectors read it directly. If you change the passes, make the same change in `dbt/seeds/passes.csv`; a test checks that they match. `radius_km` in that file sets how far from the summit a chain control point can be and still count towards the pass. The weather service sometimes redraws its forecast grid. To look up a pass again, open `https://api.weather.gov/points/<latitude>,<longitude>`.

## Data

Road data is from [Caltrans](https://cwwp2.dot.ca.gov/) and forecasts are from the [National Weather Service](https://www.weather.gov/documentation/services-web-api). This is not for travel decisions. Check [QuickMap](https://quickmap.dot.ca.gov/) before driving.

## License

[MIT](LICENSE)
