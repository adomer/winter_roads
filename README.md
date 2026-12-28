# Winter Roads

A pipeline that records chain controls and closures on California's mountain passes, and scores how well the snow forecast predicted them.

Caltrans publishes the current status of each chain control point but not its history. This project builds that history from regular snapshots.

```mermaid
flowchart TD
    feeds["Caltrans and National Weather Service feeds"]
    collector["<b>Collector</b><br>Cloudflare Worker, one feed a minute"]
    r2[("<b>R2</b><br>raw JSON files")]
    dagster["<b>Dagster</b><br>sensor finds new files and loads them by day"]
    lake[("<b>Parquet</b><br>one file per feed per day")]
    dbt["<b>dbt + DuckDB</b><br>episodes, lane closures and forecast scores"]
    report["<b>pass_report.json</b><br>for the website"]

    feeds --> collector --> r2 --> dagster --> lake --> dbt --> report
```

## What gets built

| Table | One row per |
| --- | --- |
| `fct_chain_control_episodes` | unbroken stretch of one status at one point |
| `dim_chain_control_points` | version of a point's details (type 2 history) |
| `fct_lane_closures` | lane closure, with its final known state and its pass, if it is near one |
| `forecast_vs_actual` | pass and day: hit, miss, false alarm or correct quiet day |
| `pass_status` | pass, with its worst current status and snow in the next 24 hours |

## Data model

The seeds and the tables dbt builds from the staging models, with their main columns:

```mermaid
erDiagram
    passes ||--o{ int_pass_points : "pass_id"
    passes ||--o| pass_status : "pass_id"
    passes ||--o{ forecast_vs_actual : "pass_id"
    passes |o--o{ fct_lane_closures : "pass_id"
    int_pass_points |o--|{ dim_chain_control_points : "point_id"
    dim_chain_control_points }|--|{ fct_chain_control_episodes : "point_id"
    chain_statuses |o--o{ fct_chain_control_episodes : "status"

    passes {
        varchar pass_id PK
        varchar pass_name
        varchar route
        integer radius_km
    }
    chain_statuses {
        varchar status PK
        varchar category
        integer severity
    }
    int_pass_points {
        varchar point_id PK
        varchar pass_id FK
        double distance_km
    }
    dim_chain_control_points {
        varchar point_version_id PK
        varchar point_id
        varchar location_name
        timestamptz valid_from
        timestamptz valid_to
        boolean is_current
    }
    fct_chain_control_episodes {
        varchar episode_id PK
        varchar point_id FK
        varchar status FK
        timestamptz started_at
        timestamptz ended_at
        bigint duration_minutes
    }
    forecast_vs_actual {
        varchar pass_id PK, FK
        date report_date PK
        double forecast_snow_in
        boolean had_controls
        varchar outcome
    }
    pass_status {
        varchar pass_id PK, FK
        varchar status
        timestamptz since
        double snow_next_24h_in
    }
    fct_lane_closures {
        varchar closure_key PK
        varchar pass_id FK
        varchar state
        boolean closes_road
        timestamptz in_place_at
    }
```

- `point_id` repeats in `dim_chain_control_points`, once per version. Filter on `is_current` for the latest details.
- `pass_id` is empty in `fct_lane_closures` for closures that are not near a pass, which is most of them.

## Design choices

- **Raw files are never changed.** Any day can be rebuilt from them, and rebuilding it replaces that day instead of adding duplicates.
- **No dbt snapshots.** Here a "snapshot" is one saved copy of a feed. `dbt snapshot` only records what it sees when it runs, so it would miss changes between runs, and its history can't be rebuilt if it is lost. The collector keeps every copy instead, and the models work out the history from those files, including the Type 2 `dim_chain_control_points`.
- **Gaps stay visible.** If collection stops for more than 30 minutes, an episode ends at its last sighting and a new one starts afterwards.
- **Change times come from Caltrans** when they are later than the last file that still showed the old status, which is more precise than the polling time. Otherwise the first sighting is used.
- **The forecast call is simple.** An inch or more of snow, forecast before midnight, counts as predicting chain controls. The inch is a starting assumption, to be tuned once there is a season of data. Change `snow_threshold_in` in `dbt/dbt_project.yml`.
- **A point closed all day is left out of the scoring**, because it is usually a seasonal gate. A storm that shuts a point for a full day is left out too.
- **DuckDB allows one writer,** so Dagster runs one job at a time.
- **The collector stays inside Cloudflare's free limits.** It writes at most one file a minute, refuses any file over 40 KB, and stops for good on 1 May 2027 UTC.

## Setup

[docs/setup.md](docs/setup.md) covers trying the project on made-up data, running it on live data, and putting the collector online.

## Tests

```
pytest
ruff check .
cd collector
npm test
```

`pytest` runs the whole pipeline on a made-up storm and takes a minute or two. GitHub Actions runs these, plus formatting and type checks, on pull requests and on pushes to `main`.

## Data

Road data is from [Caltrans](https://cwwp2.dot.ca.gov/) and forecasts are from the [National Weather Service](https://www.weather.gov/documentation/services-web-api). This is not for travel decisions. Check [QuickMap](https://quickmap.dot.ca.gov/) before driving.

## License

[MIT](LICENSE)
