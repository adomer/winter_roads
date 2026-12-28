"""Dagster assets, checks, job and sensor."""

import json
import os
import sys
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg
import duckdb
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from winter_roads.config import REPO_ROOT, SOURCES, data_dir
from winter_roads.lake import load_day
from winter_roads.raw_store import RawKey, RawStore, open_store

STALE_AFTER = timedelta(minutes=30)
RECENT_DAYS = 3
MAX_TRIES = 3
# Marks each run with the number of raw files it was asked to load.
FILES_TAG = "winter_roads/files"

# dbt reads the same absolute path, wherever Dagster was started from.
os.environ["WINTER_ROADS_DATA_DIR"] = data_dir().as_posix()
data_dir().mkdir(parents=True, exist_ok=True)

# Find the dbt installed beside this Python, even when the environment is not activated.
os.environ["PATH"] = os.pathsep.join([str(Path(sys.executable).parent), os.environ["PATH"]])

# Days are UTC collection dates. end_offset makes today's partition available now.
daily = dg.DailyPartitionsDefinition(start_date="2026-12-01", timezone="UTC", end_offset=1)

dbt_project = DbtProject(project_dir=REPO_ROOT / "dbt", profiles_dir=REPO_ROOT / "dbt")


def manifest_is_stale() -> bool:
    """True when packages are missing or a dbt file changed since dbt last ran."""
    manifest = dbt_project.manifest_path
    if dbt_project.has_uninstalled_deps or not manifest.exists():
        return True
    files = [p for p in dbt_project.project_dir.rglob("*") if p.suffix in (".sql", ".yml", ".csv")]
    sources = [p for p in files if not {"target", "dbt_packages"} & set(p.parts)]
    return max(p.stat().st_mtime for p in sources) > manifest.stat().st_mtime


if manifest_is_stale():
    dbt_project.preparer.prepare(dbt_project)


def lake_asset(source: str) -> dg.AssetsDefinition:
    @dg.asset(
        key=["lake", source],
        partitions_def=daily,
        group_name="lake",
        kinds={"python", "parquet"},
        check_specs=[dg.AssetCheckSpec("all_files_parsed", asset=["lake", source])],
        description=f"One day of {source.replace('_', ' ')} snapshots, rebuilt from raw files.",
    )
    def _asset(context: dg.AssetExecutionContext):
        result = load_day(open_store(), source, context.partition_key)
        yield dg.MaterializeResult(
            metadata={"files": result.files, "rows": result.rows},
            check_results=[
                dg.AssetCheckResult(
                    check_name="all_files_parsed",
                    passed=not result.failed,
                    severity=dg.AssetCheckSeverity.WARN,
                    metadata={"failed": len(result.failed), "examples": result.failed[:5]},
                )
            ],
        )

    return _asset


@dg.asset_check(asset=["lake", "chain_controls"], blocking=False)
def collector_is_running() -> dg.AssetCheckResult:
    """Warn when the newest chain control snapshot is more than 30 minutes old."""
    store = open_store()
    dates = store.dates("chain_controls")
    keys = store.keys("chain_controls", dates[-1]) if dates else []
    newest = max((RawKey.parse(k).observed_at for k in keys), default=None)
    age = datetime.now(UTC) - newest if newest else None
    return dg.AssetCheckResult(
        passed=age is not None and age <= STALE_AFTER,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"newest_snapshot": newest.isoformat() if newest else "none"},
    )


# Run a test only once every table it reads has been built. By default dbt runs it as soon
# as the first one is, which can be a step too early.
READY_TESTS = ["--indirect-selection", "buildable"]


class Translator(DagsterDbtTranslator):
    def get_asset_key(self, props):
        if props["resource_type"] == "source":
            return dg.AssetKey(["lake", props["name"]])
        return dg.AssetKey(["warehouse", props["name"]])

    def get_group_name(self, props):
        return None if props["resource_type"] == "source" else props["fqn"][1]


@dbt_assets(
    manifest=dbt_project.manifest_path,
    select="tag:daily",
    partitions_def=daily,
    dagster_dbt_translator=Translator(),
    name="dbt_daily",
)
def dbt_daily(context: dg.AssetExecutionContext, dbt: DbtCliResource) -> Iterator:
    """Incremental models: replace only the day being run."""
    dates = json.dumps({"dt": context.partition_key})
    yield from dbt.cli(["build", *READY_TESTS, "--vars", dates], context=context).stream()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    exclude="tag:daily",
    dagster_dbt_translator=Translator(),
    name="dbt_history",
)
def dbt_history(context: dg.AssetExecutionContext, dbt: DbtCliResource) -> Iterator:
    """Models that need the whole history, such as closure episodes."""
    yield from dbt.cli(["build", *READY_TESTS], context=context).stream()


@dg.asset(
    key=["publish", "pass_report"],
    deps=[["warehouse", "pass_status"], ["warehouse", "forecast_vs_actual"]],
    group_name="publish",
    kinds={"python", "json"},
)
def pass_report() -> dg.MaterializeResult:
    """JSON summary: conditions now, and how the forecast has done."""
    path = data_dir() / "exports" / "pass_report.json"
    path.parent.mkdir(parents=True, exist_ok=True)

    with duckdb.connect(str(data_dir() / "winter_roads.duckdb"), read_only=True) as connection:
        # Without this, DuckDB writes times in the computer's own time zone.
        connection.execute("set TimeZone = 'UTC'")

        def records(sql: str) -> list[dict]:
            cursor = connection.execute(sql)
            names = [column[0] for column in cursor.description]
            return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]

        passes = records("select * from pass_status order by pass_name")
        outcomes = records(
            "select outcome, count(*) as days from forecast_vs_actual group by 1 order by 1"
        )

    report = {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "source": "Caltrans and the National Weather Service",
        "notice": "Not for travel decisions. Check quickmap.dot.ca.gov before driving.",
        "passes": passes,
        "forecast_outcomes": {row["outcome"]: row["days"] for row in outcomes},
    }
    path.write_text(json.dumps(report, indent=2, default=datetime.isoformat), encoding="utf-8")
    return dg.MaterializeResult(metadata={"path": str(path), "passes": len(passes)})


refresh = dg.define_asset_job("refresh", selection=dg.AssetSelection.all(), partitions_def=daily)


def days_with_new_files(store: RawStore, seen: dict[str, int]) -> dict[str, int]:
    """Days that have more files than when they were last loaded, with their file counts.

    Only the newest days, and the last few loaded before a break, can have gained files.
    Listing just those and any unseen days keeps R2 listing calls low.
    """
    dates = sorted({date for source in SOURCES for date in store.dates(source)})
    known = set(daily.get_partition_keys())
    may_have_grown = {*dates[-RECENT_DAYS:], *sorted(seen)[-RECENT_DAYS:]}
    to_check = [d for d in dates if d in known and (d not in seen or d in may_have_grown)]
    counts = {d: sum(len(store.keys(source, d)) for source in SOURCES) for d in to_check}
    return {date: count for date, count in counts.items() if count != seen.get(date)}


def failed_days(instance: dg.DagsterInstance, seen: dict[str, int]) -> dict[str, int]:
    """Days whose latest run failed, with the number of tries on the same files so far."""
    latest: dict[str, dg.DagsterRunStatus] = {}
    tries: dict[str, int] = {}
    # Newest first. A failed day is asked for again at the next check, so this reaches back
    # far enough.
    for run in instance.get_runs(dg.RunsFilter(job_name=refresh.name), limit=200):
        date = run.tags.get("dagster/partition")
        if date in seen:
            latest.setdefault(date, run.status)
            tries[date] = tries.get(date, 0) + (run.tags.get(FILES_TAG) == str(seen[date]))
    failed = [d for d, status in latest.items() if status == dg.DagsterRunStatus.FAILURE]
    return {date: tries[date] for date in sorted(failed)}


def request(date: str, files: int, attempt: int = 1) -> dg.RunRequest:
    return dg.RunRequest(
        run_key=f"{date}:{files}:{attempt}", partition_key=date, tags={FILES_TAG: str(files)}
    )


@dg.sensor(
    job=refresh,
    minimum_interval_seconds=900,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def new_raw_files(context: dg.SensorEvaluationContext):
    """Run a day again whenever raw files have arrived for it.

    The cursor remembers how many files each day had. A failed day is tried up to three
    times, then waits for new files.
    """
    seen: dict[str, int] = json.loads(context.cursor) if context.cursor else {}
    new = days_with_new_files(open_store(), seen)
    requests = [request(date, count) for date, count in new.items()]
    seen |= new
    asked = {r.partition_key for r in requests}
    for date, tries in failed_days(context.instance, seen).items():
        if date not in asked and tries < MAX_TRIES:
            requests.append(request(date, seen[date], tries + 1))
    if not requests:
        return dg.SkipReason("No new raw files.")
    return dg.SensorResult(run_requests=requests, cursor=json.dumps(seen))


defs = dg.Definitions(
    assets=[*(lake_asset(source) for source in SOURCES), dbt_daily, dbt_history, pass_report],
    asset_checks=[collector_is_running],
    jobs=[refresh],
    sensors=[new_raw_files],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
    # DuckDB allows one writer, so steps run one after another.
    executor=dg.in_process_executor,
)
