"""Run the fictional storm through every asset, then check the answers."""

import json

import dagster as dg
import duckdb
import pytest

from winter_roads.raw_store import LocalStore
from winter_roads.sample import DAYS, write_sample


@pytest.fixture(scope="module")
def pipeline(tmp_path_factory):
    root = tmp_path_factory.mktemp("data")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("WINTER_ROADS_DATA_DIR", str(root))
        patch.setenv("WINTER_ROADS_LOCAL_ONLY", "1")
        store = LocalStore(root)
        write_sample(store)
        # A truncated download must not stop the day from loading.
        store.write("raw/chain_controls/dt=2026-12-01/d03/20261201T000500Z.json.gz", b'{"data": [')

        from winter_roads import definitions

        job = definitions.defs.get_job_def("refresh")
        for day in DAYS:
            assert job.execute_in_process(partition_key=day).success
        yield root, definitions, job


def query(root, sql):
    with duckdb.connect(str(root / "winter_roads.duckdb"), read_only=True) as connection:
        return connection.execute(sql).fetchall()


def test_storm_becomes_episodes(pipeline):
    root, _, _ = pipeline
    rows = query(
        root,
        """
        select status, strftime(timezone('America/Los_Angeles', started_at), '%d %H:%M')
        from fct_chain_control_episodes
        where point_id = 'SAMPLE-DONNER' and not starts_after_gap
        order by started_at
        """,
    )
    assert rows == [
        ("R-0", "20 12:00"),  # in November, long before the first snapshot
        ("R-1", "02 09:12"),
        ("R-2", "02 11:47"),
        ("HT", "02 16:05"),
        ("R-2", "02 18:31"),
        ("R-0", "03 05:20"),
    ]


def test_forecast_is_scored(pipeline):
    root, _, _ = pipeline
    rows = query(
        root,
        "select pass_id, outcome from forecast_vs_actual where report_date = '2026-12-02'",
    )
    outcomes = dict(rows)
    assert outcomes["donner"] == outcomes["echo"] == "hit"
    assert outcomes["conway"] == "miss"
    assert outcomes["carson"] == "false alarm"
    # A seasonal gate that is shut all day says nothing about the forecast.
    assert "ebbetts" not in outcomes


def test_lane_closure_states(pipeline):
    root, _, _ = pipeline
    rows = query(
        root, "select closure_id, state, start_delay_minutes, pass_id from fct_lane_closures"
    )
    assert sorted(rows) == [
        ("CANCELLED", "cancelled", None, "donner"),
        ("FINISHED", "finished", 25, "donner"),
    ]


def test_replaying_a_day_changes_nothing(pipeline):
    root, _, job = pipeline
    counts = """
        select (select count(*) from stg_chain_controls),
            (select count(*) from fct_chain_control_episodes)
    """
    before = query(root, counts)
    assert job.execute_in_process(partition_key="2026-12-02").success
    assert query(root, counts) == before


def test_pass_report(pipeline):
    root, _, _ = pipeline
    report = json.loads((root / "exports" / "pass_report.json").read_text())
    assert len(report["passes"]) == 8
    ebbetts = next(p for p in report["passes"] if p["pass_id"] == "ebbetts")
    assert ebbetts["category"] == "closed"
    # Collection stopped for two hours after this change, which must not reset it.
    donner = next(p for p in report["passes"] if p["pass_id"] == "donner")
    assert donner["since"] == "2026-12-03T13:20:00+00:00"


def test_update_loads_only_days_with_new_files(pipeline, capsys):
    root, definitions, _ = pipeline
    counts = definitions.days_with_new_files(LocalStore(root), {})
    assert list(counts) == DAYS
    record = root / "loaded.json"
    record.write_text(json.dumps(counts | {DAYS[-1]: 1}))

    from winter_roads import update

    update.main()
    assert [line for line in capsys.readouterr().out.splitlines() if "Loading" in line] == [
        f"Loading {DAYS[-1]} ({counts[DAYS[-1]]} files)"
    ]
    assert json.loads(record.read_text()) == counts
    with pytest.raises(SystemExit, match="No new raw files"):
        update.main()


def check_for_files(definitions, cursor=None, instance=None):
    instance = instance or dg.DagsterInstance.ephemeral()
    return definitions.new_raw_files(dg.build_sensor_context(instance=instance, cursor=cursor))


def test_sensor_only_reruns_days_with_new_files(pipeline):
    root, definitions, _ = pipeline
    first = check_for_files(definitions)
    assert [r.partition_key for r in first.run_requests] == DAYS
    second = check_for_files(definitions, first.cursor)
    assert isinstance(second, dg.SkipReason)

    LocalStore(root).write("raw/weather/dt=2026-12-04/donner/20261204T115500Z.json.gz", b"{}")
    third = check_for_files(definitions, first.cursor)
    assert [r.partition_key for r in third.run_requests] == ["2026-12-04"]


def test_sensor_finishes_a_day_that_was_partly_loaded(tmp_path, monkeypatch, pipeline):
    _, definitions, _ = pipeline
    monkeypatch.setenv("WINTER_ROADS_DATA_DIR", str(tmp_path))
    store = LocalStore(tmp_path)

    def collect(day: int, hour: int) -> None:
        name = f"202612{day:02}T{hour:02}0000Z.json.gz"
        store.write(f"raw/weather/dt=2026-12-{day:02}/donner/{name}", b"{}")

    collect(1, 0)
    first = check_for_files(definitions)
    # Dagster is closed while the rest of day 1 and six more days are collected.
    collect(1, 12)
    for day in range(2, 8):
        collect(day, 0)
    later = check_for_files(definitions, first.cursor)
    assert [r.partition_key for r in later.run_requests] == [f"2026-12-0{d}" for d in range(1, 8)]


def test_sensor_tries_a_failed_day_three_times(tmp_path, monkeypatch, pipeline):
    _, definitions, job = pipeline
    monkeypatch.setenv("WINTER_ROADS_DATA_DIR", str(tmp_path))
    store = LocalStore(tmp_path)
    # The only file is unreadable, so the run stops before dbt.
    store.write("raw/weather/dt=2026-12-01/donner/20261201T000000Z.json.gz", b"{}")

    with dg.DagsterInstance.ephemeral() as instance:
        cursor, keys = None, []
        for _ in range(3):
            result = check_for_files(definitions, cursor, instance)
            [run] = result.run_requests
            cursor = result.cursor
            keys.append(run.run_key)
            job.execute_in_process(
                partition_key=run.partition_key,
                tags=run.tags,
                instance=instance,
                raise_on_error=False,
            )
        # Dagster ignores a run key that it has seen before.
        assert len(set(keys)) == 3
        assert isinstance(check_for_files(definitions, cursor, instance), dg.SkipReason)

        store.write("raw/weather/dt=2026-12-01/donner/20261201T004000Z.json.gz", b"{}")
        [run] = check_for_files(definitions, cursor, instance).run_requests
        assert run.partition_key == "2026-12-01"
