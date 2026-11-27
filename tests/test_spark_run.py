"""Runs a few real workloads at small scale and checks the log tells them apart."""
import pytest

from sparkcost.eventlog import read_tasks
from sparkcost.report import costs
from sparkcost.workloads import run_all


@pytest.fixture(scope="module")
def tasks(tmp_path_factory):
    return read_tasks(run_all(tmp_path_factory.mktemp("logs"), scale=1,
                              only=["join_without_broadcast", "join_with_broadcast", "reused_without_cache"]))


def test_every_workload_is_attributed(tasks):
    assert {"join_without_broadcast", "join_with_broadcast", "reused_without_cache"} <= set(tasks.workload)


def test_broadcast_removes_the_shuffle(tasks):
    c = costs(tasks).set_index("workload")
    assert c.loc["join_with_broadcast", "shuffle_mb"] < 0.1 * c.loc["join_without_broadcast", "shuffle_mb"]


def test_reuse_without_cache_reads_input_three_times(tasks):
    c = costs(tasks).set_index("workload")
    assert c.loc["reused_without_cache", "input_rows_m"] == pytest.approx(6.0, rel=0.01)
