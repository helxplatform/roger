"""index_only must wipe every ES index before any dataset re-indexes.

Dug skips existing concepts and merges into existing variable/study/section
docs, so without the wipe stale ids and search terms survive a re-index.
Needs airflow importable (e.g. inside the Roger image); skips elsewhere.
"""

import os
import runpy

import pytest

pytest.importorskip("roger.tasks")

DAG_FILE = os.path.join(os.path.dirname(__file__), "..", "..", "dags",
                        "index_only.py")


def test_wipe_runs_before_every_index_task(monkeypatch):
    monkeypatch.setenv("ROGER_DUG__INPUTS_DATA__SETS",
                       "heal-mds-studies:main,heal-cdes:main")
    tasks = runpy.run_path(DAG_FILE)["dag"].task_dict

    assert tasks["init"].downstream_task_ids == {"wipe_es_indexes"}
    index_tasks = [t for t in tasks.values()
                   if ".index_" in t.task_id or ".validate_" in t.task_id]
    assert len(index_tasks) == 8  # 2 datasets x (index+validate) x 2
    for t in index_tasks:
        assert "wipe_es_indexes" in t.get_flat_relative_ids(upstream=True), \
            t.task_id
