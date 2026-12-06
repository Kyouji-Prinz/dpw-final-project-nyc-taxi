"""DAG structure, syntax, and task definition integrity tests."""

import ast
from pathlib import Path

DAG_FILE = Path(__file__).resolve().parents[2] / "dags" / "nyc_taxi_pipeline_dag.py"


def test_dag_file_exists_and_parses_cleanly():
    assert DAG_FILE.exists(), "DAG file not found"
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    assert isinstance(tree, ast.Module)


def test_dag_contains_required_tasks_and_callbacks():
    source = DAG_FILE.read_text(encoding="utf-8")
    required_markers = [
        'dag_id="nyc_taxi_end_to_end_pipeline"',
        'task_id="ingest_data"',
        'task_id="validate_data"',
        'task_id="transform_data"',
        'task_id="load_warehouse"',
        'task_id="run_analytics"',
        "on_failure_callback",
        "on_retry_callback",
        "simulate_failure",
    ]
    for marker in required_markers:
        assert marker in source, f"Missing required DAG element: {marker}"
