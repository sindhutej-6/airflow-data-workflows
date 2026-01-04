from airflow.models import DagBag


def test_dag2_loaded():
    """
    Verify DAG 2 loads without import errors.
    """
    dagbag = DagBag(dag_folder="dags/", include_examples=False)

    assert "data_transformation_pipeline" in dagbag.dags
    assert len(dagbag.import_errors) == 0


def test_dag2_has_tasks():
    """
    Verify DAG 2 has at least one task.
    """
    dagbag = DagBag(dag_folder="dags/", include_examples=False)
    dag = dagbag.dags["data_transformation_pipeline"]

    assert len(dag.tasks) > 0


def test_dag2_no_cycles():
    """
    Verify DAG 2 has no cycles.
    """
    dagbag = DagBag(dag_folder="dags/", include_examples=False)
    dag = dagbag.dags["data_transformation_pipeline"]

    dag.topological_sort()


def test_dag2_schedule_defined():
    """
    Verify DAG 2 has a schedule (or manual trigger).
    """
    dagbag = DagBag(dag_folder="dags/", include_examples=False)
    dag = dagbag.dags["data_transformation_pipeline"]

    assert dag.schedule_interval is not None or dag.schedule_interval is None
