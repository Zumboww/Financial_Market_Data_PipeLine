import os
os.chdir("/opt/airflow")

from datetime import datetime, timezone

from airflow.dag_processing.dagbag import DagBag
from airflow.models.dag import DagModel
from airflow.models.dag_version import DagVersion
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagrun import DagRun
from airflow.models.serialized_dag import SerializedDagModel
from airflow.utils import timezone as tz
from sqlalchemy import select
from sqlalchemy.orm import Session
from airflow.settings import engine

bag = DagBag("/opt/airflow/dags")
print(f"Parsed {len(bag.dags)} dags")

with Session(engine) as session:
    bundle = session.execute(
        select(DagBundleModel).where(DagBundleModel.name == "dags-folder")
    ).scalar_one_or_none()
    if not bundle:
        bundle = DagBundleModel(name="dags-folder")
        session.add(bundle)
        session.flush()
    print(f"Bundle: {bundle.name}")

    for dag_id, dag in bag.dags.items():
        existing = session.execute(
            select(DagModel).where(DagModel.dag_id == dag_id)
        ).scalar_one_or_none()

        if not existing:
            dag_model = DagModel(
                dag_id=dag_id,
                is_paused=True,
                description=getattr(dag, "description", None) or "",
                fileloc=dag.filepath if hasattr(dag, "filepath") else "",
                bundle_name="dags-folder",
                owners="zumboww",
            )
            session.add(dag_model)
            session.flush()

            # create serialized dag
            SerializedDagModel.bulk_sync_to_db([dag], session=session)

            dv = DagVersion(version_number=1, dag_id=dag_id, bundle_name="dags-folder")
            session.add(dv)
            print(f"Created DagModel: {dag_id}")
        else:
            print(f"DagModel already exists: {dag_id}")

    session.commit()
    print("DAG sync completed successfully")
