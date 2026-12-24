from airflow.sdk import DAG
from airflow.providers.standard.operators.python  import PythonOperator
from datetime import datetime, timedelta
import sys
from pathlib import Path
SCRIPTS_DIR = Path(__file__).resolve().parent.parent / "scripts"
sys.path.insert(0, str(SCRIPTS_DIR))

from extraction_main import (
    run_google_sheet_extraction,
    run_postgres_extraction,
    run_s3_extraction,
)

from transform import transform


with DAG(
    dag_id = 'etl',
    default_args = {
    'depends_on_past': False,
    'retries': 3,
    'retry_delay':timedelta(minutes=3)
    },
    start_date = datetime(2026,12, 22),
    description = 'CDE orchestration DAG',
    schedule='@once',
    catchup=True,
    tags=['cde','core_engineer', 'airflow','capstone_project']
) as dag:
    t1 = PythonOperator(
        task_id="extract_postgres",
        python_callable=run_postgres_extraction,
    )

    t2 = PythonOperator(
        task_id="extract_google_drive",
        python_callable=run_google_sheet_extraction,
    )

    t3 = PythonOperator(
        task_id="extract_s3_bucket",
        python_callable=run_s3_extraction,
    )

    transform = PythonOperator(
        task_id = "transform",
        python_callable=transform
    )

t1 >> t2 >> t3 >> transform
