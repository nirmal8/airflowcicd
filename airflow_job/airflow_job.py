from datetime import datetime, timedelta
import uuid  # Import UUID for unique batch IDs
from airflow import DAG
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from airflow.models import Variable

# DAG default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2026, 12, 22),
}
dag = DAG(
    dag_id = "airflow_cicd_project",
    default_args = default_args,
    schedule = None,
    catchup = False
)
env = Variable.get("env")
gcs_bucket = Variable.get("gcs_bucket")
bq_project = Variable.get("bq_project")
bq_dataset = Variable.get("bq_dataset")
tables = Variable.get("tables",deserialize_json = True)
transformed_table = tables["transformed_table"]
route_insights_table = tables["route_insights_table"]
origin_insights_table = tables["origin_insights_table"]
batch_id = f"airflow-cicd-batch-{env}-{str(uuid.uuid4())[:8]}"
file_sensor = GCSObjectExistenceSensor(
    dag = dag,
    task_id = "filesensortask",
    bucket = gcs_bucket,
    object = f"source-{env}/flight_booking.csv",
    google_cloud_conn_id="google_cloud_default",
    timeout = 300,
    poke_interval = 30,
    mode = "poke"
)
batch_details = {
    "pyspark_batch":{
        "main_python_file_uri":f"gs://{gcs_bucket}/spark-job/spark_transformation_job.py",
        "args": [
            f"--env={env}",
            f"--gcs_bucket={gcs_bucket}",
            f"--bq_project={bq_project}",
            f"--bq_dataset={bq_dataset}",
            f"--transformed_table={transformed_table}",
            f"--route_insights_table={route_insights_table}",
            f"--origin_insights_table={origin_insights_table}"
        ]
    },
    "runtime_config":{
        "version":"2.2"
    },
    "environment_config":{
        "execution_config":{
            "service_account": "129566618032-compute@developer.gserviceaccount.com",
            "network_uri": "projects/de-practice-lab-512112/global/networks/default",
            "subnetwork_uri": "projects/de-practice-lab-512112/regions/us-central1/subnetworks/default",
        }
    }
}
pyspark_task = DataprocCreateBatchOperator(
    dag = dag,
    task_id = "run_spark_job_serverless",
    batch = batch_details,
    batch_id = batch_id,
    project_id = "de-practice-lab-512112",
    region = "us-central1",
    gcp_conn_id = "google_cloud_default"
)
file_sensor >> pyspark_task
