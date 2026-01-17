import os
import shutil
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime, timedelta

# Settings
SNOWFLAKE_CONN_ID = "snowflake_default"
MINIO_CONN_ID = "minio_default"
TABLES = ["customers", "transactions", "accounts"]
BUCKET = os.getenv("MINIO_BUCKET")

def sync_minio_to_snowflake(table_name, **kwargs):
    """
    Atomic fuciton: Download from MinIO and uploads to snwoflake
    within the same scope to ensure file access.
    """
    
    # Use S3Hook (Configure 'aws_default' connection in Airflow UI)
    s3_hook = S3Hook(aws_conn_id=MINIO_CONN_ID)
    snowflake_hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
    
    prefix = f"{table_name}/"

    # 1.List Keys
    keys = s3_hook.list_keys(bucket_name=BUCKET, prefix=prefix)
    if not keys:
        print(f"No files found for {table_name}. Skipping.")
        return
    
    # 2. Use a Temporary Directory (Auto-cleanup)
    with tempfile.TemporaryDirectory() as tmp_dir:
        files_to_load = []

        # 3. Download Files
        for key in keys:
            # Skip if it's just the folder placeholder
            if key.endswith('/'): continue
            
            local_path = s3_hook.download_file(
                key=key,
                bucket_name=BUCKET_NAME,
                local_path=tmp_dir,
                preserve_file_name=True
            )
            print(f"Downloaded: {local_path}")
            files_to_load.append(local_path)

        if not files_to_load:
            return

        # 4. Upload to Snowflake Internal Stage
        # We use the connection object from the hook for raw cursor operations
        conn = snowflake_hook.get_conn()
        cursor = conn.cursor()

        try:
            # PUT files into the Table's internal stage
            for f in files_to_load:
                # PUT command requires file:// prefix for local files
                put_query = f"PUT file://{f} @%{table_name} AUTO_COMPRESS=TRUE"
                cursor.execute(put_query)
                print(f"Staged: {f}")

            # 5. Copy into Table
            copy_query = f"""
                COPY INTO {table_name}
                FROM @%{table_name}
                FILE_FORMAT=(TYPE=PARQUET)
                ON_ERROR='CONTINUE'
                PURGE=TRUE 
            """
            # PURGE=TRUE removes files from Snowflake stage after successful load
            cursor.execute(copy_query)
            print(f"Copy Complete for {table_name}")
            
        finally:
            cursor.close()
            conn.close()


default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="minio_to_snowflake_banking_v2",
    default_args=default_args,
    description="Load MinIO parquet into Snowflake RAW tables",
    schedule_interval="*/1 * * * *", 
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1
) as dag:

    for table in TABLES:
        task = PythonOperator(
            task_id=f"sync_{table}",
            python_callable=sync_minio_to_snowflake,
            op_kwargs={"table_name": table}
        )