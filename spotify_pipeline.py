from airflow import DAG
from airflow.providers.amazon.aws.operators.lambda_function import LambdaInvokeFunctionOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.hooks.glue import GlueJobHook
from airflow.exceptions import AirflowSkipException
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 6, 19),
    'email_on_failure': False,
    'email_on_retry': False,
}

dag = DAG('lambda_trigger_dag',
         default_args=default_args,
         description='DAG to trigger Lambda functions and check S3 upload',
         schedule=timedelta(days=1),
         catchup=False) 

# Task to invoke the first Lambda function
trigger_first_lambda = LambdaInvokeFunctionOperator(
    task_id='trigger_extract_lambda',
    function_name='spotify_api_data_extract',
    aws_conn_id='aws_s3_airbnb',
    region_name="us-east-1",
    dag=dag,
)

# Task to check if data is uploaded to S3
check_s3_upload = S3KeySensor(
    task_id='check_s3_upload',
    bucket_key='s3://spotify-etl-project-major-v2/raw_data/to_processed/*',
    wildcard_match=True,
    aws_conn_id='aws_s3_airbnb',
    timeout=60 * 60,
    poke_interval=60,
    dag=dag,
)

# FIXED: AWS Glue Job with proper ScriptLocation in Command
trigger_glue_job = GlueJobOperator(
    task_id='trigger_glue_job',
    job_name='spotify_transformation_spark',
    script_location='s3://aws-glue-assets-907713623481-us-east-1/scripts/spotify_tranformation_spark.py',
    aws_conn_id='aws_s3_airbnb',
    region_name='us-east-1',
    iam_role_name='spotify_glue_iam_role',
    s3_bucket='aws-glue-assets-907713623481-us-east-1',
    # CRITICAL: Include ScriptLocation in Command configuration
    create_job_kwargs={
        "GlueVersion": "5.0",
        "Command": {
            "Name": "glueetl",
            "ScriptLocation": "s3://aws-glue-assets-907713623481-us-east-1/scripts/spotify_tranformation_spark.py",  # REQUIRED
            "PythonVersion": "3"
        },
        "Role": "arn:aws:iam::907713623481:role/spotify_glue_iam_role",  # Full ARN required
        "WorkerType": "G.1X",
        "NumberOfWorkers": 2,
        "DefaultArguments": {
            "--enable-glue-datacatalog": "",
            "--enable-continuous-cloudwatch-log": "true",
            "--enable-spark-ui": "true",
            "--TempDir": "s3://aws-glue-assets-907713623481-us-east-1/temp/"
        }
    },
    update_config=True,
    dag=dag
)

trigger_first_lambda >> check_s3_upload >> trigger_glue_job
