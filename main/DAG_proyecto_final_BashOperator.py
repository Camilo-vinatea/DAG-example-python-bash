# import the libraries

from airflow.models import DAG # The DAG object; we'll need this to instantiate a DAG
from airflow.operators.bash_operator import BashOperator # Operators; you need this to write tasks!
from airflow.utils.dates import days_ago # This makes scheduling easy
from datetime import timedelta # This makes scheduling easy

#Defining DAG arguments
default_args = {
    'owner': 'dummy_user',
    'start_date': days_ago(0),
    'email': ['dummy_email@gmail.com'],
    'email_on_failure': True,
    'email_on_retry': True,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

#Defining DAG
dag = DAG(
    dag_id='ETL_toll_data',
    default_args=default_args,
    description='Apache Airflow Final Assignment',
    schedule_interval=timedelta(days=1),
)

#Define the unzip task
unzip_data = BashOperator(
    task_id='unzip_data',
    bash_command="tar -xvzf /home/project/airflow/dags/finalassignment/tolldata.tgz -C /home/project/airflow/dags/finalassignment",
    dag=dag,
)

#Define extract_data_from_csv task
extract_data_from_csv = BashOperator(
    task_id='extract_data_from_csv',
    bash_command="cut -d ',' -f1-4  /home/project/airflow/dags/finalassignment/vehicle-data.csv > /home/project/airflow/dags/finalassignment/csv_data.csv",
    dag=dag
)

# define extract_data_from_tsv task
extract_data_from_tsv = BashOperator(
    task_id='extract_data_from_tsv',
    bash_command="sed -i 's/\r$//' /home/project/airflow/dags/finalassignment/tollplaza-data.tsv | cut -f5-7 | tr '\t' ',' > /home/project/airflow/dags/finalassignment/tsv_data.csv",
    dag=dag,
)

# define extract_data_from_fixed_width task
extract_data_from_fixed_width = BashOperator(
    task_id='extract_data_from_fixed_width',
    bash_command="cut -c59-66 /home/project/airflow/dags/finalassignment/payment-data.txt | tr ' ' ',' > /home/project/airflow/dags/finalassignment/fixed_width_data.csv",
    dag=dag,
)

# define consolidate_data task
consolidate_data = BashOperator(
    task_id='consolidate_data',
    bash_command="paste /home/project/airflow/dags/finalassignment/csv_data.csv /home/project/airflow/dags/finalassignment/tsv_data.csv /home/project/airflow/dags/finalassignment/fixed_width_data.csv > /home/project/airflow/dags/finalassignment/extracted_data.csv",
    dag=dag,
)

# define transform_data task
transform_data = BashOperator(
    task_id='transform_data',
    bash_command="cut -d',' -f4 extracted_data.csv | tr '[a-z]' '[A-Z]' > /home/project/airflow/dags/finalassignment/transformed_data.csv",
    dag=dag,
)

# task pipeline
unzip_data >> extract_data_from_csv >> extract_data_from_tsv >> extract_data_from_fixed_width >> consolidate_data >> transform_data