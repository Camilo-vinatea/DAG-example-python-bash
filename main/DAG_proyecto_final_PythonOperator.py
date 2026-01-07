# import the libraries
import requests # Required to download file from url
import tarfile # Required to untar downloaded file
import csv # Required to read and write csv files
import os # Required to define the filepaths
from airflow.models import DAG # The DAG object; we'll need this to instantiate a DAG
from airflow.operators.python import PythonOperator # Operators; you need this to write tasks!
from airflow.utils.dates import days_ago # This makes scheduling easy
from datetime import timedelta # This makes scheduling easy

#Defining DAG arguments
default_args = {
    'owner': 'dummy_user',
    'start_date': days_ago(0),
    'email': ['dummy_email@example.com'],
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

def download_dataset():
    url = 'https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/IBM-DB0250EN-SkillsNetwork/labs/Final%20Assignment/tolldata.tgz'
    filename = 'tolldata.tgz'
    target_dir = '/home/project/airflow/dags/python_etl/staging'
    filepath = os.path.join(target_dir, filename)
    response = requests.get(url)
    response.raise_for_status()
    with open(filename, 'wb') as f:
        f.write(response.content)

def untar_dataset():
    tar_path = '/home/project/airflow/dags/python_etl/staging/tolldata.tgz'
    extract_to = '/home/project/airflow/dags/python_etl/staging/extracted'
    with tarfile.open(tar_path, "r:*") as tar:
        tar.extractall(path=extract_to)

def extract_data_from_csv():
    input_file = '/home/project/airflow/dags/python_etl/staging/extracted/vehicle-data.csv'
    output_file = '/home/project/airflow/dags/python_etl/staging/csv_data.csv'
    with open(input_file, 'r') as finput, open (output_file, 'w') as foutput:
        reader = csv.reader(finput)
        writer = csv.writer(foutput)
        for row in reader:
            writer.writerow(row[:4])

def extract_data_from_tsv():
    input_file = '/home/project/airflow/dags/python_etl/staging/extracted/tollplaza-data.tsv'
    output_file = '/home/project/airflow/dags/python_etl/staging/tsv_data.csv'
    with open(input_file, 'r', newline='', encoding='utf-8') as finput, open (output_file, 'w') as foutput:
        reader = csv.reader(finput, delimiter = '\t')
        writer = csv.writer(foutput, delimiter = ',')
        for row in reader:
            writer.writerow(row[4:7])

def extract_data_from_fixed_width():
    input_file = '/home/project/airflow/dags/python_etl/staging/extracted/payment-data.txt'
    output_file = '/home/project/airflow/dags/python_etl/staging/fixed_width_data.csv'
    with open(input_file, 'r', encoding='utf-8') as finput, open (output_file, 'w', encoding='utf-8') as foutput:
        for row in finput:
            segment = row[58:66]
            segment = segment.replace(' ',',')
            foutput.write(segment + '\n')

def consolidate_data():
    file1 = '/home/project/airflow/dags/python_etl/staging/csv_data.csv'
    file2 = '/home/project/airflow/dags/python_etl/staging/tsv_data.csv'
    file3 = '/home/project/airflow/dags/python_etl/staging/fixed_width_data.csv'
    output_file = '/home/project/airflow/dags/python_etl/staging/extracted_data.csv'
    with open(file1, 'r', encoding='utf-8') as f1, open(file2, 'r', encoding='utf-8') as f2, open(file3, 'r', encoding='utf-8') as f3, open(output_file, 'w', encoding='utf-8') as out:
        for line1, line2, line3 in zip(f1, f2, f3):
            # strip() elimina saltos de línea para evitar dobles \n
            combined = ",".join([
                line1.rstrip("\n"),
                line2.rstrip("\n"),
                line3.rstrip("\n")
            ])
            out.write(combined + "\n")

def transform_data():
    input_file = '/home/project/airflow/dags/python_etl/staging/extracted_data.csv'
    output_file = '/home/project/airflow/dags/python_etl/staging/transformed_data.csv'
    with open(input_file, 'r', encoding='utf-8', newline = '') as finput, open(output_file, 'w', encoding='utf-8', newline = '') as foutput:
        reader = csv.reader(finput)
        writer = csv.writer(foutput)
        for row in reader:
            row[3] = row[3].upper()
            writer.writerow(row)

#Define the download_dataset task
task_download = PythonOperator(
    task_id='download_dataset',
    python_callable=download_dataset,
    dag = dag
)

#Define the untar_dataset task
task_untar = PythonOperator(
    task_id='untar_dataset',
    python_callable=untar_dataset,
    dag = dag
)

#Define the extract_data_from_csv task
task_extract_csv = PythonOperator(
    task_id='extract_data_from_csv',
    python_callable=extract_data_from_csv,
    dag = dag
)

#Define the extract_data_from_csv task
task_extract_tsv = PythonOperator(
    task_id='extract_data_from_tsv',
    python_callable=extract_data_from_tsv,
    dag = dag
)

#Define the extract_data_from_csv task
task_extract_fixed = PythonOperator(
    task_id='extract_data_from_fixed_width',
    python_callable=extract_data_from_fixed_width,
    dag = dag
)

#Define the consolidate_data task
task_consolidate = PythonOperator(
    task_id='consolidate_data',
    python_callable=consolidate_data,
    dag = dag
)

#Define the transform_data task
task_transform = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    dag = dag
)

# task pipeline
task_download >> task_untar >> task_extract_csv >> task_extract_tsv >> task_extract_fixed >> task_consolidate >> task_transform