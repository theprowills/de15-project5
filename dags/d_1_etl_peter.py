
# Airflow Dependencies
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowSkipException
from airflow.models import Connection

# ETL Dependencies
from datetime import datetime
from google.oauth2 import service_account
from googleapiclient.discovery import build
from sqlalchemy import create_engine
import requests
import pandas as pd
import re

def get_file_list(folder_id):
    credentials = service_account.Credentials.from_service_account_file(
        '/opt/airflow/dags/credentials/service-account.json', scopes=['https://www.googleapis.com/auth/drive.readonly']
    )
    drive_service = build('drive', 'v3', credentials=credentials)
    
    results = drive_service.files().list(
        q=f"'{folder_id}' in parents", fields="files(id, name)"
    ).execute()

    files = results.get('files', [])

    if not files:
        print('No files found in the folder.')
        return []
    else:
        data = []
        print('Files in the folder:')
        for file in files:
            print(f'{file["name"]} ({file["id"]})')
            data.append({'name': file["name"], 'id':file["id"]})
        return data

def download_from_fileID(file_id, filename):
    csv_url = f'https://drive.google.com/uc?id={file_id}'
    print(f'downloading ... {csv_url}')
    response = requests.get(csv_url)
    if response.status_code == 200:
        with open(f'{filename}', 'wb') as file:
            file.write(response.content)
    else:
        print("Failed to download the CSV.")

def transform_extract_user_agent(items):
    user_agent = items['UserAgent']
    browser_regex = r"(\w+)/\d+\.\d+"
    os_regex = r"\(([^;]+)"
    # Extract browser and OS information
    browser_match = re.search(browser_regex, user_agent)
    os_match = re.search(os_regex, user_agent)

    browser_info = browser_match.group(1) if browser_match else "N/A"
    os_info = os_match.group(1) if os_match else "N/A"

    new_columns = pd.Series({
        'browser_info': browser_info,
        'operating_system': os_info
    })
    return new_columns


def fun_check_if_file_exists(**context):
    execution_date = context['execution_date'].strftime('%Y-%m-%d')
    for file in get_file_list('181R-ug68jYWaI9vBttHnHbt7cTQbuZ1s'):
        if execution_date in file['name']:
            return True
    raise AirflowSkipException

def fun_etl(**context):
    data = None
    execution_date = context['execution_date'].strftime('%Y-%m-%d')
    for file in get_file_list('181R-ug68jYWaI9vBttHnHbt7cTQbuZ1s'):
        if execution_date in file['name']:
            # Extract
            download_from_fileID(file['id'], file['name'])
            data = pd.read_csv(file['name'])
    try:
        
        print("Data from Google Drive : ")
        print(data.head())
        print(data.info())
        
        # Extract-Transform 
        new_columns = data.apply(transform_extract_user_agent, axis=1)
        df = pd.concat([data, new_columns], axis=1)
        df['execution_date'] = execution_date

        print("After Transform : ")  
        print(df.head())
        print(df.info())
    except Exception as e:
        print("Failed to parse data")
        print(e)
    
    # Load
    config = Connection.get_connection_from_secrets("gdrive_etl_connection")
    db_params = {
        "user": config.login,
        "password": config.password,
        "host": config.host,
        "port": config.port,
        "database": config.schema
    }

    engine = create_engine(
        # postgresql://airflow:airflow@172.18.0.2:5434/postgres
        f'postgresql://{db_params["user"]}:{db_params["password"]}@{db_params["host"]}:{db_params["port"]}/{db_params["database"]}')
    schema_name = "public"
    table_name = "users_visitor_peter"
    df.to_sql(table_name, engine, schema=schema_name, if_exists='append', index=False)
    engine.dispose()


with DAG(
    dag_id='d_1_etl_peter',
    start_date=datetime(2023, 10, 1),
    end_date=datetime(2023, 11, 1),
    schedule_interval='00 23 * * *',
    catchup=True,
    max_active_runs=1
) as dag:

    start_task = EmptyOperator(
        task_id='start'
    )

    op_check_file_if_exists = PythonOperator(
        task_id='check_if_file_exist',
        python_callable=fun_check_if_file_exists
    )

    op_etl = PythonOperator(
        task_id='etl',
        python_callable=fun_etl
    )


    end_task = EmptyOperator(
        task_id='end'
    )

start_task >> op_check_file_if_exists >> op_etl >> end_task 