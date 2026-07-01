from datetime import timedelta, datetime
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.empty import EmptyOperator
import sqlite3
import os
import pandas as pd

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

dag = DAG(
    'user_etl_pipeline',
    default_args=default_args,
    description='A DAG for users etl',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
)

def setup_database():
    db_path = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'users.db')
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    cursor.execute(
        '''
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY,
            first_name TEXT,
            last_name TEXT,
            full_name TEXT,
            email TEXT,
            gender TEXT,
            ip_address TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        '''
    )

    conn.commit()
    conn.close()

def extract_data():
    print('Extracting data...')
    csv_path = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'users.csv')
    df = pd.read_csv(csv_path)
    return df.to_dict('records')

def transform_data(**context):
    print('Transforming data...')
    data = context['task_instance'].xcom_pull(task_ids='extract')

    df = pd.DataFrame(data)
    df = df.dropna(how='all')
    df['first_name'] = df['first_name'].str.title()
    df['last_name'] = df['last_name'].str.title()
    df['full_name'] = df['first_name'] + ' ' + df['last_name']
    df['gender'] = df['gender'].str.strip().str.lower().replace({
        'male': 'M',
        'female': 'F'
    })
    return df.to_dict('records')

def load_data(**context):
    print('Loading data...')
    data = context['task_instance'].xcom_pull(task_ids='transform')

    db_path = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'users.db')
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    users_to_insert = [
        (
            user.get('id'),
            user.get('first_name'),
            user.get('last_name'),
            user.get('full_name'),
            user.get('email'),
            user.get('gender'),
            user.get('ip_address')
        ) for user in data
    ]

    cursor.executemany('''
        INSERT INTO users (
            id, 
            first_name, 
            last_name, 
            full_name, 
            email, 
            gender, 
            ip_address
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
    ''', users_to_insert)

    conn.commit()
    conn.close()
    print('Data loaded successfully!')

start_task = EmptyOperator(
    task_id='start',
    dag=dag,
)

extract_task = PythonOperator(
    task_id='extract',
    python_callable=extract_data,
    dag=dag,
)

transform_task = PythonOperator(
    task_id='transform',
    python_callable=transform_data,
    dag=dag
)

load_task = PythonOperator(
    task_id='load',
    python_callable=load_data,
    dag=dag
)

end_task = EmptyOperator(
    task_id='end',
    dag=dag,
)

setup_database_task = PythonOperator(
    task_id='setup_database',
    python_callable=setup_database,
    dag=dag,
)

start_task >> setup_database_task >> extract_task >> transform_task >> load_task >> end_task
