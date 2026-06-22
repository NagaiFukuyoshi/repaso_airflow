from airflow import DAG 
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import random
import logging

def crear_tabla():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = """
    CREATE TABLE IF NOT EXISTS registros_numeros (
        id SERIAL PRIMARY KEY,
        numero INTEGER,
        fecha DATE
    )   
    """
    hook.run(sql)

def insertar_numero(ti=None, **context):
    n = random.randint(1,100)
    fecha = context['ds']
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = "INSERT INTO registros_numeros (numero,fecha) VALUES (%s, %s)"
    hook.run(sql, parameters=(n, fecha))

def consultar_tabla():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = "SELECT * FROM registros_numeros"
    registros = hook.get_records(sql)
    if registros:
        for fila in registros:
            logging.info(f"ID: {fila[0]}, Número: {fila[1]}, Fecha: {fila[2]}")
    else:
        logging.info("La tabla 'registros_numeros' está vacía.")

default_args = {
    'start_date': datetime(2026, 6, 13)
}

with DAG (
    dag_id = 'postgres_demo',
    default_args = default_args,
    schedule_interval = '@daily',
    catchup = False,
    description = 'Pipeline para manejo de postgres',
    tags = ['ejercicio', 'postgres'],
) as dag:
    
    tarea_1 = PythonOperator(
        task_id = 'crear_tabla',
        python_callable = crear_tabla
    )
    
    tarea_2 = PythonOperator(
        task_id = 'insertar_numero',
        python_callable = insertar_numero
    )
    
    tarea_3 = PythonOperator(
        task_id = 'consultar_tabla',
        python_callable = consultar_tabla
    )
    
tarea_1 >> tarea_2 >> tarea_3