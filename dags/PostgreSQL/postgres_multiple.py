from airflow import DAG 
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import random
import logging

def crear_tabla():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = """
    CREATE TABLE IF NOT EXISTS numeros (
        id SERIAL PRIMARY KEY,
        numero INTEGER,
        fecha DATE
    )
    """
    hook.run(sql)

def generar_numeros(ti=None):
    n = [random.randint(1,100) for _ in range(10)]
    ti.xcom_push(key='num', value=n)
    logging.info(f'Los números aleatorios son: {n}')
    return n

def guardar_numeros(ti=None, **context):
    numeros = ti.xcom_pull(task_ids='generar_numeros', key='num')
    fecha = context['ds']
    hook = PostgresHook(postgres_conn_id='postgres_default')
    lista_valores = [(n, fecha) for n in numeros]
    hook.insert_rows(
        table="numeros",
        rows=lista_valores,
        target_fields=["numero", "fecha"]
    )
    logging.info(f"Insertados {len(lista_valores)} registros en la tabla numeros.")


def mostrar_datos():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = "SELECT * FROM numeros"
    datos = hook.get_records(sql)
    if datos:
        for fila in datos:
            logging.info(f'ID: {fila[0]}, Número: {fila[1]}, Fecha: {fila[2]}')
    else:
        logging.info("La tabla 'numeros' está vacía.")

default_args = {
    'start_date': datetime(2026, 6, 14)
}

with DAG (
    dag_id='postgres_multiple',
    default_args=default_args,
    schedule_interval='@daily',   # CORREGIDO
    catchup=False,
    description='Pipeline de multiples ingresos en postgres',
    tags=['ejercicio', 'postgres'],
) as dag:
    
    t1 = PythonOperator(
        task_id='crear_tabla',
        python_callable=crear_tabla
    )
    
    t2 = PythonOperator(
        task_id='generar_numeros',
        python_callable=generar_numeros
    )
    
    t3 = PythonOperator(
        task_id='guardar_numeros',
        python_callable=guardar_numeros
    )
    
    t4 = PythonOperator(
        task_id='mostrar_datos',
        python_callable=mostrar_datos
    )
    
t1 >> t2 >> t3 >> t4