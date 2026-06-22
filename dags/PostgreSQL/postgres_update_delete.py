from airflow import DAG 
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import random
import logging

def crear_tabla():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = """
    CREATE TABLE IF NOT EXISTS num (
        id SERIAL PRIMARY KEY,
        numero INTEGER,
        fecha DATE
    )
    """
    hook.run(sql)

def generar_numeros(ti=None):
    n = [random.randint(1, 100) for _ in range(5)]
    ti.xcom_push(key='n', value=n)
    logging.info(f'Los números aleatorios son: {n}')
    return n

def insertar_datos(ti=None, **context):
    numeros = ti.xcom_pull(task_ids='generar_numeros', key='n')
    fecha = context['ds']
    hook = PostgresHook(postgres_conn_id='postgres_default')
    lista = [(n, fecha) for n in numeros]
    hook.insert_rows(
        table = 'num',
        rows = lista,
        target_fields = ('numero', 'fecha')
    )

def actualizar_datos():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = "UPDATE num SET numero = numero + 10 WHERE numero < 50"
    hook.run(sql)

def eliminar_datos():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = "DELETE FROM num WHERE numero > 80"
    hook.run(sql)
    logging.info("Se eliminaron los registros con numero > 80.")

def consultar_datos():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = "SELECT * FROM num"
    data = hook.get_records(sql)
    if data:
        for fila in data:
            logging.info(f'ID: {fila[0]}, Número: {fila[1]}, Fecha: {fila[2]}')
    else:
        logging.info('La tabla "num" está vacía')

default_args = {
    'start_date': datetime(2026, 6, 1)
}

with DAG (
    dag_id = 'postgres_update_delete',
    default_args = default_args,
    schedule_interval = '@daily',
    catchup = False,
    description = 'Pipeline para actualizar y eliminar registros en SQL',
    tags = ['ejercicio','postgres','hook','delete','update']
) as dag:
    
    t1 = PythonOperator(
        task_id = 'crear_tabla',
        python_callable = crear_tabla
    )
    
    t2 = PythonOperator(
        task_id = 'generar_numeros',
        python_callable = generar_numeros
    )
    
    t3 = PythonOperator(
        task_id = 'insertar_datos',
        python_callable = insertar_datos
    )
    
    t4 = PythonOperator(
        task_id = 'actualizar_datos',
        python_callable = actualizar_datos
    )
    
    t5 = PythonOperator(
        task_id = 'eliminar_datos',
        python_callable = eliminar_datos
    )
    
    t6 = PythonOperator(
        task_id = 'consultar_datos',
        python_callable = consultar_datos,
        trigger_rule = 'all_done'
    )
    
    t1 >> t2 >> t3 >> t4 >> t5 >> t6