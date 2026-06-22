from airflow import DAG 
from airflow.operators.python import PythonOperator, BranchPythonOperator
from datetime import datetime
import random
import logging

def generar_numero(ti=None):
    n = random.randint(1,100)
    ti.xcom_push(key='numero', value=n)
    logging.info(f'El número aleatorio es: {n}')
    return n

def decidir_rama(ti=None):
    numero = ti.xcom_pull(task_ids='generar_numero', key='numero')
    if numero % 2 == 0:
        return 'es_par'
    else:
        return 'es_impar'

def tarea_par(ti=None):
    numero = ti.xcom_pull(task_ids='generar_numero', key='numero')
    logging.info(f'"El número {numero} es par"')

def tarea_impar(ti=None):
    numero = ti.xcom_pull(task_ids='generar_numero', key='numero')
    logging.info(f'"El número {numero} es impar"')

default_args = {
    'start_date': datetime(2026, 6, 11)
}

with DAG (
    dag_id = 'branch_par_impar',
    default_args = default_args,
    schedule_interval = None,
    catchup = False,
    description = 'Pipeline practica de branch',
    tags = ['ejercicio','branch'],
) as dag:
    
    tarea_1 = PythonOperator(
        task_id = 'generar_numero',
        python_callable = generar_numero
    )
    
    tarea_2 = BranchPythonOperator(
        task_id = 'decidir_rama',
        python_callable = decidir_rama
    )
    
    
    tarea_3 = PythonOperator(
        task_id = 'es_par',
        python_callable = tarea_par
    )
    
    
    tarea_4 = PythonOperator(
        task_id = 'es_impar',
        python_callable = tarea_impar
    )
    
tarea_1 >> tarea_2 >> [tarea_3, tarea_4]