from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import logging

def contar_vocales(palabra,ti=None):
    vocales = 'aeiou'
    v = sum(1 for letra in palabra if letra.lower() in vocales)
    logging.info(f'Número de vocales: {v}')
    ti.xcom_push(key='vocales', value=v)
    return v

def contar_consonantes(palabra,ti=None):
    consonantes = "bcdfghjklmnpqrstvwxyz"
    c = sum(1 for letra in palabra if letra.lower() in consonantes)
    logging.info(f'Número de consonantes: {c}')
    ti.xcom_push(key='consonantes', value=c)
    return c

def mostrar_totales(ti=None):
    x = ti.xcom_pull(task_ids='contar_vocales',key='vocales')
    y = ti.xcom_pull(task_ids='contar_consonantes',key='consonantes')
    z = x + y
    logging.info(f'Vocales: {x}, Consonantes: {y}, Total letras: {z}')

default_args = {
    'start_date' : datetime(2026, 6, 11)
}

with DAG (
    dag_id = 'contador_de_palabras',
    default_args = default_args,
    schedule_interval = None,
    catchup = False,
    description = 'Contador de palabras con xcom',
    tags = ['xcom', 'ejercicio', 'contador']
) as dag:
    
    tarea_1 = PythonOperator(
        task_id = 'contar_vocales',
        python_callable = contar_vocales,
        op_kwargs = {'palabra':'airflow'}
    )
    
    tarea_2 = PythonOperator(
        task_id = 'contar_consonantes',
        python_callable = contar_consonantes,
        op_kwargs = {'palabra':'airflow'}
    )
        
    tarea_3 = PythonOperator(
        task_id = 'mostrar_totales',
        python_callable = mostrar_totales
    )

[tarea_1, tarea_2] >> tarea_3