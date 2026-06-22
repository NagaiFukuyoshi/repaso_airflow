from airflow import DAG 
from airflow.operators.python import PythonOperator, BranchPythonOperator
from datetime import datetime
import random
import logging

def generar_numeros(ti=None):
    num_a = random.randint(1,100)
    num_b = random.randint(1,100)
    ti.xcom_push(key='num_a', value=num_a)
    ti.xcom_push(key='num_b', value=num_b)
    logging.info(f'Los números aleatorios son: A={num_a}, B={num_b}')

def decidir_mayor(ti=None):
    A = ti.xcom_pull(task_ids='generar_numeros' ,key='num_a')
    B = ti.xcom_pull(task_ids='generar_numeros' ,key='num_b')
    if (A > B):
        return 'mayor_a'
    elif (B > A):
        return 'mayor_b'
    else:
        return 'iguales'

def mayor_a(ti=None):
    A = ti.xcom_pull(task_ids='generar_numeros' ,key='num_a')
    B = ti.xcom_pull(task_ids='generar_numeros' ,key='num_b')
    logging.info(f'El número A {A} es mayor que B {B}')

def mayor_b(ti=None):
    A = ti.xcom_pull(task_ids='generar_numeros' ,key='num_a')
    B = ti.xcom_pull(task_ids='generar_numeros' ,key='num_b')
    logging.info(f'El número B {B} es mayor que A {A}')

def iguales(ti=None):
    A = ti.xcom_pull(task_ids='generar_numeros' ,key='num_a')
    B = ti.xcom_pull(task_ids='generar_numeros' ,key='num_b')
    logging.info(f'Ambos números son iguales {A}')

default_args = {
    'start_date': datetime(2026, 6, 12)
}

with DAG (
    dag_id = 'Comparador_de_numeros',
    default_args = default_args,
    schedule_interval = None,
    catchup = False,
    description = ' Pipeline para comparar números',
    tags = ['ejercicio','branch'],
) as dag:
    
    tarea_1 = PythonOperator(
        task_id= 'generar_numeros',
        python_callable = generar_numeros
    )
    
    tarea_2 = BranchPythonOperator(
        task_id= 'decidir_mayor',
        python_callable = decidir_mayor
    )
        
    tarea_3 = PythonOperator(
        task_id= 'mayor_a',
        python_callable = mayor_a
    )
            
    tarea_4 = PythonOperator(
        task_id= 'mayor_b',
        python_callable = mayor_b
    )
                
    tarea_5 = PythonOperator(
        task_id= 'iguales',
        python_callable = iguales
    )
    
tarea_1 >> tarea_2 >> [tarea_3, tarea_4, tarea_5]