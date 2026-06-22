from airflow import DAG 
from airflow.operators.python import PythonOperator, BranchPythonOperator
from datetime import datetime
import logging

def siempre_exito():
    logging.info('Éxito')

def siempre_fallo():
    raise Exception('falló')

def tambien_fallo():
    raise Exception('falló también')

def reporte_fallo():
    logging.info('Al menos una tarea falló. Ejecutando acción correctiva.')

default_args = {
    'start_date': datetime(2026, 6, 12)
}

with DAG (
    dag_id = 'trigger_one_failed',
    default_args = default_args,
    schedule_interval = None,
    catchup = False,
    description = 'Pipeline de ejercicio con trigger one failed',
    tags = ['ejercicio', 'trigger','one_failed'],
) as dag:
    
    tarea_1 = PythonOperator(
        task_id = 'siempre_exito',
        python_callable = siempre_exito
    )
    
    tarea_2 = PythonOperator(
        task_id = 'siempre_fallo',
        python_callable = siempre_fallo
    )
    
    tarea_3 = PythonOperator(
        task_id = 'tambien_fallo',
        python_callable = tambien_fallo
    )
    
    tarea_4 = PythonOperator(
        task_id = 'reporte_fallo',
        python_callable = reporte_fallo,
        trigger_rule = 'one_failed'
    )
    
[tarea_1, tarea_2, tarea_3] >> tarea_4