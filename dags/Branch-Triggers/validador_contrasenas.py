from airflow import DAG 
from airflow. operators.python import PythonOperator, BranchPythonOperator
from datetime import datetime
import logging

def leer_contrasena(contrasena,ti=None):
    ti.xcom_push(key='clave', value=contrasena)
    logging.info(f'La contraseña es: {contrasena}')
    return contrasena

def validar_contrasena(ti=None):
    clave = ti.xcom_pull(task_ids='leer_contrasena', key='clave')
    if len(clave) < 8 and not any(c.isdigit() for c in clave):
        return 'error_longitud_y_numero'
    elif len(clave) < 8:
        return 'error_longitud'
    elif not any(c.isdigit() for c in clave):
        return 'error_numero'
    else:
        return 'contrasena_valida'

def error_longitud_y_numero():
    logging.info('La contraseña es muy corta, ademas debe tener al menos un número')

def error_longitud():
    logging.info('La contraseña es muy corta, debe tener al menos 8 caracteres')
    
def error_numero():
    logging.info('La ontraseña debe tener al menos un número')
    
def contrasena_valida():
    logging.info('La contraseña es correcta!')

default_args = {
    'start_date': datetime(2026, 6, 12)
}

with DAG (
    dag_id = 'validador_contrasenas',
    default_args = default_args,
    schedule_interval = None,
    catchup = False,
    description = 'Pipeline para validar contraseñas',
    tags = ['validador','ejercicio','branch'],
) as dag:
    
    tarea_1 = PythonOperator(
        task_id = 'leer_contrasena',
        python_callable = leer_contrasena,
        op_kwargs= {'contrasena':'clave12'}
    )
    
    tarea_2 = BranchPythonOperator(
        task_id = 'validar_contrasena',
        python_callable = validar_contrasena
    )
    
    tarea_3 = PythonOperator(
        task_id = 'error_longitud_y_numero',
        python_callable = error_longitud_y_numero
    )
    
    tarea_4 = PythonOperator(
        task_id = 'error_longitud',
        python_callable = error_longitud
    )
    
    tarea_5 = PythonOperator(
        task_id = 'error_numero',
        python_callable = error_numero
    )
    
    tarea_6 = PythonOperator(
        task_id = 'contrasena_valida',
        python_callable = contrasena_valida
    )
    
tarea_1 >> tarea_2 >> [tarea_3, tarea_4, tarea_5, tarea_6]