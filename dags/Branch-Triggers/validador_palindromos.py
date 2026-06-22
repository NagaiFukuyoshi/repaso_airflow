from airflow import DAG 
from airflow.operators.python import PythonOperator
from datetime import datetime
import logging

def leer_palabra(palabra,ti=None):
    ti.xcom_push(key='palabra', value=palabra)
    logging.info(f'La palabra original es: {palabra}')
    return palabra


def verificar_palindromo(ti=None):
    palabra = ti.xcom_pull(task_ids='leer_palabra', key='palabra')
    validar = palabra.lower() == palabra.lower()[::-1]
    diccionario = {
        'palabra': palabra,
        'is_palindromo': validar
    }
    ti.xcom_push(key='info', value=diccionario)
    logging.info(f'La palabra {palabra} es palindromo: {validar}')
    return validar

def mostrar_resultado(ti=None):
    resultado = ti.xcom_pull(task_ids='verificar_palindromo', key='info')
    if (resultado['is_palindromo']):
        logging.info(f'La palabra: {resultado['palabra']} es palíndromo: Sí')
    else:
        logging.info(f'La palabra: {resultado['palabra']} es palíndromo: No')


default_args = {
    'start_date': datetime(2026, 6, 11)
}

with DAG (
    dag_id = 'validador_palindromos',
    default_args = default_args,
    schedule_interval = None,
    catchup = False,
    description = 'validados de palindromos',
    tags = ['xcom','ejercicio','palindromos'],
) as dag:
    
    tarea_1 = PythonOperator(
        task_id = 'leer_palabra',
        python_callable = leer_palabra,
        op_kwargs = {'palabra':'oso'}
    )
    
    tarea_2 = PythonOperator(
        task_id = 'verificar_palindromo',
        python_callable = verificar_palindromo
    )
    
    tarea_3 = PythonOperator(
        task_id = 'mostrar_resultado',
        python_callable = mostrar_resultado
    )
    
tarea_1 >> tarea_2 >> tarea_3