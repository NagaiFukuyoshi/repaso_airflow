from airflow import DAG 
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import random
import pandas as pd
import logging

def crear_tabla():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = """
    CREATE TABLE IF NOT EXISTS registros (
        id SERIAL PRIMARY KEY,
        numero INTEGER,
        fecha DATE
    )
    """
    hook.run(sql)

def generar_numeros(ti=None):
    numeros = [random.randint(1,100) for _ in range(10)]
    ti.xcom_push(key='n', value=numeros)
    logging.info(f'Los números generados son: {numeros}')
    return numeros

def calcular_promedio(ti=None):
    numeros = ti.xcom_pull(task_ids='generar_numeros', key='n')
    promedio = pd.Series(numeros).mean()
    ti.xcom_push(key='p', value=promedio)
    logging.info(f'El promedio es: {promedio}')
    return promedio

def tipo_promedio(ti=None):
    promedio = ti.xcom_pull(task_ids='calcular_promedio', key='p')
    if promedio > 60:
        return 'alta_insercion'
    elif 30 <= promedio <= 60:
        return 'actualizacion'
    else:
        return 'eliminacion'

def alta_insercion(ti=None, **context):
    numeros = ti.xcom_pull(task_ids='generar_numeros', key='n')
    fecha = context['ds']
    hook = PostgresHook(postgres_conn_id='postgres_default')
    lista = [(n, fecha) for n in numeros]
    hook.insert_rows(
        table = 'registros',
        rows = lista,
        target_fields = ('numero', 'fecha')
    )
    logging.info(f"Insertados {len(lista)} registros en la tabla numeros.")

def actualizacion(ti=None, **context):
    numeros = ti.xcom_pull(task_ids='generar_numeros', key='n')
    fecha = context['ds']
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = "SELECT * FROM registros"
    data = hook.get_records(sql)
    if data:
        sql1 = "UPDATE registros SET numero = numero + 10"
        hook.run(sql1)
    else:
        lista = [(n, fecha) for n in numeros]
        hook.insert_rows(
            table = 'registros',
            rows = lista,
            target_fields = ('numero', 'fecha')
        )

def eliminacion(ti=None, **context):
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = "DELETE FROM registros"
    hook.run(sql)

def mostrar_estado():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = "SELECT * FROM registros"
    data = hook.get_records(sql)
    if data:
        for f in data:
            logging.info(f'ID: {f[0]}, Número: {f[1]}, Fecha: {f[2]}')
    else:
        logging.info("No hay datos en la tabla 'registros'")

default_args = {
    'start_date': datetime(2026, 6, 1)
}

with DAG (
    dag_id = 'postgres_branch_ops',
    default_args = default_args,
    schedule_interval = None,
    catchup = False,
    description = 'Pipeline para operaciones SQL con Branch',
    tags = ['ejercicio','branch','postgres','hook'],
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
        task_id = 'calcular_promedio',
        python_callable = calcular_promedio
    )
    
    t4 = BranchPythonOperator(
        task_id = 'tipo_promedio',
        python_callable = tipo_promedio
    )
    
    t5 = PythonOperator(
        task_id = 'alta_insercion',
        python_callable = alta_insercion
    )
    
    t6 = PythonOperator(
        task_id = 'actualizacion',
        python_callable = actualizacion
    )
    
    t7 = PythonOperator(
        task_id = 'eliminacion',
        python_callable = eliminacion
    )
    
    t8 = PythonOperator(
        task_id = 'mostrar_estado',
        python_callable = mostrar_estado,
        trigger_rule = 'all_done'
    )
    
t1 >> t2 >> t3 >> t4 >> [t5, t6, t7] >> t8