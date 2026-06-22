from airflow import DAG 
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import random
import logging

def crear_tabla():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = """
    CREATE TABLE IF NOT EXISTS visitas (
        fecha DATE PRIMARY KEY,
        cantidad INTEGER
    )
    """
    hook.run(sql)

def generar_fecha(ti=None,**context):
    fecha = context['ds']
    ti.xcom_push(key='f', value=fecha)
    logging.info(f'La fecha es: {fecha}')
    return fecha

def generar_numero(ti=None):
    numero = random.randint(1,100)
    ti.xcom_push(key='n', value=numero)
    logging.info(f'El número es: {numero}')
    return numero

def insertar_datos(ti=None):
    f = ti.xcom_pull(task_ids='generar_fecha', key='f')
    n = ti.xcom_pull(task_ids='generar_numero', key='n')
    hook = PostgresHook(postgres_conn_id = 'postgres_default')
    sql = """
    INSERT INTO visitas (fecha, cantidad)
    VALUES (%s, %s)
    ON CONFLICT (fecha)
    DO UPDATE SET cantidad = visitas.cantidad + EXCLUDED.cantidad
    """
    hook.run(sql, parameters=(f,n))
    logging.info(f"UPSERT ejecutado: fecha={f}, cantidad={n}")
    
def mostrar_datos():
    hook = PostgresHook(postgres_conn_id = 'postgres_default')
    sql = "SELECT * FROM visitas"
    data = hook.get_records(sql)
    if data:
        for f in data:
            logging.info(f'Fecha: {f[0]}, Cantidad: {f[1]}')
    else:
        logging.info('No hay datos en la tabla "visitas"')

default_args = {
    'start_date': datetime(2026, 6, 15)
}

with DAG (
    dag_id = 'postgres_upsert',
    default_args = default_args,
    schedule_interval = None,
    catchup = False,
    description = 'Pipeline para insert or update',
    tags = ['ejercicio','upsert','xcom','hook']
) as dag:
    
    t1 = PythonOperator(
        task_id = 'crear_tabla',
        python_callable = crear_tabla
    )
    
    t2 = PythonOperator(
        task_id = 'generar_fecha',
        python_callable = generar_fecha
    )
    
    t3 = PythonOperator(
        task_id = 'generar_numero',
        python_callable = generar_numero
    )
    
    t4 = PythonOperator(
        task_id = 'insertar_datos',
        python_callable = insertar_datos
    )
    
    t5 = PythonOperator(
        task_id = 'mostrar_datos',
        python_callable = mostrar_datos,
        trigger_rule = 'all_done'
    )
    
t1 >> t2 >> t3 >> t4 >> t5