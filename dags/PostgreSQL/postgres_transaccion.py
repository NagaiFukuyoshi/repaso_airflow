from airflow import DAG 
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import random
import logging

def crear_tabla():
    hook = PostgresHook(postgres_conn_id = 'postgres_default')
    sql = """
    CREATE TABLE IF NOT EXISTS transaccion_test (
        id SERIAL PRIMARY KEY,
        valor INTEGER,
        fecha DATE
    )
    """
    hook.run(sql)
    
def generar_numeros(ti=None):
    num = [random.randint(-10,10) for _ in range(5)]
    ti.xcom_push(key='n', value=num)
    logging.info(f'Los números aleatorios son: {num}')
    return num

def insertar_datos(ti=None,**context):
    numeros = ti.xcom_pull(task_ids='generar_numeros', key='n')
    fecha = context['ds']
    hook = PostgresHook(postgres_conn_id = 'postgres_default')
    conn = hook.get_conn()
    conn.autocommit = False
    cursor = conn.cursor()
    try:
        for n in numeros:
            cursor.execute("INSERT INTO transaccion_test (valor, fecha) VALUES (%s, %s)", (n,fecha))
        if any (n < 0 for n in numeros):
            raise ValueError("Número negativo detectado")
        conn.commit()
        logging.info('Transacción exitosa')
    except Exception as e:
        conn.rollback()
        logging.info(f"Transacción fallida: {e}. Se hizo rollback.")
    finally:
        conn.close()

def consultar_tabla():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = "SELECT * FROM transaccion_test"
    data = hook.get_records(sql)
    if data:
        for fila in data:
            logging.info(f'ID: {fila[0]}, Valor: {fila[1]}, Fecha: {fila[2]}')
    else:
        logging.info("No hay información en la tabla 'transaccion_test'")


default_args = {
    'start_date': datetime(2026, 6, 1)
}

with DAG (
    dag_id = 'postgres_transaccion',
    default_args = default_args,
    schedule_interval = '@daily',
    catchup = False,
    description = 'Pipeline para transacciones explícitas con commit/rollback',
    tags = ['ejercicio','postgres','hook','commit','rollback'],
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
        task_id = 'consultar_tabla',
        python_callable = consultar_tabla,
        trigger_rule = 'all_done'
    )
    
    t1 >> t2 >> t3 >> t4