from airflow import DAG 
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import random
import pandas as pd
import logging

def crear_tabla_clientes():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = """
    CREATE TABLE IF NOT EXISTS clientes (
        id SERIAL PRIMARY KEY,
        nombre VARCHAR,
        ciudad VARCHAR
    )
    """
    hook.run(sql)
    
def crear_tabla_pedidos():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = """
    CREATE TABLE IF NOT EXISTS pedidos (
        id SERIAL PRIMARY KEY,
        cliente_id INTEGER REFERENCES clientes(id),
        monto DECIMAL,
        fecha DATE
    )
    """
    hook.run(sql)
    
def insertar_clientes(lista):
    hook = PostgresHook(postgres_conn_id='postgres_default')
    data = [(c['nombre'], c['ciudad']) for c in lista]
    hook.insert_rows(
        table= 'clientes',
        rows= data,
        target_fields = ('nombre', 'ciudad')
    )
    
def insertar_pedidos(**context):
    hook = PostgresHook(postgres_conn_id='postgres_default')    
    fecha = context['ds']
    m = [random.randint(10,500) for _ in range(10)]
    ids = [random.randint(2,6) for _ in range(10)]
    lista_pedidos = [(id_cliente, monto, fecha) for id_cliente, monto in zip(ids, m)]
    hook.insert_rows(
        table='pedidos',
        rows=lista_pedidos,
        target_fields=('cliente_id', 'monto', 'fecha')
    )
    
def mostrar_join():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = """
    SELECT 
        c.nombre,
        c.ciudad,
        COALESCE(SUM(p.monto), 0) AS total_gastado,
        COUNT(p.id) AS num_pedidos
    FROM clientes c
    LEFT JOIN pedidos p
        ON c.id = p.cliente_id
    GROUP BY c.id, c.nombre, c.ciudad
    ORDER BY total_gastado DESC;
    """
    data = hook.get_records(sql)
    if data:
        for fila in data:
            logging.info(f"Cliente: {fila[0]}, Ciudad: {fila[1]}, Total gastado: {fila[2]}, Pedidos: {fila[3]}")
    else: 
        logging.info("No hay datos!")
    return data

def exportar_join(**context):
    fecha = context['ds']
    data = mostrar_join()
    df = pd.DataFrame(data, columns=['nombre','ciudad','total_gastado','num_pedidos'])
    ruta = f"/tmp/resultados_join_{fecha}.csv"
    df.to_csv(ruta, index=False)

default_args = {
    'start_date': datetime(2026, 6, 15)
}

with DAG (
    dag_id = 'postgres_join',
    default_args = default_args,
    schedule_interval = None,
    catchup = False,
    description = 'Pipeline con join',
    tags = ['ejercicio','postgres','hook','join'],
) as dag:
    
    t1 = PythonOperator(
        task_id = 'crear_tabla_clientes',
        python_callable = crear_tabla_clientes
    )
    
    t2 = PythonOperator(
        task_id = 'crear_tabla_pedidos',
        python_callable = crear_tabla_pedidos
    )
    
    t3 = PythonOperator(
        task_id = 'insertar_clientes',
        python_callable = insertar_clientes,
        op_kwargs = {
            'lista':[
                {'nombre':'Kevin', 'ciudad':'Pareira'},
                {'nombre':'Luisa', 'ciudad':'Cali'},
                {'nombre':'Andres', 'ciudad':'Medellin'},
                {'nombre':'Felipe', 'ciudad':'Bogota'},
                {'nombre':'Juan', 'ciudad':'Manizales'},
                {'nombre':'Luis', 'ciudad':'Popayan'},
                {'nombre':'Andrea', 'ciudad':'Medellin'}
            ]
        }
    )
    
    t4 = PythonOperator(
        task_id = 'insertar_pedidos',
        python_callable = insertar_pedidos
    )
    
    t5 = PythonOperator(
        task_id = 'mostrar_join',
        python_callable = mostrar_join
    )
    
    t6 = PythonOperator(
        task_id = 'exportar_join',
        python_callable = exportar_join
    )
    
t1 >> t2 >> t3 >> t4 >> t5 >> t6