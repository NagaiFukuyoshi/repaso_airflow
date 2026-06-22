from airflow import DAG 
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import requests
import logging

def crear_tabla():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = """
    CREATE TABLE IF NOT EXISTS pokemon_stats (
        id SERIAL PRIMARY KEY,
        nombre VARCHAR,
        peso INTEGER,
        altura INTEGER,
        fecha DATE
        )
    """
    hook.run(sql)
    logging.info('La tabla "pokemon_stats" fue creado con éxito!')
    
def obtener_pokemones(ids,**context):
    hook = PostgresHook(postgres_conn_id='postgres_default')
    fecha = context['ds']
    for id in ids:
        url = f'https://pokeapi.co/api/v2/pokemon/{id}'
        response = requests.get(url)
        if response.status_code == 200:
            data = response.json()
            resumen = (
                data['name'],
                data['weight'],
                data['height'],
                fecha
            )
            sql = "INSERT INTO pokemon_stats (nombre,peso,altura,fecha) VALUES (%s, %s, %s, %s)"
            hook.run(sql, parameters=resumen)
            logging.info(f"Pokémon {data['name']} guardado en Postgres")
        else:
            logging.info(f"Error al consultar Pokémon {id}: {response.status_code}")

def consultar_datos():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    sql = "SELECT * FROM pokemon_stats"
    data = hook.get_records(sql)
    if data:
        for f in data:
            logging.info('=== información de pokemones ===')
            logging.info(f'ID: {f[0]}, Nombre: {f[1]}, Peso: {f[2]}, Altura: {f[3]}, Fecha: {f[4]}')
    else:
        logging.info('No hay datos en la tabla "pokemon_stats"')

default_args = {
    'start_date': datetime(2026, 6, 15)
}

with DAG (
    dag_id = 'api_pokemon_multiple',
    default_args = default_args,
    schedule_interval = None,
    catchup = False,
    description = 'Pipeline de consulta y extracción de la API de Pokémon',
    tags = ['ejercicio','Pokémon','json'],
) as dag :
    
    t1 = PythonOperator(
        task_id = 'crear_tabla',
        python_callable = crear_tabla
    )
    
    t2 = PythonOperator(
        task_id = 'obtener_pokemones',
        python_callable = obtener_pokemones,
        op_kwargs={'ids': [1, 2, 3, 4, 5]}
    )
    
    t3 = PythonOperator(
        task_id = 'consultar_datos',
        python_callable = consultar_datos,
        trigger_rule = 'all_done'
    )
    
t1 >> t2 >> t3