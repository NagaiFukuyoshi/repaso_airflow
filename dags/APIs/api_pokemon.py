from airflow import DAG 
from airflow.operators.python import PythonOperator
from datetime import datetime
import json
import requests
import logging

def obtener_pokemon(id=25):
    ruta = f'/tmp/pokemon_{id}.json'
    url = f'https://pokeapi.co/api/v2/pokemon/{id}'
    response = requests.get(url)
    data = response.json()
    with open (ruta, 'w') as f:
        json.dump(data, f)
    logging.info(f'Datos guardados en la ruta: {ruta}')
    
def extraer_datos(id=25):
    ruta = f'/tmp/pokemon_{id}.json'
    ruta_2 = f'/tmp/resumen_pokemon_{id}.json'
    with open (ruta) as f:
        data = json.load(f)
    name = data['name']
    height = data['height']
    weight = data['weight']
    base_experience = data['base_experience']
    resumen = {
        'name': name,
        'height': height,
        'weight': weight,
        'base_experience': base_experience
    }
    with open (ruta_2, 'w') as f:
        json.dump(resumen, f, indent = 4)
    logging.info(f'Datos guardados en la ruta: {ruta_2}')
    
def leer_datos(id=25):
    ruta_2 = f'/tmp/resumen_pokemon_{id}.json'
    with open (ruta_2, 'r') as f:
        resumen = json.load(f)
    logging.info(f"=== Resumen Pokémon {resumen['name']} ===")
    for c,v in resumen.items():
        logging.info(f'{c}: {v}')

default_args = {
    'start_date': datetime(2026, 6, 15),
    'retries': 1
}

with DAG (
    dag_id = 'api_pokemon',
    default_args = default_args,
    schedule_interval = None,
    catchup = False,
    description = 'Pipeline de consulta de la API pokemon',
    tags = ['ejercicio','pokemos','API'],
) as dag:
    
    t1 = PythonOperator(
        task_id = 'obtener_pokemon',
        python_callable = obtener_pokemon
    )
    
    t2 = PythonOperator(
        task_id = 'extraer_datos',
        python_callable = extraer_datos
    )
    
    t3 = PythonOperator(
        task_id = 'leer_datos',
        python_callable = leer_datos,
        trigger_rule = 'all_done'
    )
    
t1 >> t2 >> t3