from airflow import DAG 
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import csv
import logging
import pandas as pd

def recorrer_extraer():
    url = 'https://rickandmortyapi.com/api/character/?page=1'
    personajes = []
    while url:
        response = requests.get(url)
        data =  response.json()
        
        for p in data['results']:
            logging.info(f"ID: {p['id']}, Nombre: {p['name']}, Estatus: ({p['status']}")
            personajes.append([p['id'], p['name'], p['status']])
        url = data['info']['next']
    ruta_2 = '/tmp/personajes_rick_morty.csv'
    with open (ruta_2, 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(['ID', 'Nombre', 'Estatus'])
        writer.writerows(personajes)
    logging.info(f'Datos guardados en la ruta: {ruta_2}')

def mostrar_datos():
    ruta_2 = '/tmp/personajes_rick_morty.csv'
    df = pd.read_csv(ruta_2)
    if not df.empty:
        logging.info('=== Primeras filas del archivo CSV ===')
        logging.info(df.head())
    else:
        logging.info('No hay datos en el archivo "personajes_rick_morty"')

default_args = {
    'start_date': datetime(2026, 6, 15)
}

with DAG (
    dag_id = 'api_paginated',
    default_args = default_args,
    schedule_interval = None,
    catchup = False,
    description = 'Pipeline para recorrer paginas de una API y extraer información',
    tags= ['ejercicio','request'],
) as dag:
    
    t1 = PythonOperator(
        task_id = 'recorrer_extraer',
        python_callable = recorrer_extraer
    )
    
    t2 = PythonOperator(
        task_id = 'mostrar_datos',
        python_callable = mostrar_datos,
        trigger_rule = 'all_done'
    )
    
t1 >> t2