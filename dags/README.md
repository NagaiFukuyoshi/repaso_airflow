# 🚀 Pipelines de Datos con Apache Airflow

![Airflow](https://img.shields.io/badge/Airflow-2.10.4-blue?logo=apache-airflow)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue?logo=postgresql)
![Python](https://img.shields.io/badge/Python-3.12-blue?logo=python)

Este repositorio contiene una colección de **DAGs en Apache Airflow** para orquestar pipelines de datos.  
Incluye ejemplos con **PostgreSQL**, flujos condicionales con `BranchPythonOperator`, comunicación entre tareas con **XComs**, manejo de archivos y consumo de **APIs REST**.

---

## 🛠 Tecnologías utilizadas

- **Apache Airflow 2.10.4** → Orquestación de flujos de trabajo  
- **PostgreSQL 16** → Almacenamiento y consulta de datos  
- **Python 3.12** → Lógica de procesamiento  
- **Docker & Docker Compose** → Entorno de desarrollo aislado  
- **Requests** → Consumo de APIs REST  
- **Pandas** → Manejo y transformación de datos  

---

## 📂 Estructura del repositorio

- `dags/`
  - `PostgreSQL/`
    - `postgres_branch_ops.py`
    - `postgres_demo.py`
    - `postgres_join.py`
    - `postgres_multiple.py`
    - `postgres_transaccion.py`
    - `postgres_update_delete.py`
    - `postgres_upsert.py`
  - `Branch-Triggers/`
    - `branch_par_impar.py`
    - `Comparador_numeros.py`
    - `contador_letras.py`
    - `trigger_one_failed.py`
    - `validador_contrasenas.py`
    - `validador_palindromos.py`
  - `APIs/`
    - `api_paginated.py`
    - `api_pokemon.py`
    - `api_pokemon_multiple.py`
  - `requirements.txt`
  - `README.md`

---

## Requisitos para ejecutar los DAGs

- Docker y Docker Compose instalados.
- Puerto `8080` disponible para la UI de Airflow.
- PostgreSQL corriendo.

### Levantar el entorno

```bash
docker compose up


Accede a la UI de Airflow en: http://localhost:8080
Usuario: airflow | Contraseña: airflow
```

## Lista de DAGs incluidos
### PostgreSQL
### DAG	Descripción
- **postgres_demo**	Ejemplo básico de conexión y consulta con PostgresHook.
- **postgres_multiple**	Inserción de múltiples registros con insert_rows.
- **postgres_update_delete**	Actualización y eliminación condicional de registros.
- **postgres_transaccion**	Transacciones explícitas con commit/rollback (solo inserta si todos los números son positivos).
- **postgres_upsert**	Demuestra INSERT ... ON CONFLICT para acumular visitas por día.
- **postgres_branch_ops**	Usa BranchPythonOperator para decidir entre inserción, actualización o eliminación según el promedio de números generados.
- **postgres_join**	JOIN entre tablas clientes y pedidos. Calcula total gastado por cliente y exporta a CSV.

### Branch & Triggers
### DAG	Descripción
- **branch_par_impar**	Genera un número aleatorio y ejecuta una rama si es par o impar.
- **Comparador_numeros**	Genera dos números y ejecuta una rama según cuál sea mayor (o si son iguales).
- **contador_letras**	Cuenta vocales y consonantes de una palabra con tareas en paralelo.
- **validador_palindromos**	Verifica si una palabra es palíndromo y muestra el resultado.
- **validador_contrasenas**	Valida longitud y presencia de números en una contraseña con múltiples ramas de error.
- **trigger_one_failed**	Demuestra trigger_rule='one_failed': ejecuta una tarea si al menos una upstream falla.

### APIs
### DAG	Descripción
- **api_pokemon**	Consulta la API de Pokémon, guarda JSON y extrae datos clave (Pikachu).
- **api_pokemon_multiple**	Consulta los primeros 5 Pokémon y guarda los datos en PostgreSQL.
- **api_paginated**	Recorre todas las páginas de la API de Rick and Morty, extrae personajes y guarda en CSV.

## Buenas prácticas aplicadas
- Uso de **trigger_rule='all_done'** para garantizar ejecución de tareas finales.
- Manejo de errores con reintentos **(retries)**.
- Separación de responsabilidades en múltiples tareas.
- Uso de **op_kwargs** para parametrizar funciones.
- Logging con **logging.info()** en lugar de print para mejor visibilidad en la UI.
- Conexión a PostgreSQL mediante **PostgresHook**.

## Cómo probar un DAG manualmente
- Activa el DAG desde la UI (interruptor).
- Haz clic en el botón ▶️ (Trigger DAG).
- Revisa los logs de cada tarea en la pestaña "Logs".
