import logging
import requests
from dotenv import load_dotenv
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.utils.trigger_rule import TriggerRule
from airflow.operators.python import PythonOperator
from airflow.hooks.postgres_hook import PostgresHook
from airflow.operators.empty import EmptyOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.postgres_operator import PostgresOperator

#=============================================================================
# Configuração do logging
#=============================================================================
logging.basicConfig(format="%(asctime)s %(levelname)s %(message)s", level=logging.INFO)

#=============================================================================
# Conexão com Postgres
#=============================================================================
def conexao_postgres():

    try:
        postgres_hook = PostgresHook(postgres_conn_id="postgres_default")
        conn = postgres_hook.get_conn()
        cur = conn.cursor()
        return conn, cur
    except Exception as e:
        logging.error(f"Falha ao conectar ao banco de dados: {e}")
        raise

#=============================================================================
def popula_dim_fonte():

    conn, cur = conexao_postgres()

    try:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS datalake.dim_fonte (
                fonte_id SERIAL PRIMARY KEY,
                nome TEXT UNIQUE,
                url TEXT
            );
        """)
        cur.execute("""
            INSERT INTO datalake.dim_fonte (nome, url)
            VALUES (%s, %s)
            ON CONFLICT (nome) DO NOTHING
        """, ("AwesomeAPI", "https://economia.awesomeapi.com.br"))

        conn.commit()
        logging.info("datalake.dim_fonte populada com sucesso.")

    except Exception as e:
        logging.error(f"Erro ao popular dim_fonte: {e}")
        raise

    finally:
        cur.close()
        conn.close()

#=============================================================================
default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 3, 11),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "dag_prata_dim_fonte",
    default_args=default_args,
    description="Popula Dim Fonte",
    schedule_interval="0 * * * *",
    catchup=False
) as dag:

    # Inicio da DAG
    task_start = EmptyOperator(
        task_id="task_start",
        trigger_rule=TriggerRule.ALL_SUCCESS
    )

    task_popula_dim_fonte = PythonOperator(
        task_id="popula_dim_fonte",
        python_callable=popula_dim_fonte,
        dag=dag
    )

    # Fim da DAG
    task_finish = EmptyOperator(
        task_id="task_finish",
        trigger_rule=TriggerRule.ALL_SUCCESS
    )

    # Definição do fluxo da DAG
    task_start >> task_popula_dim_fonte >> task_finish