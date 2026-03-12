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
def popula_dim_moeda():

    conn, cur = conexao_postgres()

    try:
        # Cria a tabela se não existir
        cur.execute("""
            CREATE TABLE IF NOT EXISTS datalake.dim_moeda (
                moeda_id SERIAL PRIMARY KEY,
                codigo TEXT UNIQUE,
                nome TEXT,
                tipo TEXT
            )
        """)

        # Seleciona moedas da camada Bronze
        cur.execute("SELECT codigo, nome, tipo FROM datalake.bronze_moedas")
        for codigo, nome, tipo in cur.fetchall():
            cur.execute(
                """
                INSERT INTO datalake.dim_moeda (codigo, nome, tipo)
                VALUES (%s, %s, %s)
                ON CONFLICT (codigo) DO NOTHING
                """,
                (codigo, nome, tipo)
            )

        conn.commit()
        logging.info("DimMoeda populada com sucesso.")

    except Exception as e:
        logging.error(f"Erro ao popular DimMoeda: {e}")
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
    "dag_prata_dim_moeda",
    default_args=default_args,
    description="Popula Dim Moeda a partir do Bronze",
    schedule_interval="0 * * * *",
    catchup=False
) as dag:

    # Inicio da DAG
    task_start = EmptyOperator(
        task_id="task_start",
        trigger_rule=TriggerRule.ALL_SUCCESS
    )

    # Espera a camada Bronze
    wait_bronze = ExternalTaskSensor(
        task_id="dag_wait_bronze",
        external_dag_id="dag_bronze_extrair_moedas",
        external_task_id="task_extrair_moedas_bruto",
        poke_interval=60,
        timeout=600,
        dag=dag
    )

    task_popula_dim_moeda = PythonOperator(
        task_id="task_popula_dim_moeda",
        python_callable=popula_dim_moeda,
        dag=dag
    )

    # Fim da DAG
    task_finish = EmptyOperator(
        task_id="task_finish",
        trigger_rule=TriggerRule.ALL_SUCCESS
    )