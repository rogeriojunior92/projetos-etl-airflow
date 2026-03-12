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
def popula_fact_cotacao():

    conn, cur = conexao_postgres()

    try:
        # Busca IDs das dimensões
        cur.execute("SELECT fonte_id FROM datalake.dim_fonte WHERE nome=%s", ("AwesomeAPI",))
        fonte_id = cur.fetchone()[0]

        cur.execute("SELECT data_id FROM datalake.dim_data ORDER BY data_id DESC LIMIT 1")
        data_id = cur.fetchone()[0]

        cur.execute("SELECT moeda_id, codigo FROM datalake.dim_moeda")
        moedas = cur.fetchall()

        base_url = "https://economia.awesomeapi.com.br/json/last/"

        for moeda_id, codigo in moedas:
            try:
                resposta_json = requests.get(base_url + codigo).json()
                key = list(resposta_json.keys())[0]
                bid = float(resposta_json[key]["bid"])
                ask = float(resposta_json[key]["ask"])
                var_bid = float(resposta_json[key]["varBid"])
                pct_change = float(resposta_json[key]["pctChange"])

                # Inserção idempotente usando ON CONFLICT
                cur.execute("""
                INSERT INTO datalake.fato_cotacao_moeda 
                (moeda_id, data_id, valor_bid, valor_ask, var_bid, pct_change, fonte_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (moeda_id, data_id, fonte_id) DO UPDATE 
                SET valor_bid = EXCLUDED.valor_bid,
                    valor_ask = EXCLUDED.valor_ask,
                    var_bid = EXCLUDED.var_bid,
                    pct_change = EXCLUDED.pct_change
                """, (moeda_id, data_id, bid, ask, var_bid, pct_change, fonte_id))

            except Exception as e:
                logging.error(f"Erro ao processar {codigo}: {e}")

        conn.commit()
        logging.info("FactCotacaoMoeda populada com sucesso.")

    except Exception as e:
        logging.error(f"Erro na DAG fato: {e}")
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
    "dag_ouro_fato_cotacao",
    default_args=default_args,
    description="Popula Fato Cotacao Moeda (camada Ouro)",
    schedule_interval="0 * * * *",
    catchup=False
) as dag:

    # Sensors para dependências das dimensões
    wait_dim_moeda = ExternalTaskSensor(
        task_id="wait_dim_moeda",
        external_dag_id="dag_prata_dim_moeda",
        external_task_id="popula_dim_moeda",
        poke_interval=60,
        timeout=600,
        dag=dag
    )

    wait_dim_data = ExternalTaskSensor(
        task_id="wait_dim_data",
        external_dag_id="dag_prata_dim_data",
        external_task_id="popula_dim_data",
        poke_interval=60,
        timeout=600,
        dag=dag
    )

    wait_dim_fonte = ExternalTaskSensor(
        task_id="wait_dim_fonte",
        external_dag_id="dag_prata_dim_fonte",
        external_task_id="popula_dim_fonte",
        poke_interval=60,
        timeout=600,
        dag=dag
    )

    task_popula_fato = PythonOperator(
        task_id="popula_fato_cotacao",
        python_callable=popula_fact_cotacao,
        dag=dag
    )