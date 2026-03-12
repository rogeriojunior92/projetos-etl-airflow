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
from airflow.operators.postgres_operator import PostgresOperator

#=============================================================================
# Configuração do logging
#=============================================================================
logging.basicConfig(format="%(asctime)s %(levelname)s %(message)s", level=logging.INFO)

#=============================================================================
# Carrega as variáveis
#=============================================================================
load_dotenv()
# Espera uma lista JSON no Airflow Variable, exemplo: ["USD-BRL","EUR-BRL","BTC-BRL"]
moedas = Variable.get("lista_moedas", deserialize_json=True)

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
def extrair_moedas_bruto():
    """
    Extrai os dados das moedas da AwesomeAPI e salva na tabela bronze_moedas no PostgreSQL.
    """
    conn, cur = conexao_postgres()

    try:
        for moeda in moedas:
            url = f"https://economia.awesomeapi.com.br/json/last/{moeda}"
            resposta = requests.get(url)

            if resposta.status_code != 200:
                logging.error(f"Erro API {moeda}: {resposta.status_code}")
                continue

            dados = resposta.json()

            for key in dados:
                item = dados[key]
                codigo = item["code"]
                nome = item["name"]
                tipo = "crypto" if codigo in ["BTC", "ETH", "XRP"] else "fiat"
                data_extracao = datetime.now()

                cur.execute("""
                    INSERT INTO datalake.bronze_moedas (codigo, nome, tipo, data_extracao)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (codigo, data_extracao) DO NOTHING;
                """, (codigo, nome, tipo, data_extracao))
        conn.commit()
        logging.info("Extração e inserção das moedas concluída com sucesso.")

    except Exception as e:
        logging.error(f"Erro na extração das moedas: {e}")
        raise

    finally:
        cur.close()
        conn.close()

#=============================================================================
default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 3, 11),
    "retries": 1,
    "retry_delay": timedelta(minutes=5)
}

with DAG(
    dag_id="dag_bronze_extrair_moedas",
    description="DAG BRONZE EXTRACAO DE MOEDAS",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["BRONZE", "EXTRACAO", "MOEDAS"]
) as dag:

    # Inicio da DAG
    task_start = EmptyOperator(
        task_id="task_start",
        trigger_rule=TriggerRule.ALL_SUCCESS
    )

    # Cria tabela bronze se não existir
    task_criar_tabela_postgres = PostgresOperator(
        task_id="task_criar_tabela_postgres",
        postgres_conn_id="postgres_default",
        sql="""
        CREATE TABLE IF NOT EXISTS datalake.bronze_moedas (
            id SERIAL PRIMARY KEY,
            codigo TEXT,
            nome TEXT,
            tipo TEXT,
            data_extracao TIMESTAMP
        );
        """
    )

    # Extrai e carrega os dados
    task_extrair_moedas_bruto = PythonOperator(
        task_id="task_extrair_moedas_bruto",
        python_callable=extrair_moedas_bruto,
        trigger_rule=TriggerRule.ALL_SUCCESS
    )

    # Fim da DAG
    task_finish = EmptyOperator(
        task_id="task_finish",
        trigger_rule=TriggerRule.ALL_SUCCESS
    )