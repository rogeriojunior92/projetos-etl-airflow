from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import timedelta

default_args = {
    "owner": "airflow",
    "start_date": days_ago(1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "dag_orquestradora_moedas",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Orquestra Bronze → Prata → Ouro"
) as dag:

    start = EmptyOperator(task_id="start")
    finish = EmptyOperator(task_id="finish")

    # Bronze
    bronze = TriggerDagRunOperator(
        task_id="trigger_bronze",
        trigger_dag_id="dag_bronze_extrair_moedas",
        wait_for_completion=True
    )

    # Dimensões Prata
    dim_fonte = TriggerDagRunOperator(
        task_id="trigger_dim_fonte",
        trigger_dag_id="dag_prata_dim_fonte",
        wait_for_completion=True
    )

    dim_data = TriggerDagRunOperator(
        task_id="trigger_dim_data",
        trigger_dag_id="dag_prata_dim_data",
        wait_for_completion=True
    )

    dim_moeda = TriggerDagRunOperator(
        task_id="trigger_dim_moeda",
        trigger_dag_id="dag_prata_dim_moeda",
        wait_for_completion=True
    )

    # Fact Ouro
    fact_cotacao = TriggerDagRunOperator(
        task_id="trigger_fact_cotacao",
        trigger_dag_id="dag_ouro_fato_cotacao",
        wait_for_completion=True
    )

    # Fluxo da DAG Orquestradora
    start >> bronze
    bronze >> [dim_fonte, dim_data, dim_moeda]
    [dim_fonte, dim_data, dim_moeda] >> fact_cotacao >> finish