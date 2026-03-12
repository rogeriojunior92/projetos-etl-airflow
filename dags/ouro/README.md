# Camada Gold

A camada **Gold** representa a **camada analítica do Data Lake**, onde os dados são organizados para consumo por ferramentas de BI e análises.

Nesta etapa, os dados são agregados e modelados seguindo padrões de **Data Warehouse**.

## Objetivos

* Criar tabelas analíticas
* Consolidar métricas
* Otimizar consultas analíticas

## DAGs

| DAG                            | Descrição                   |
| ------------------------------ | --------------------------- |
| `dag_gold_financial_sample.py` | Tabela analítica financeira |
| `dag_ouro_fato_cotacao.py`     | Fato de cotação de moedas   |

## Características

* Dados prontos para consumo
* Estrutura de fatos e dimensões
* Otimização para consultas analíticas

## Fluxo

Silver → Modelagem Analítica → Gold