# Camada Silver

A camada **Silver** é responsável pela **limpeza, padronização e transformação dos dados** provenientes da camada Bronze.

Nesta etapa, os dados passam por processos de tratamento para garantir qualidade e consistência.

## Objetivos

* Limpeza de dados
* Padronização de formatos
* Tratamento de valores nulos
* Criação de dimensões e fatos intermediários

## DAGs

| DAG                              | Descrição                           |
| -------------------------------- | ----------------------------------- |
| `dag_prata_dim_data.py`          | Criação da dimensão de datas        |
| `dag_prata_dim_fonte.py`         | Criação da dimensão de fontes       |
| `dag_prata_dim_moeda.py`         | Criação da dimensão de moedas       |
| `dag_silver_financial_sample.py` | Transformações de dados financeiros |

## Características

* Dados tratados e normalizados
* Estrutura preparada para análises
* Separação entre dimensões e fatos

## Fluxo

Bronze → Transformação → Silver