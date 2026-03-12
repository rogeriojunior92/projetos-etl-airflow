# Camada Bronze

A camada **Bronze** é responsável pela **ingestão inicial dos dados brutos** provenientes das fontes externas.

Nesta etapa, os dados são carregados no Data Lake **sem transformações significativas**, garantindo rastreabilidade e preservação da informação original.

## Objetivos

* Extrair dados das fontes de origem
* Armazenar dados brutos
* Garantir rastreabilidade da ingestão
* Registrar logs de execução

## DAGs

| DAG                              | Descrição                                 |
| -------------------------------- | ----------------------------------------- |
| `dag_bronze_extrair_moedas.py`   | Extrai dados de cotação de moedas         |
| `dag_bronze_financial_sample.py` | Pipeline de ingestão de dados financeiros |

## Características

* Dados mantidos em formato bruto
* Inclusão de metadados como:

  * data de ingestão
  * fonte dos dados
  * timestamp de processamento

## Fluxo

Fonte de Dados → Extração → Persistência no Data Lake (Bronze)