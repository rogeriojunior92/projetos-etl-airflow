# Orquestração de Pipelines

Esta camada é responsável pela **coordenação da execução das DAGs** dentro do pipeline de dados.

A orquestração garante que as etapas do pipeline sejam executadas na ordem correta.

## Objetivos

* Coordenar execução das DAGs
* Definir dependências entre camadas
* Controlar fluxo do pipeline

## DAGs

| DAG                           | Descrição                                                                    |
| ----------------------------- | ---------------------------------------------------------------------------- |
| `dag_orquestradora_moedas.py` | Orquestra o pipeline completo de ingestão e transformação de dados de moedas |

## Fluxo de Execução

Bronze → Silver → Gold

## Benefícios

* Controle centralizado do pipeline
* Monitoramento da execução
* Melhor gerenciamento de dependências