# Pipeline ETL com Apache Airflow

Este repositório contém um **pipeline de dados ETL orquestrado com Apache Airflow**, utilizando uma arquitetura moderna de **Data Lake em camadas (Bronze, Prata e Ouro)**.

O objetivo do projeto é demonstrar a construção de pipelines de dados **escaláveis, organizados e de fácil manutenção**, seguindo boas práticas de **Data Engineering**.

---

# Arquitetura do Pipeline

O pipeline segue o modelo de **arquitetura em camadas**, amplamente utilizado em plataformas modernas de dados.

* **Bronze** → ingestão de dados brutos
* **Prata** → limpeza, transformação e padronização
* **Ouro** → agregações e dados analíticos prontos para consumo

Fluxo do pipeline:

```
Fonte de Dados
      │
      ▼
   Bronze
(Ingestão)
      │
      ▼
   Prata
(Transformação)
      │
      ▼
    Ouro
 (Camada Analítica)
```

---

# Estrutura do Projeto

```
projetos-etl/
│
├── dags/
│   ├── bronze/
│   ├── prata/
│   ├── ouro/
│   └── orquestracao/
│
├── database/
│   └── datalake.db
│
├── logs/
├── plugins/
│
├── docker-compose.yml
├── requirements.txt
│
└── README.md
```

---

# Principais DAGs

| Camada       | Descrição                       |
| ------------ | ------------------------------- |
| Bronze       | Ingestão inicial de dados       |
| Prata        | Transformação e limpeza         |
| Ouro         | Camada analítica                |
| Orquestração | Controle e execução do pipeline |

A DAG de orquestração é responsável por **controlar a execução sequencial das camadas do pipeline**.

---

# Tecnologias Utilizadas

* **Apache Airflow**
* **Python**
* **Docker**
* **Pandas**
* **SQLite (Data Lake de exemplo)**

---

# Executando o Projeto

### 1. Clonar o repositório

```bash
git clone https://github.com/seu-usuario/projetos-etl.git
cd projetos-etl
```

### 2. Subir o ambiente com Docker

```bash
docker-compose up -d
```

### 3. Acessar o Airflow

A interface web estará disponível em:

```
http://localhost:8080
```

Credenciais padrão:

```
Usuário: airflow
Senha: airflow
```

---

# Fluxo do Pipeline

O pipeline executa as seguintes etapas:

1. **Extração de dados** (Bronze)
2. **Transformação e limpeza** (Prata)
3. **Modelagem analítica** (Ouro)

A execução completa é controlada pela DAG de **orquestração**.

---

# Documentação

* Arquitetura do ambiente: `doc_on-premises.pdf`
* Dependências do projeto: `requirements.txt`

---

# Autor

Projeto desenvolvido para estudo e demonstração de **pipelines de dados com Apache Airflow**.# projetos-etl-airflow
