# PySpark e Apache Kafka para Processamento de Dados em Batch e Streaming

Material de revisão — Pós-graduação em Engenharia de Dados.

> Baseado na ementa da Data Science Academy. As explicações e os exemplos abaixo são complementos didáticos, não transcrições das aulas ou dos projetos originais.

## Sumário

1. [Processamento distribuído](#1-processamento-distribuído)
2. [Arquitetura do Apache Spark](#2-arquitetura-do-apache-spark)
3. [ETL com Python](#3-etl-com-python)
4. [PySpark e DataFrames](#4-pyspark-e-dataframes)
5. [RDDs](#5-rdds)
6. [Particionamento e otimização](#6-particionamento-e-otimização)
7. [HDFS e gerenciamento de clusters](#7-hdfs-e-gerenciamento-de-clusters)
8. [Processamento batch e Machine Learning](#8-processamento-batch-e-machine-learning)
9. [Spark Streaming](#9-spark-streaming)
10. [Apache Kafka](#10-apache-kafka)
11. [Produção e consumo de eventos](#11-produção-e-consumo-de-eventos)
12. [Integração Kafka e Spark](#12-integração-kafka-e-spark)
13. [Stack de ETL em tempo real](#13-stack-de-etl-em-tempo-real)
14. [Resiliência, segurança e monitoramento](#14-resiliência-segurança-e-monitoramento)
15. [Projetos práticos](#15-projetos-práticos)
16. [Checklist e referências](#16-checklist-e-referências)

## 1. Processamento distribuído

Processamento distribuído consiste em dividir uma carga computacional entre múltiplos processos ou máquinas conectadas, coordenando a execução e a recuperação de falhas.

- **Paralelismo:** execução simultânea de tarefas.
- **Distribuição:** execução em diferentes nós de uma infraestrutura.
- **Escalabilidade vertical:** aumento de CPU, memória ou disco de uma máquina.
- **Escalabilidade horizontal:** adição de nós ao cluster.
- **Tolerância a falhas:** capacidade de recuperar tarefas ou dados após falhas.
- **Throughput:** volume processado por unidade de tempo.
- **Latência:** tempo entre entrada e disponibilização do resultado.

| Característica | Batch | Streaming |
|---|---|---|
| Entrada | Conjunto delimitado | Fluxo potencialmente ilimitado |
| Execução | Periódica ou sob demanda | Contínua ou micro-batches |
| Latência | Geralmente maior | Geralmente menor |
| Exemplos | Fechamento diário, backfill | Telemetria, vendas, alertas |
| Desafios | Volume, janela de execução | Estado, atraso, duplicação |

Distribuir uma tarefa não garante ganho de desempenho: comunicação, serialização, inicialização e shuffle podem superar o benefício em volumes pequenos.

## 2. Arquitetura do Apache Spark

Apache Spark é um motor de processamento distribuído para cargas batch, streaming, SQL e aprendizado de máquina. PySpark é sua interface Python.

| Componente | Responsabilidade |
|---|---|
| Driver | Coordena a aplicação, constrói planos e agenda tarefas |
| Cluster Manager | Aloca recursos computacionais |
| Worker | Nó que disponibiliza recursos |
| Executor | Processo que executa tarefas e pode armazenar dados em cache |
| Job | Trabalho disparado por uma ação |
| Stage | Conjunto de tarefas, normalmente delimitado por dependências de shuffle |
| Task | Unidade de execução sobre uma partição |

```mermaid
flowchart TD
    D[Driver] --> C[Cluster Manager]
    C --> W1[Worker 1]
    C --> W2[Worker 2]
    W1 --> E1[Executor 1]
    W2 --> E2[Executor 2]
    D --> E1
    D --> E2
    E1 --> P1[Partições de dados]
    E2 --> P2[Partições de dados]
```

### Lazy evaluation e DAG

Transformações como `filter`, `select` e `groupBy` constroem um plano lógico sem necessariamente executar o processamento imediatamente. Ações como `count`, `collect` e gravações disparam a execução. O Spark usa um DAG (Directed Acyclic Graph) para representar dependências.

O Catalyst otimiza planos de DataFrames e SQL. O Spark UI permite inspecionar jobs, stages, tasks, executores e planos SQL.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("revisao").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
```

### Docker e ambiente multi-node

Docker permite empacotar dependências e reproduzir ambientes. Docker Compose coordena serviços, redes e volumes. Um cluster com vários containers em um único computador simula múltiplos nós, mas não oferece a mesma independência física de um cluster de produção.

```bash
docker compose up -d
docker compose ps
docker compose logs -f
```

Verificar versões compatíveis de Spark, Java, Python e conectores, resolução DNS entre containers, memória disponível e persistência de volumes.

## 3. ETL com Python

ETL (Extract, Transform, Load) extrai dados de fontes, aplica regras de transformação e carrega o resultado em um destino. No ELT, a transformação acontece após a carga.

| Biblioteca | Aplicação |
|---|---|
| Pandas | Manipulação local de dados tabulares |
| json | Leitura e serialização JSON |
| xml.etree.ElementTree | Leitura de XML |
| SQLAlchemy | Conexão e execução SQL via drivers de banco |
| logging | Registro de eventos e erros |
| PySpark | Processamento distribuído |

```python
import pandas as pd

orders = pd.read_json("orders.json", lines=True)
orders = orders.dropna(subset=["order_id"])
orders = orders.drop_duplicates(subset=["order_id"])
orders["amount"] = pd.to_numeric(orders["amount"], errors="coerce")
```

Pandas opera principalmente na memória de uma máquina; Spark distribui partições entre executores. A escolha depende de volume, complexidade, infraestrutura e SLA.

### Pipeline JSON para banco via JDBC

```python
import os
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

schema = StructType([
    StructField("order_id", StringType()),
    StructField("amount", DoubleType())
])
raw = spark.read.schema(schema).json("/data/orders.json")
clean = raw.filter(F.col("order_id").isNotNull() & (F.col("amount") >= 0))
(clean.write.format("jdbc")
 .option("url", os.environ["JDBC_URL"])
 .option("dbtable", "staging.orders")
 .option("user", os.environ["DB_USER"])
 .option("password", os.environ["DB_PASSWORD"])
 .option("driver", "org.postgresql.Driver")
 .mode("append").save())
```

O driver JDBC deve estar disponível no classpath do Spark. O exemplo pressupõe PostgreSQL, schema existente e JSON delimitado por linhas. `append` não é idempotente por si só: reexecuções podem duplicar registros. Use staging e merge transacional ou outra estratégia adequada ao destino.

| Modo de escrita | Comportamento |
|---|---|
| append | Adiciona dados |
| overwrite | Substitui dados ou estruturas conforme o destino |
| ignore | Ignora a gravação se o destino existir |
| error / errorifexists | Falha se o destino existir |

Boas práticas: logs estruturados, identificador de lote, validação de esquema, contagens de entrada/saída, retries limitados e segredos fora do código.

## 4. PySpark e DataFrames

DataFrame é uma coleção distribuída organizada em colunas com esquema. Sua API declarativa permite otimizações que não estão disponíveis da mesma forma em RDDs.

| Operação | Finalidade |
|---|---|
| select / drop | Selecionar ou remover colunas |
| filter / where | Filtrar registros |
| withColumn | Criar ou substituir coluna |
| distinct | Remover linhas integralmente duplicadas |
| dropDuplicates | Deduplicar por subconjunto de colunas |
| na.drop / na.fill | Tratar valores ausentes |
| groupBy / agg | Agregar e calcular estatísticas |
| orderBy / limit | Ordenar e obter Top N |
| sample | Amostrar registros |
| split | Separar strings em arrays |
| explode | Expandir arrays ou maps em linhas |
| pivot | Transformar valores de uma coluna em colunas |
| unpivot | Transformar colunas em linhas (versões compatíveis) |
| collect | Trazer todos os resultados ao driver |

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

orders = spark.createDataFrame([
    (1, "A", 100.0, "2026-01-01"),
    (2, "A", 50.0, "2026-01-02"),
    (3, "B", 80.0, "2026-01-02")
], ["id", "customer", "amount", "date"])
orders = orders.withColumn("date", F.to_date("date"))
summary = orders.groupBy("customer").agg(F.sum("amount").alias("total"))
summary.orderBy(F.desc("total")).show(10)
```

### Tipos complexos

- `ArrayType`: coleção ordenada de elementos do mesmo tipo.
- `MapType`: pares chave-valor.
- `StructType`: estrutura de campos nomeados, potencialmente aninhados.
- `Row`: representação de um registro Spark.

```python
nested = spark.read.json("/data/events.json")
nested.select("customer.id", F.explode("items").alias("item"))
```

### Datas e funções de janela

Funções de janela calculam valores sobre grupos de linhas sem reduzir necessariamente a granularidade.

```python
w = Window.partitionBy("customer").orderBy("date", "id")
orders.withColumn("previous_amount", F.lag("amount").over(w))
orders.withColumn("running_total", F.sum("amount").over(
    w.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
```

`datediff` calcula diferença em dias; timestamps exigem atenção ao fuso horário e ao tipo de dado. `row_number`, `rank` e `dense_rank` possuem comportamentos diferentes em empates.

### Spark SQL

```python
orders.createOrReplaceTempView("orders")
spark.sql("SELECT customer, SUM(amount) AS total FROM orders GROUP BY customer").show()
```

Views temporárias pertencem à sessão; tabelas persistentes mantêm metadados no catálogo configurado. Uma view não implica materialização física.

## 5. RDDs

RDD (Resilient Distributed Dataset) é uma abstração imutável e particionada de dados distribuídos. Sua linhagem permite recomputar partições perdidas quando as fontes permanecem disponíveis.

| Característica | RDD | DataFrame |
|---|---|---|
| Estrutura | Objetos genéricos | Colunas com esquema |
| API | Funcional, baixo nível | Declarativa |
| Otimização | Mais manual | Catalyst |
| Uso | Algoritmos específicos | ETL e analytics tabulares |

```python
rdd = spark.sparkContext.parallelize(["spark kafka", "spark sql"])
counts = (rdd.flatMap(lambda line: line.split())
          .map(lambda word: (word, 1))
          .reduceByKey(lambda a, b: a + b))
print(counts.collect())  # Apenas para resultado pequeno
```

- `map`: um resultado por elemento.
- `flatMap`: zero ou mais resultados por elemento.
- `reduceByKey`: agrega valores por chave, combinando localmente quando possível.
- `mapPartitions`: executa uma função por partição, útil para amortizar inicializações.
- `take`, `count`, `collect`: ações.
- `toDF`: converte RDD de registros compatíveis em DataFrame.

Variáveis broadcast distribuem dados somente leitura aos executores sem reenviar o objeto com cada tarefa. Não confundir com broadcast join, que replica uma relação pequena para otimizar joins.

## 6. Particionamento e otimização

Partições são unidades de divisão lógica dos dados. O número e a distribuição das partições influenciam paralelismo, memória, shuffle e tamanho dos arquivos.

| Operação | Comportamento |
|---|---|
| repartition | Redistribui dados via shuffle; aumenta ou reduz partições |
| coalesce | Geralmente reduz partições sem shuffle completo |
| repartitionByRange | Distribui dados por intervalos de valores |
| write.partitionBy | Organiza arquivos em diretórios por colunas |
| cache / persist | Reutiliza resultados intermediários |

```python
orders.repartition(8, "customer")
orders.repartitionByRange(8, "date")
orders.coalesce(2)
orders.write.mode("overwrite").partitionBy("date").parquet("/tmp/orders")
orders.explain("formatted")
```

### Shuffle, skew e joins

Shuffle redistribui dados entre executores, frequentemente em agregações, joins e ordenações. Pode consumir rede, disco e memória. Data skew ocorre quando algumas chaves concentram grande parte dos dados, causando tarefas desproporcionalmente lentas.

- Filtrar cedo e selecionar somente colunas necessárias.
- Preferir funções nativas a UDFs Python quando possível.
- Usar broadcast join apenas quando a relação pequena couber adequadamente na memória.
- Avaliar Adaptive Query Execution (AQE) e tratamento de skew.
- Evitar `collect()` e `toPandas()` sobre grandes volumes.
- Evitar excesso de arquivos pequenos e particionamento por colunas de alta cardinalidade.
- Usar cache apenas quando houver reutilização e liberar com `unpersist()`.

UDFs permitem lógica personalizada, mas podem limitar otimizações e introduzir custos de serialização. Avaliar o plano de execução e métricas antes de alterar configurações.

## 7. HDFS e gerenciamento de clusters

HDFS (Hadoop Distributed File System) armazena arquivos em blocos distribuídos e replicados entre nós.

| Componente | Função |
|---|---|
| NameNode | Gerencia namespace e metadados dos blocos |
| DataNode | Armazena blocos e atende leituras/escritas |
| Replicação | Mantém cópias dos blocos para tolerância a falhas |
| YARN ResourceManager | Coordena recursos do cluster |
| YARN NodeManager | Gerencia recursos e containers em cada nó |

Spark pode usar Standalone, YARN ou Kubernetes como gerenciador de cluster. HDFS é armazenamento, não gerenciador de execução. YARN e HDFS são componentes distintos.

```bash
hdfs dfs -mkdir -p /data/raw
hdfs dfs -put orders.json /data/raw/
hdfs dfs -ls /data/raw
```

```python
df = spark.read.json("hdfs://namenode:9000/data/raw/orders.json")
```

O endereço e a porta são ilustrativos. Em modo cluster, arquivos locais e dependências devem estar acessíveis aos processos que precisam deles.

## 8. Processamento batch e Machine Learning

Pipelines batch processam conjuntos delimitados de dados e podem executar limpeza, integração, enriquecimento e treinamento de modelos.

```mermaid
flowchart LR
    A[HDFS - Dados brutos] --> B[Limpeza e integração]
    B --> C[Engenharia de atributos]
    C --> D[Pré-processamento]
    D --> E[Treinamento e avaliação]
    E --> F[Modelo persistido]
    C --> G[Dataset Parquet]
```

### Limpeza e preparação

- Validar tipos, chaves, valores ausentes e duplicatas.
- Normalização relacional reduz redundância; desnormalização facilita determinados acessos analíticos. Normalização numérica de atributos é outro conceito.
- Concatenar datasets com `unionByName` quando os esquemas forem compatíveis.
- Parquet é formato colunar com compressão e suporte a leitura seletiva de colunas.

### Spark ML

| Componente | Função |
|---|---|
| StringIndexer | Converte categorias em índices |
| OneHotEncoder | Converte índices em vetores de indicadores |
| VectorAssembler | Combina atributos em vetor |
| Estimator | Aprende parâmetros com fit |
| Transformer | Aplica transformação com transform |
| Pipeline | Encadeia estágios |

```python
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import LogisticRegression

# train e test devem conter category, amount e label.
indexer = StringIndexer(inputCol="category", outputCol="category_idx", handleInvalid="keep")
encoder = OneHotEncoder(inputCol="category_idx", outputCol="category_vec")
assembler = VectorAssembler(inputCols=["category_vec", "amount"], outputCol="features")
classifier = LogisticRegression(labelCol="label")
pipeline = Pipeline(stages=[indexer, encoder, assembler, classifier])
# model = pipeline.fit(train)
# predictions = model.transform(test)
# model.write().overwrite().save("/models/orders")
```

Separar treino e teste antes de ajustar transformações aprendidas evita vazamento de dados. Avaliar métricas adequadas e versionar modelos, dados e parâmetros. O modelo Spark ML deve ser salvo pela API própria, enquanto datasets podem ser gravados em Parquet.

## 9. Spark Streaming

A ementa aborda DStreams e micro-batches. Como complemento, vale distinguir a API clássica de Spark Streaming da API Structured Streaming.

| Aspecto | DStreams | Structured Streaming |
|---|---|---|
| Abstração | Sequência de RDDs | DataFrames de fluxo contínuo |
| API | StreamingContext | SparkSession, readStream/writeStream |
| Execução | Micro-batches | Micro-batches por padrão |
| Tempo | Janelas clássicas | Event time, processing time e watermarks |
| Uso | Sistemas legados e estudo | Preferência para novos projetos Spark |

### Conceitos essenciais

- **Micro-batch:** pequeno lote de eventos processado em intervalos.
- **Event time:** momento em que o evento ocorreu.
- **Processing time:** momento em que o sistema processa o evento.
- **Windowing:** agregação por intervalos de tempo; janelas podem ser fixas ou deslizantes.
- **Stateful processing:** manutenção de estado entre lotes, como totais e deduplicação.
- **Watermark:** limite de atraso usado em operações compatíveis para controlar estado; eventos muito atrasados podem ser descartados.
- **Checkpoint:** registra progresso e estado necessários à recuperação, conforme a API e a consulta.
- **Backpressure:** adaptação da entrada à capacidade de processamento; no DStream há configurações específicas, enquanto Structured Streaming usa mecanismos como limites por trigger.

```python
from pyspark.streaming import StreamingContext

ssc = StreamingContext(spark.sparkContext, 5)
lines = ssc.socketTextStream("localhost", 9999)
lines.flatMap(lambda x: x.split()).map(lambda x: (x, 1)).reduceByKey(lambda a,b: a+b).pprint()
# ssc.start()
# ssc.awaitTermination()
```

Exemplo didático da API clássica; a fonte socket não é adequada para produção. Operações com estado podem exigir checkpoint configurado. Para inferência em streaming, carregar um modelo previamente treinado e aplicar transformações compatíveis; não assumir que todo algoritmo batch suporta treinamento online.

## 10. Apache Kafka

Kafka é uma plataforma distribuída de event streaming baseada em logs persistentes. Não substitui um banco de dados relacional de propósito geral, embora retenha eventos e permita reprocessamento.

| Componente | Definição |
|---|---|
| Producer | Publica registros |
| Consumer | Lê registros |
| Broker | Servidor que armazena e atende partições |
| Topic | Categoria lógica de eventos |
| Partition | Log ordenado de registros |
| Offset | Posição de um registro dentro da partição |
| Consumer group | Consumidores que dividem o trabalho de leitura |
| Controller | Coordena metadados e liderança de partições |
| Replication factor | Número de réplicas por partição, incluindo líder |
| ISR | Réplicas consideradas sincronizadas |

```mermaid
flowchart LR
    P[Producer] --> T[Topic]
    T --> A[Partição 0]
    T --> B[Partição 1]
    A --> C[Consumer A]
    B --> D[Consumer B]
    C --> G[Grupo de consumidores]
    D --> G
```

A ordem é garantida dentro de uma partição, não globalmente no tópico. Uma chave pode direcionar eventos relacionados à mesma partição, conforme o particionador. Aumentar o número de partições pode alterar essa distribuição.

### ZooKeeper e KRaft

ZooKeeper era utilizado por versões anteriores para coordenação de metadados. KRaft usa um quorum de controllers baseado em Raft e elimina essa dependência externa. Kafka 4.x opera em KRaft; configurações de clusters legados dependem da versão.

### Retenção e compactação

Retenção por tempo ou tamanho remove segmentos antigos independentemente do consumo. Log compaction preserva, eventualmente, o valor mais recente por chave, conforme suas regras. Consumir uma mensagem não a remove automaticamente.

## 11. Produção e consumo de eventos

Uma mensagem pode conter chave, valor, timestamp e headers. Serialização converte estruturas em bytes; JSON, Avro e Protobuf são opções comuns.

### Garantias de entrega

| Semântica | Significado |
|---|---|
| At-most-once | Pode perder eventos, evita reentrega |
| At-least-once | Pode reentregar eventos; requer deduplicação |
| Exactly-once | Efeito único dentro de condições e fronteiras específicas |

`acks=0` não aguarda confirmação; `acks=1` aguarda o líder; `acks=all` aguarda as réplicas em ISR conforme a configuração. Combinar `acks=all`, `min.insync.replicas` e producer idempotente melhora durabilidade e evita determinadas duplicações de retries. Não garante sozinho exactly-once em um banco externo.

```python
# pip install confluent-kafka
import json
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092", "enable.idempotence": True})
producer.produce("orders", key="1", value=json.dumps({"id": 1, "amount": 100}))
producer.flush()
```

Em produção, verificar callbacks de entrega e erros; `flush()` não substitui essa validação.

```python
from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092", "group.id": "orders-etl",
    "auto.offset.reset": "earliest", "enable.auto.commit": False
})
consumer.subscribe(["orders"])
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            raise RuntimeError(str(msg.error()))
        event = json.loads(msg.value())
        print(event)  # Substituir por processamento e persistência confirmada
        consumer.commit(message=msg, asynchronous=False)
finally:
    consumer.close()
```

O commit deve ocorrer após o efeito desejado ser confirmado. Falha entre escrita e commit pode causar reprocessamento. `auto.offset.reset` só define o ponto inicial quando não há offset válido. Dentro de um grupo, cada partição é atribuída a no máximo um consumidor ativo por vez; consumidores excedentes podem ficar ociosos.

## 12. Integração Kafka e Spark

```mermaid
flowchart LR
    A[API ou aplicação] --> B[Kafka Producer]
    B --> C[Kafka Topic]
    C --> D[Spark Structured Streaming]
    D --> E[HDFS / Parquet]
    D --> F[Banco de dados]
    D --> G[Checkpoint persistente]
```

Exemplo complementar com Structured Streaming; requer o conector Spark SQL Kafka compatível com a versão do Spark e Scala.

```python
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType, DoubleType

schema = StructType([StructField("id", LongType()), StructField("amount", DoubleType())])
source = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:9092")
          .option("subscribe", "orders")
          .option("startingOffsets", "earliest")
          .option("maxOffsetsPerTrigger", 10000).load())
parsed = source.select(F.from_json(F.col("value").cast("string"), schema).alias("data"),
                       F.col("timestamp").alias("event_time"))
clean = parsed.select("data.*", "event_time").filter("id IS NOT NULL AND amount >= 0")
query = (clean.writeStream.format("parquet").outputMode("append")
         .option("path", "hdfs://namenode:9000/data/orders")
         .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/orders")
         .start())
query.awaitTermination()
```

O timestamp Kafka pode representar criação ou chegada ao broker, conforme configuração; use timestamp do payload quando o tempo real de negócio for necessário. `startingOffsets` vale para uma nova consulta; a retomada usa o checkpoint. Structured Streaming gerencia seus próprios offsets, não dependendo de commits tradicionais do consumer group para recuperação.

### Agregações temporais

```python
metrics = (clean.withWatermark("event_time", "10 minutes")
           .groupBy(F.window("event_time", "5 minutes"))
           .agg(F.sum("amount").alias("total")))
```

Para persistir agregações, escolher modo de saída e sink compatíveis. Joins entre streams exigem condições temporais e watermarks adequados para limitar estado. `foreachBatch` permite integrar destinos adicionais, mas exige idempotência para evitar efeitos duplicados.

### Kafka Streams, ksqlDB e Kafka Connect

| Tecnologia | Aplicação |
|---|---|
| Kafka Streams | Biblioteca Java para processamento de eventos e estado |
| ksqlDB (KSQL) | Processamento declarativo de streams com SQL-like |
| Kafka Connect Source | Integra fontes externas ao Kafka |
| Kafka Connect Sink | Envia eventos Kafka para destinos externos |
| Spark | Processamento distribuído batch e streaming, integração com analytics e ML |

## 13. Stack de ETL em tempo real

| Ferramenta | Responsabilidade |
|---|---|
| Apache Airflow | Orquestração de workflows, dependências, retries e agendamentos |
| Apache Kafka | Transporte e retenção de eventos |
| Schema Registry | Registro e compatibilidade de esquemas de mensagens |
| PySpark | Limpeza, transformação e agregação |
| Apache Cassandra | Banco distribuído wide-column, modelado conforme consultas |
| MongoDB | Banco de documentos, adequado a estruturas flexíveis |
| HDFS | Armazenamento distribuído de arquivos |
| Streamlit | Interface de visualização e monitoramento |
| Kafka Control Center | Interface de administração e monitoramento do ecossistema Kafka, conforme distribuição |

```mermaid
flowchart LR
    A[API] --> B[Producer]
    B --> C[Kafka KRaft]
    C --> D[PySpark Consumer]
    D --> E[Cassandra]
    E --> F[Aplicações analíticas]
    S[Schema Registry] -.-> B
    S -.-> D
    O[Airflow] -.-> B
    O -.-> D
```

Airflow não é motor de streaming: pode orquestrar deploy, inicialização, tarefas finitas e verificações de saúde de serviços contínuos. Evitar ocupar workers indefinidamente sem estratégia operacional.

Cassandra distribui dados pela partition key; clustering columns organizam registros dentro da partição. Modelar tabelas de acordo com padrões de consulta, evitando partições ilimitadas e hotspots. MongoDB armazena documentos BSON; índices e chaves de idempotência ajudam na consulta e persistência de eventos.

### Prompt Engineering (módulo bônus)

Definir objetivo, contexto, restrições e formato de saída de um LLM. Em pipelines de dados, validar respostas, evitar exposição de credenciais ou dados pessoais e tratar saídas geradas como não confiáveis até validação. A ementa menciona um e-book, sem detalhar seu conteúdo.

## 14. Resiliência, segurança e monitoramento

### Cluster Kafka multi-node

Em um exemplo com três brokers, replication factor 3, `min.insync.replicas=2` e `acks=all`, uma partição pode continuar aceitando escritas após a perda de uma réplica, desde que haja líder disponível e duas réplicas em ISR. A disponibilidade também depende do quorum de controllers e da configuração de eleição.

| Falha | Estratégia |
|---|---|
| Broker indisponível | Eleição de líder entre réplicas elegíveis |
| Consumer indisponível | Rebalanceamento do grupo |
| Executor Spark indisponível | Reexecução de tarefas e recomputação quando possível |
| Aplicação streaming interrompida | Retomada a partir de checkpoint compatível |
| Evento inválido | Quarentena ou dead-letter topic |
| Destino indisponível | Retry com backoff, alerta e controle de duplicação |

Replicação não substitui backup: exclusões, corrupção lógica e falhas regionais podem afetar réplicas. Definir RPO (perda tolerável de dados) e RTO (tempo tolerável de recuperação), backups e testes de restauração.

### Segurança

- TLS para criptografia em trânsito; SASL ou mTLS para autenticação conforme configuração.
- ACLs Kafka para autorização de tópicos e grupos.
- Privilégio mínimo em bancos e sistemas de arquivos.
- Segredos em gerenciadores apropriados; nunca no Git.
- Separar ambientes DEV e PROD e proteger interfaces administrativas.

### Monitoramento e performance

| Métrica | Interpretação |
|---|---|
| Consumer lag | Distância entre progresso do consumidor e fim do log |
| Under-replicated partitions | Partições com réplicas insuficientemente sincronizadas |
| Throughput | Eventos ou bytes processados por segundo |
| Batch duration | Tempo de execução de cada micro-batch |
| Input / processed rows per second | Relação entre entrada e capacidade de processamento |
| State size | Crescimento do estado de operações streaming |
| Shuffle read/write e spill | Custos de redistribuição e pressão de memória |
| GC e memória de executores | Indícios de pressão sobre recursos |

Ajustar número de partições, executores, tamanho de lote, compressão e limites de entrada com base em métricas. Se a taxa de chegada superar persistentemente a capacidade, o backlog cresce. Escalar horizontalmente exige verificar também gargalos no destino.

## 15. Projetos práticos

A tabela resume os objetivos identificados na ementa; não representa resultados de execução.

| Projeto | Objetivo | Tecnologias |
|---|---|---|
| 1 | Extrair JSON, limpar e carregar em banco relacional | PySpark, JDBC, SQL |
| 2 | Explorar 50 scripts de manipulação e otimização distribuída | DataFrames, RDDs, partições, UDFs, janelas |
| 3 | Limpar dados batch e automatizar treinamento de IA | HDFS, PySpark SQL, Spark ML, Parquet |
| 4 | Processar e analisar streams com Machine Learning | Spark Streaming, DStreams, banco de dados |
| 5 | Extrair, processar e armazenar eventos em tempo real | Kafka, Spark Streaming, HDFS, Parquet |
| 6 | Monitorar criptomoedas em tempo real | API, Kafka, MongoDB, Streamlit |
| 7 | Construir stack de ETL em tempo real | Airflow, Kafka KRaft, PySpark, Cassandra, Docker |
| 8 | Simular falhas e recuperação em gestão de vendas | Multi-node Kafka, replicação, Spark Streaming |

Para documentar cada projeto no GitHub: objetivo, arquitetura, dependências e versões, instruções de execução, esquema dos dados, validações, resultados observados e limitações.

## 16. Checklist e referências

### Checklist de revisão

- [ ] Diferenciar batch, streaming, paralelismo e distribuição.
- [ ] Explicar Driver, Executor, Job, Stage e Task.
- [ ] Diferenciar transformações de ações e RDD de DataFrame.
- [ ] Construir ETL JSON com schema explícito e JDBC.
- [ ] Manipular arrays, maps, structs, datas e funções de janela.
- [ ] Identificar shuffle, skew e uso inadequado de collect.
- [ ] Diferenciar repartition, coalesce e particionamento de arquivos.
- [ ] Explicar HDFS, YARN e gerenciadores de cluster.
- [ ] Construir pipeline batch de pré-processamento e treinamento.
- [ ] Diferenciar DStreams e Structured Streaming.
- [ ] Explicar event time, watermark, estado e checkpoint.
- [ ] Diferenciar topic, partition, offset, broker e consumer group.
- [ ] Explicar KRaft, ISR, replicação e acknowledgements.
- [ ] Entender garantias de entrega e idempotência de destinos.
- [ ] Integrar Kafka, Spark, HDFS e bancos de dados.
- [ ] Diferenciar Airflow, Kafka Connect, Kafka Streams e ksqlDB.
- [ ] Monitorar lag, throughput, falhas e consumo de recursos.
- [ ] Planejar segurança, backup e recuperação de desastres.

### Referências técnicas

- [Apache Spark](https://spark.apache.org/docs/latest/)
- [PySpark API](https://spark.apache.org/docs/latest/api/python/)
- [Apache Kafka](https://kafka.apache.org/documentation/)
- [Apache Hadoop](https://hadoop.apache.org/docs/current/)
- [Apache Airflow](https://airflow.apache.org/docs/)
- [Apache Cassandra](https://cassandra.apache.org/doc/latest/)
- [MongoDB](https://www.mongodb.com/docs/)
- [Docker](https://docs.docker.com/)
- [Pandas](https://pandas.pydata.org/docs/)
- [SQLAlchemy](https://docs.sqlalchemy.org/)
- [Streamlit](https://docs.streamlit.io/)

> Exemplos não executados e referências não verificadas nesta elaboração. Ajustar versões, dependências, credenciais, caminhos e configurações antes de executar. A ementa não fornece scripts originais nem resultados dos projetos.
