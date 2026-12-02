<div align="center">

<img src="assets/banner.gif" alt="GitHub Star Rush & Bot Share: NiFi, Kafka, Spark and Superset running inside Docker Compose, fed by the GitHub API" width="100%"/>

<br/>

[![Apache NiFi](https://img.shields.io/badge/Apache%20NiFi-1.28.1-728E9B?style=for-the-badge&logo=apachenifi&logoColor=white)](https://nifi.apache.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-single%20broker-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Spark-Structured%20Streaming-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Superset](https://img.shields.io/badge/Apache%20Superset-dashboard-20A6C9?style=for-the-badge&logo=apachesuperset&logoColor=white)](https://superset.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)
[![Python](https://img.shields.io/badge/PySpark-Python%203-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)

**A real-time data pipeline that finds the GitHub repositories collecting stars fastest<br/>and measures how much public activity comes from bot accounts.**

</div>

<br/>

| | | | |
|:--|:--|:--|:--|
| [01 Overview](#overview) | [02 Architecture](#architecture) | [03 Quick Start](#quick-start) | [04 Pipeline Stages](#pipeline-stages) |
| [05 Testing](#testing) | [06 Deliverables](#deliverables) | [07 Data Protection](#data-protection) | [08 Troubleshooting](#troubleshooting) |
| [09 Team](#team) | | | |

<br/>

<a id="overview"></a>
<img src="assets/headers/01-overview.gif" alt="01 Overview" width="100%"/>

This is **Project 9, "GitHub Star Rush and Bot Share"**, from the *Real-Time Data Pipeline Projects* brief of the Selected Topics course. The pipeline collects live public data, filters it in NiFi, publishes it to Kafka, processes it with Spark Structured Streaming, and shows the result in two places: readable tables in the **console** (the graded output) and an **Apache Superset** dashboard. Every service runs inside **Docker Compose**.

### At a glance

| | |
|:--|:--|
| **Question we answer** | Which repositories are getting stars quickly right now, and what share of all events comes from bot accounts? |
| **Data source** | GitHub public events API, `https://api.github.com/events` (no account or key needed) |
| **Core logic** | Split `WatchEvent` (a star) from other events, flag actors whose login ends with `[bot]`, count stars per repository in a sliding window, and compute the bot share of all events |
| **Kafka topic** | `github-stars` |
| **Outputs** | Console tables and a Superset dashboard |
| **Runtime** | Docker Compose, one container per service |

### Tech stack

| Layer | Tool | Version or note |
|:--|:--|:--|
| Source | GitHub Events API | Unauthenticated limit: 60 requests per hour |
| Ingest and filter | Apache NiFi | 1.28.1, standard processors only |
| Message backbone | Apache Kafka | One local broker |
| Processing | Apache Spark (PySpark) | Structured Streaming, `local[*]` mode |
| Kafka connector | `spark-sql-kafka-0-10` | Must match your Spark and Scala versions |
| Dashboard | Apache Superset | Runs in Docker |
| Runtime | Docker Compose | On Windows, use WSL2 |
| Java | JDK 21 | `JAVA_HOME` set, as in the NiFi installation guide |

<br/>

<a id="architecture"></a>
<img src="assets/headers/02-architecture.gif" alt="02 Architecture" width="100%"/>

<div align="center">
<img src="assets/pipeline.gif" alt="Animated pipeline: GitHub, NiFi, Kafka, Spark, then Console and Superset, all inside Docker Compose" width="100%"/>
</div>

<br/>

| # | Stage | Tool | What happens |
|:-:|:--|:--|:--|
| 1 | **Poll** | GitHub Events API | Public events are polled every 1 to 2 minutes. |
| 2 | **Ingest and filter** | Apache NiFi | Events are de-duplicated, fields are extracted, `WatchEvent` is separated from other events, and bot actors are flagged. |
| 3 | **Publish** | Apache Kafka | One JSON record per message on the topic `github-stars`. |
| 4 | **Process** | Spark Structured Streaming | Reads the topic, parses the JSON with an explicit schema, and runs windowed aggregations. |
| 5 | **Deliver** | Console and Superset | Readable console tables for the graded output, plus a live Superset dashboard. |

```mermaid
flowchart LR
    A[GitHub Events API] --> B
    subgraph DOCKER [Docker Compose]
      B[Apache NiFi<br/>ingest and filter] --> C[(Apache Kafka<br/>topic: github-stars)]
      C --> D[Spark Structured Streaming]
      D --> E[Console output]
      D --> F[Apache Superset]
    end
```

### Design decisions

| Decision | Why |
|:--|:--|
| Filter in NiFi, before Kafka | Kafka only carries the records the pipeline needs. |
| One topic for the project (`github-stars`) | Keeps the flow simple and easy to check with the console consumer. |
| One JSON record per Kafka message | Makes parsing in Spark straightforward and the Kafka test exact. |
| Explicit schema with `from_json` | No schema guessing, and bad records are easy to spot. |
| Windowed aggregation with a watermark | Gives results that update as events arrive and closes old windows. |
| `checkpointLocation` set on every query | Makes the restart test meaningful: the query resumes from stored offsets. |
| Only an `is_bot` flag leaves NiFi, not the actor login | Keeps personal identifiers out of Kafka, Spark and the dashboards. |

<br/>

<a id="quick-start"></a>
<img src="assets/headers/03-quick-start.gif" alt="03 Quick Start" width="100%"/>

> **Status:** this section describes the target setup. Replace the placeholders with your final file names and ports once the compose file is in the repository.

**Requirements:** Docker with Docker Compose (on Windows, use WSL2).

### 1. Start the stack

```bash
git clone https://github.com/<your-user>/<your-repo>.git
cd <your-repo>

docker compose up -d      # NiFi, Kafka, Spark, Superset, ...
docker compose ps         # check that every container is running
```

| Service | Default address | Notes |
|:--|:--|:--|
| NiFi | `https://localhost:8443/nifi` | Credentials come from your compose file. |
| Kafka | `localhost:9092` | One local broker. |
| Superset | `http://localhost:8088` | Create the admin user on first start. |

### 2. Create the Kafka topic

Create the topic **before** you run the NiFi flow:

```bash
kafka-topics.sh --create --topic github-stars --bootstrap-server localhost:9092
```

Inside Docker, run the same command in the Kafka container, for example `docker compose exec kafka <path-to>/kafka-topics.sh ...` (the script path depends on the image).

### 3. Check that NiFi is publishing

Before you connect Spark, confirm the messages arrive:

```bash
kafka-console-consumer.sh --topic github-stars --bootstrap-server localhost:9092 --from-beginning
```

### 4. Run the Spark job

The Kafka connector package must match your Spark and Scala versions. Example for Spark 3.5.1 on Scala 2.12:

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  your_script.py
```

### Repository layout

Suggested layout (adjust to what is in the repository):

```text
.
├── README.md
├── docker-compose.yml        # all services
├── nifi/                     # exported flow definition or template
├── spark/                    # PySpark script
├── superset/                 # dashboard export
├── fallback/                 # saved API responses for the offline demo
├── docs/                     # screenshots and the presentation
└── assets/                   # banner, pipeline and section header GIFs
```

<br/>

<a id="pipeline-stages"></a>
<img src="assets/headers/04-pipeline-stages.gif" alt="04 Pipeline Stages" width="100%"/>

### 1. Ingestion and filtering (NiFi)

| Step | Processor | Purpose |
|:--|:--|:--|
| Poll | `InvokeHTTP` | Calls the events API every 1 to 2 minutes with `Accept` and `User-Agent` headers. |
| Split | `SplitJson` on `$[*]` | One FlowFile per event. |
| De-duplicate | `DetectDuplicate` on the event id | Skips events already seen. Needs the cache services described below. |
| Extract | `EvaluateJsonPath` | Reads event type, repository name, actor and time. |
| Route | `RouteOnAttribute` | Splits `WatchEvent` from other events and flags actors whose login ends with `[bot]`. |
| Publish | `PublishKafka_2_6` | Sends one JSON record per message to `github-stars`. |

**Controller services for `DetectDuplicate`:** create a `DistributedMapCacheServer` and a `DistributedMapCacheClientService` (server `localhost`, default port `4557`), enable both, select the client service in `DetectDuplicate`, and set an **Age Off Duration** so old ids expire.

**Our own filtering rule:** _TODO: describe the extra rule your team added and why you chose it (the brief requires at least one)._

**Records kept and dropped:** _TODO: fill in the counts from NiFi data provenance._

### 2. Publishing (Kafka)

- Topic `github-stars` on a single local broker.
- One JSON record per message, checked with the console consumer before Spark starts.

### 3. Processing (Spark Structured Streaming)

- Reads with `readStream.format("kafka")`, casts `value` to a string, and parses it with `from_json` and an **explicit schema**.
- Sets `startingOffsets` on purpose: `earliest` replays the topic, `latest` reads only new data.
- Sets a `checkpointLocation`, so a restarted query resumes from the stored offsets.
- Counts `WatchEvent` per repository in a **sliding window** and computes the **bot share** of all events.

Reference sketch (adapt names and windows to your flow):

```python
from pyspark.sql import SparkSession, functions as F, types as T

spark = SparkSession.builder.appName("github-star-rush").master("local[*]").getOrCreate()

schema = T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("type", T.StringType()),
    T.StructField("repo", T.StringType()),
    T.StructField("is_bot", T.BooleanType()),
    T.StructField("created_at", T.TimestampType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "localhost:9092")
       .option("subscribe", "github-stars")
       .option("startingOffsets", "earliest")
       .load())

events = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
             .select("e.*")
             .withWatermark("created_at", "10 minutes"))

stars = (events.filter(F.col("type") == "WatchEvent")
               .groupBy(F.window("created_at", "10 minutes", "2 minutes"), "repo")
               .count())

bot_share = (events.groupBy(F.window("created_at", "10 minutes", "2 minutes"))
                   .agg(F.avg(F.col("is_bot").cast("int")).alias("bot_share")))

for name, df in [("stars", stars), ("bot_share", bot_share)]:
    (df.writeStream.outputMode("update").format("console")
       .option("truncate", "false")
       .option("checkpointLocation", f"./checkpoints/{name}")
       .start())

spark.streams.awaitAnyTermination()
```

### 4. Output (Console and Superset)

- **Console:** readable tables written with `truncate=false`.
- **Superset (Docker):** a dashboard with the top repositories by stars, the bot share, and events by type. Superset needs a SQL database to read from, so the aggregates have to be written to one (for example PostgreSQL). _TODO: confirm and document the sink your team chose._

### 5. Fallback demo

Every project needs a fallback, so the demo still works without internet or if the API changes. Save a real response from the events API (from the browser, or with a NiFi `InvokeHTTP` and `PutFile` flow) into `fallback/`, then replay it with `GetFile`. Only the live call is replaced; the pipeline through Kafka stays the same.

<br/>

<a id="testing"></a>
<img src="assets/headers/05-testing.gif" alt="05 Testing" width="100%"/>

| Test | What it proves | Evidence |
|:--|:--|:--|
| **Source** | The first processor shows data (queue counts and data provenance). | _TODO: screenshot_ |
| **Filter** | A known sample with matching and non-matching records is routed correctly. | _TODO: screenshot_ |
| **Kafka** | The console consumer shows exactly the messages NiFi published. | _TODO: screenshot_ |
| **End to end** | A saved fallback response with a known number of records gives the expected counts. | _TODO: screenshot_ |
| **Restart** | After restarting NiFi and the Spark query with the same `checkpointLocation`, the pipeline resumes. Explain any duplicates. | _TODO: screenshot_ |
| **Back-pressure** | With a small queue threshold and the downstream processor stopped, NiFi applies back-pressure. | _TODO: screenshot_ |

<br/>

<a id="deliverables"></a>
<img src="assets/headers/06-deliverables.gif" alt="06 Deliverables" width="100%"/>

- [ ] NiFi flow (exported definition or template) and screenshots of the running canvas, including the controller services
- [ ] Kafka topic names and the commands used to create them
- [ ] Spark script, the `spark-submit` command with `--packages`, and a recording or screenshots of the console output
- [ ] Test evidence, one item for each test above
- [ ] Presentation
- [ ] Completed Selected Topics cover sheet (team members and Team ID)

<br/>

<a id="data-protection"></a>
<img src="assets/headers/07-data-protection.gif" alt="07 Data Protection and Ethics" width="100%"/>

- The project shows **aggregates only** (counts and shares). Actor logins are used only to detect the `[bot]` suffix and are not stored or printed.
- Only public fields from the events API are used.
- We respect GitHub's terms: a descriptive `User-Agent` is sent and polling stays within the rate limit.

<br/>

<a id="troubleshooting"></a>
<img src="assets/headers/08-troubleshooting.gif" alt="08 Troubleshooting" width="100%"/>

| Problem | Likely cause | Fix |
|:--|:--|:--|
| Spark cannot find the Kafka data source | The connector package is missing or does not match your versions | Pass `--packages` with the exact Spark and Scala versions of your build. |
| `DetectDuplicate` stays invalid | The cache services are not set up or not enabled | Create and enable the `DistributedMapCacheServer` and the client service (server `localhost`, port `4557`), then select the client in the processor. |
| The API answers with an error after a while | The unauthenticated limit of 60 requests per hour was reached | Poll every 1 to 2 minutes, or use a free personal token for more. |
| NiFi cannot publish | The topic does not exist yet | Create the topic before you run the flow. |
| The restart test does not resume | No `checkpointLocation` was set | Set a checkpoint folder on every streaming query. |
| Duplicates appear after a restart | A restart can replay records that were not yet committed | Expected behavior. Explain it in the restart test evidence. |
| Windowed results do not show up | Append mode only shows a window after the watermark closes it | Use `update` or `complete` output mode while testing. |
| Kafka is hard to run on Windows | Kafka scripts assume a Linux shell | Run Kafka through WSL2 (inside Docker this does not apply). |
| The live source is down during the demo | No internet or the API changed | Switch to the saved fallback response. |

<br/>

<a id="team"></a>
<img src="assets/headers/09-team.gif" alt="09 Team" width="100%"/>

| Name | Role |
|:--|:--|
| Mohammed Ahmed | Data Science student, Faculty of Computers and Information, Helwan National University |
| _TODO_ | _TODO_ |

**Team ID:** _TODO_

### Acknowledgements

Built for the *Selected Topics* course. Logos belong to their respective projects and are used only to identify the tools: [GitHub](https://github.com/), [Apache NiFi](https://nifi.apache.org/), [Apache Kafka](https://kafka.apache.org/), [Apache Spark](https://spark.apache.org/), [Apache Superset](https://superset.apache.org/) and [Docker](https://www.docker.com/).

<br/>

<div align="center">

<sub>Real-time pipeline: GitHub Events API → NiFi → Kafka → Spark → Console and Superset, all in Docker.</sub>

</div>
