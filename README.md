# Big Data Analytics of the US Stock Market

Course project for *Arhitektura sistema velikih skupova podataka* (FTN Novi Sad).

One system, two views of the US stock market:

- **Batch (Robert, dividend investor):** daily prices, dividends and splits for 9,000+ tickers since 1962, used for ten questions about dividend reliability, crises, total return and sectors.
- **Stream (Sarah, market surveillance):** live quotes, minute bars and news from Alpaca for 30 symbols, checked against each stock's own history by five stream processors.

The architecture follows the medallion pattern (raw → transformation → curated) and runs fully in Docker on one laptop with 8 GB of RAM.

## Components

| Diagram box | Container(s) | Technology |
|---|---|---|
| Raw and transformation zone | `namenode`, `datanode` (+ `hdfs-init`) | HDFS 3.5 |
| Table catalog | `hive-metastore` | Hive 4.2 metastore |
| Transformer, Spark Structured Streaming | `spark-master`, `spark-worker` | Spark 4.2 (PySpark) |
| Message broker | `kafka` (+ `kafka-init`) | Kafka 4.1, KRaft, one broker |
| Producers: prices, news | `producer-prices`, `producer-news` | Python, websockets, confluent-kafka |
| Replayer | `replayer` | Python (KT2 skeleton) |
| Curated zone | `citus` | PostgreSQL 17 + Citus, star schema |
| Platform metadata | `postgres` | PostgreSQL 17 (Airflow, metastore, Metabase) |
| Orchestration | `airflow` | Airflow 3.3, standalone, LocalExecutor |
| Dashboards | `metabase` | Metabase |
| Debug tool | `kafka-ui` | Kafka UI (not on the diagram) |

Python download, the batch loader and the Spark jobs are not separate containers: they are Airflow tasks and Spark applications that run on the containers above.

## Requirements

- Docker with the Compose plugin (`docker compose version`)
- About 8 GB of RAM and 15 GB of free disk for the images
- Alpaca API keys (free Paper Trading account) for the stream producers

## Quick start

```bash
cp .env.example .env          # then fill in APCA_API_KEY_ID and APCA_API_SECRET_KEY
./scripts/cluster_up.sh all   # first run builds the images (several minutes)
docker stats --no-stream      # memory use per container
```

Modes of `scripts/cluster_up.sh`:

| Mode | Starts |
|---|---|
| `batch` | HDFS, Spark, Hive metastore, PostgreSQL, Citus, Airflow, Metabase |
| `stream` | `batch` + Kafka + both producers |
| `replay` | `batch` + Kafka + replayer |
| `all` | `stream` + Kafka UI |

Stop everything with `./scripts/cluster_down.sh` (add `--volumes` for a full reset).

### Web interfaces

| Service | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| Spark master | http://localhost:8000 |
| Airflow | http://localhost:8080 |
| Metabase | http://localhost:3000 |
| Kafka UI | http://localhost:8092 |

## Checking the platform

1. **Airflow:** unpause and trigger the `platform_check` DAG. It checks the HDFS zone directories, the Citus curated schema, and submits a Spark smoke test that touches HDFS and the Hive metastore. It does not load or process project data.
2. **Producers:** `docker compose logs -f producer-prices producer-news` shows the Alpaca handshake (`connected`, `authenticated`, active subscription) and a message count every 60 s.
   Outside US market hours (15:30–22:00 CET on weekdays) the price stream is silent. Set `ALPACA_PRICES_FEED=test` in `.env` to use Alpaca's test feed (symbol `FAKEPACA`) at any time.
3. **Kafka UI:** topics `trades`, `quotes`, `bars`, `news` and their messages.
4. **Metabase:** first login creates an admin user; add the database *PostgreSQL*, host `citus`, port `5432`, database `curated`, user `citus`.

The free Alpaca plan allows at most 30 symbols for trades and quotes together (bars are not counted), so the price producer subscribes to quotes and minute bars for all 30 symbols and leaves trades out. The `trades` topic stays for replays and a paid plan.

The free Alpaca plan also allows **one connection per stream**. If another client (for example the cloud recorder) is connected, the producers log `Connection limit reached (406)` and retry every 60 s.

## Repository layout

```
docker-compose.yml     joins the compose files of all components, shared network
<component>/docker-compose.yml   services, memory limits and profiles of that component
scripts/               cluster_up.sh, cluster_down.sh
hadoop/  hive/  spark/  kafka/  airflow/   image definitions and configuration
metabase/              compose file only (official image)
postgres/init/         creates the airflow, metastore and metabase databases
citus/init/            curated zone star schema (dimensions, alert fact table)
airflow/dags/          platform_check, batch_pipeline (KT2 skeleton)
spark/jobs/            Spark applications (smoke test now, batch and stream jobs in KT3)
ingestion/             Alpaca producers, replayer, watchlist, tests
docs/                  design documents
```

Producer tests (fake Alpaca server, no keys needed): `cd ingestion && python -m unittest test_producers.py`.

## Data sources

- Batch: [9000+ Tickers of Stock Market Data (Full History)](https://www.kaggle.com/datasets/jakewright/9000-tickers-of-stock-market-data-full-history), Kaggle, `all_stock_data.parquet`. The license is listed as "Other"; the data is not redistributed here.
- Sectors: Kaggle `sp500_companies` (S&P 500 only).
- Inflation: World Bank indicator `FP.CPI.TOTL.ZG` for the United States.
- Stream: [Alpaca market data](https://docs.alpaca.markets/docs/streaming-market-data) (IEX feed) and [news](https://docs.alpaca.markets/docs/streaming-real-time-news) WebSocket streams.

Datasets, the stream archive and API keys are never committed.

## Open for KT3

- [ ] **Check split adjustment of the batch data:** compare AAPL `Close` on 2020-08-28 and 2020-08-31 (4:1 split). About 500 → 129 means prices are not adjusted; about 125 on both days means they are.
- [ ] **Decide on MDM (answer G4.4, table `dim_ticker`):** define its purpose better or remove it. If it stays: list which ticker renames, share classes and sectors it covers, who fills it, and which questions use it. If it goes: update G4.4 in `Sesije_Projektovanja` and every place that relies on `dim_ticker` (the `fact_alert` foreign key, stream processor 4, sector questions).
- [ ] Measure memory with batch and stream running (`docker stats`).
- [ ] Verify Spark 4.2 against the Hive 4.2 metastore with real tables.
- [ ] Batch download and load tasks, Spark transformer jobs, ten batch queries.
- [ ] Stream archive query, five stream processors, replayer.
- [ ] Start the cloud stream recorder right after KT2 (20 trading days until 25.1.2027).
