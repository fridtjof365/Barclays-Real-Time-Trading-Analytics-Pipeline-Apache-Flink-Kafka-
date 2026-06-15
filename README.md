# Barclays Real-Time Trading Analytics Pipeline — Apache Flink + Kafka + InfluxDB

A production-style real-time data engineering pipeline addressing the **data velocity challenge** in investment banking. Built as part of an MSc Data Science Data Engineering module at the University of Leicester, this project analyses Barclays' existing data landscape and proposes — and implements — a novel stream processing architecture using Apache Flink to handle high-frequency trading data in real time.

---

## Problem Statement

> **Modern investment banks like Barclays generate millions of trading events per second. Batch-oriented data architectures introduce latency that is unacceptable for real-time risk management, fraud detection, and P&L monitoring. How can a streaming-first architecture solve the data velocity problem?**

Traditional data warehousing approaches (ETL → batch processing → reporting) are insufficient for financial use cases where a delay of even seconds can result in significant financial exposure. This project proposes and implements a **stream-first pipeline** using Apache Flink as the core processing engine to address this limitation.

---

## Architecture

```
                        ┌─────────────────────────────────────┐
                        │         DATA SOURCES                │
                        │   Alpha Vantage API (BARC.L live)   │
                        └──────────────┬──────────────────────┘
                                       │ HTTP polling
                                       ▼
                        ┌─────────────────────────────────────┐
                        │         KAFKA PRODUCER              │
                        │  transaction_producer_barclays.py   │
                        │  • Fetches live BARC.L quote data   │
                        │  • Enriches with event metadata     │
                        │  • Publishes to trades-topic        │
                        └──────────────┬──────────────────────┘
                                       │ JSON events → Kafka
                                       ▼
                        ┌─────────────────────────────────────┐
                        │      APACHE KAFKA (Message Bus)     │
                        │  Topic: trades-topic (4 partitions) │
                        │  Confluent Platform 7.5.0           │
                        └──────────────┬──────────────────────┘
                                       │ Stream consumption
                                       ▼
                        ┌─────────────────────────────────────┐
                        │    APACHE FLINK STREAM PROCESSOR    │
                        │       flink_processor.py            │
                        │                                     │
                        │  ┌──────────────────────────────┐  │
                        │  │  Fraud Detection             │  │
                        │  │  • High notional alerts      │  │
                        │  │  • High volume alerts        │  │
                        │  │  • Price deviation (>5%)     │  │
                        │  └──────────────────────────────┘  │
                        │  ┌──────────────────────────────┐  │
                        │  │  Real-Time P&L Calculation   │  │
                        │  │  • Per-instrument tracking   │  │
                        │  │  • Reference price baseline  │  │
                        │  └──────────────────────────────┘  │
                        │  ┌──────────────────────────────┐  │
                        │  │  Volatility Monitoring       │  │
                        │  │  • Rolling 5-event window    │  │
                        │  │  • High-low range tracking   │  │
                        │  └──────────────────────────────┘  │
                        │  ┌──────────────────────────────┐  │
                        │  │  Value at Risk (VaR 95%)     │  │
                        │  │  • 20-event price history    │  │
                        │  │  • Historical simulation      │  │
                        │  │  • Monetary VaR output       │  │
                        │  └──────────────────────────────┘  │
                        └──────────────┬──────────────────────┘
                                       │ Enriched JSON stream
                                       ▼
                        ┌─────────────────────────────────────┐
                        │         INFLUXDB 2.7                │
                        │   Time-series storage & querying    │
                        │   Bucket: trading-metrics (720h)    │
                        └─────────────────────────────────────┘
```

---

## What the Pipeline Computes (Per Event, In Real Time)

Every trading event flowing through the pipeline is enriched with four analytical outputs simultaneously:

### 1. Real-Time P&L Calculation
- Tracks cumulative profit and loss per instrument against a reference (opening) price
- Outputs both absolute P&L (£) and percentage return per event
- State is maintained across the full trading session using PyFlink's stateful operators

### 2. Rolling Volatility
- Computes a **5-event rolling average** of the high-low price range per instrument
- Provides a lightweight intraday volatility proxy without requiring a full window aggregation framework

### 3. Value at Risk (VaR 95%)
- Maintains a **20-event rolling price history** per instrument
- Computes historical simulation VaR at the 95% confidence level
- Outputs both percentage VaR and monetary VaR based on current position size
- Designed to mirror simplified regulatory risk reporting workflows used in investment banking

---

## Data Schema

Each event produced to Kafka contains:

| Field | Type | Description |
|---|---|---|
| `event_id` | string | Unique event identifier (symbol + timestamp) |
| `timestamp` | ISO datetime | Event creation time |
| `instrument_id` | string | Ticker symbol (BARC.L) |
| `open_price` | float | Session opening price (£) |
| `close_price` | float | Current/latest price (£) |
| `high_price` | float | Session high (£) |
| `low_price` | float | Session low (£) |
| `volume` | int | Shares traded |
| `notional_value` | float | `close_price × volume` |
| `reference_price` | float | Previous close (£) |
| `price_change` | float | Absolute price change |
| `price_change_pct` | float | Percentage price change |
| `direction` | string | BUY / SELL signal |
| `position_size` | int | Simulated position in shares |

---

## Tech Stack

| Component | Technology | Version |
|---|---|---|
| Stream processor | Apache Flink (PyFlink) | 1.17.2 |
| Message broker | Apache Kafka (Confluent) | 7.5.0 |
| Coordination | Apache Zookeeper | 7.5.0 |
| Time-series DB | InfluxDB | 2.7 |
| Market data API | Alpha Vantage | — |
| Containerisation | Docker + Docker Compose | — |
| Language | Python | 3.x |
| Kafka client | kafka-python | 2.0.2 |
| Monitoring UI | Kafka UI (Provectus) | latest |
| Flink UI | Flink Web Dashboard | port 8081 |

---

## Infrastructure (Docker Compose)

The entire stack runs locally via Docker Compose with **7 services**:

| Service | Role | Port |
|---|---|---|
| `zookeeper` | Kafka coordination | 2181 |
| `kafka` | Message broker (4 partitions) | 9092 / 29092 |
| `kafka-init` | Topic creation on startup | — |
| `jobmanager` | Flink job coordinator | 8081 |
| `taskmanager` | Flink execution (4 task slots) | — |
| `influxdb` | Time-series storage | 8086 |
| `kafka-ui` | Kafka topic monitoring | 8080 |

Flink checkpointing is enabled at **60-second intervals**, persisted to a local `/checkpoints` volume for fault tolerance and exactly-once semantics.

---

## How to Run

**Prerequisites:** Docker and Docker Compose installed

```bash
# Clone the repository
git clone https://github.com/fridtjof365/barclays-flink-pipeline.git
cd barclays-flink-pipeline

# Set your Alpha Vantage API key
export ALPHAVANTAGE_API_KEY=your_api_key_here

# Start the full stack (Zookeeper → Kafka → Flink → InfluxDB)
docker-compose up --build

# In a separate terminal, start the market data producer
python transaction_producer_barclays.py

# Monitor in your browser:
# Kafka UI:   http://localhost:8080
# Flink UI:   http://localhost:8081
# InfluxDB:   http://localhost:8086
```

---

## Repository Structure

```
├── flink_processor.py                  # PyFlink stream processor (fraud, P&L, VaR, volatility)
├── transaction_producer_barclays.py    # Kafka producer — live BARC.L market data
├── docker-compose.yml                  # Full 7-service infrastructure definition
├── Dockerfile.flink                    # Custom Flink image with PyFlink + Kafka connector
└── README.md                           # Project documentation
```

---

## Key Engineering Decisions

**Why Flink over Spark Streaming?**
Apache Flink is a true streaming engine with event-time processing and millisecond latency. Spark Streaming uses micro-batching which introduces inherent latency — unacceptable for real-time financial risk use cases. Flink's stateful operators also enable per-instrument session tracking without external state stores.

**Why Kafka as the message bus?**
Kafka decouples the producer (market data ingestion) from the consumer (Flink processor), enabling the pipeline to scale independently. The 4-partition topic allows parallel consumption and horizontal scaling of the Flink taskmanager.

**Why InfluxDB for storage?**
Trading metrics are inherently time-series data. InfluxDB's columnar time-series storage and 720-hour retention policy make it ideal for intraday and multi-day trading analytics without the overhead of a relational database.

**Why stateful processing?**
Real-time VaR and session P&L require memory across events — you cannot compute a rolling 20-price VaR from a single event in isolation. Flink's per-key stateful operators maintain this context efficiently without external caching layers.

---

## What I Would Build Next

- **Watermark-based event-time windows** — replace the current deque-based state with proper Flink `TumblingEventTimeWindows` for more accurate time-windowed aggregations
- **Multi-instrument support** — extend to the full FTSE 100 banking sector (HSBA.L, LLOY.L, NWG.L) using Kafka topic partitioning by instrument
- **Alerting layer** — route `FRAUD_ALERT` events to a separate Kafka topic consumed by a notification service (Slack / email)
- **Grafana dashboard** — connect to InfluxDB for live P&L, VaR, and volatility visualisation
- **Kubernetes deployment** — replace Docker Compose with a Helm chart for production-grade Flink cluster management

---

## Author

**Fridtjof Agbor** — MSc Data Science, University of Leicester
[GitHub](https://github.com/fridtjof365) | [LinkedIn](#)
