# Real-Time Crypto Streaming Data Platform & Short-Term Volatility Spike Detection

[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Redpanda](https://img.shields.io/badge/Broker-Redpanda%20v24.2-E2401B)](https://redpanda.com/)
[![PostgreSQL 16](https://img.shields.io/badge/Serving%20Store-PostgreSQL%2016-336791?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![MinIO](https://img.shields.io/badge/Data%20Lake-MinIO%20Parquet-C72E49)](https://min.io/)
[![FastAPI](https://img.shields.io/badge/API%20%26%20WS-FastAPI-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An **event-driven real-time streaming data platform** for acquiring, validating, aggregating, storing, reconciling, and monitoring cryptocurrency spot transactions (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`) with an embedded **5-minute future volatility spike early-warning ML module**.

> **Academic Title:** *Pengembangan Platform Event-Driven Streaming untuk Pengolahan Data Transaksi Kripto Real-Time dan Deteksi Lonjakan Volatilitas*  
> **Engineering Focus:** Primarily **Data Engineering** (event-driven broker streaming, event-time windowing & watermarking, dual-path Bronze Parquet + idempotent PostgreSQL serving store, DLQ isolation, batch reconciliation, and Prometheus/Grafana observability), paired with a lightweight **causal ML analytics module**.

---

## Key Engineering Highlights

- **Dual-Mode Ingestion:** Live TLS WebSocket (`wss://data-stream.binance.vision/stream`, zero API keys required) with exponential backoff + jitter + heartbeat stall detection, plus controlled **MinIO Parquet Replay** (`1x`, `10x`, `50x` burst) through the exact same Redpanda broker path.
- **At-Least-Once Delivery + Idempotent Writes:** Partitioned Redpanda topics (`key = symbol`, 6 partitions), strict separation between schema/payload errors (routed to `crypto.trades.dlq.v1`) and transient DB outages (retry with exponential backoff), and `INSERT ... ON CONFLICT` upserts achieving **0.00% observed duplicate rate**.
- **Event-Time Processing:** 1-minute UTC tumbling windows with a **5-second grace period** watermark; out-of-order events within grace are ordered by `event_time_ms`, while late arrivals past the watermark are explicitly persisted in `late_events`.
- **Dual-Path Storage:** Buffered Hive-partitioned Snappy Parquet (`bronze/trades/date=.../symbol=.../hour=...`) in **MinIO** for audit/replay, alongside **PostgreSQL 16** serving tables (`raw_trade_index`, `minute_bars`, `stream_metrics`, `data_quality_results`, `late_events`, `pipeline_incidents`).
- **Single-Contract Causal ML:** 21 causal microstructure features (`de_vol_v1.0.0`) shared between offline training and online 1-minute micro-batch inference, verified to numerical parity (`rtol=1e-8`, `atol=1e-10`) with strict chronological split (`60/20/20`) and 5-minute purge gap.
- **Full-Stack Observability & UI:** Real-time **FastAPI + WebSocket (`/ws`)** monitoring dashboard (with CSP & security headers) + **Prometheus** histograms (`p50`/`p95`/`p99`) + provisioned **Grafana** observability dashboard.

---

## System Architecture

```text
Binance Spot WebSocket (wss://data-stream.binance.vision/stream) / MinIO Replay (1x, 10x, 50x)
        │
        ▼
[Python TradeStreamProducer] ──(schema error)──► [Redpanda: crypto.trades.dlq.v1]
        │  (partition key = symbol, acks=all, backoff + jitter)
        ▼
[Redpanda: crypto.trades.raw.v1 (6 partitions)]
        ├──► [CryptoStreamConsumer Group (1..3 workers)]
        │       ├──► [MinIO Bronze Lake: crypto-lake/bronze/trades/date=.../symbol=.../hour=...]
        │       ├──► [Event-Time Tumbling Window 1m UTC + 5s Grace] ──► [PostgreSQL: late_events]
        │       ├──► [Data Quality Validator + LightGBM 5m Spike Inference]
        │       └──► [PostgreSQL Serving Store (ON CONFLICT Idempotent Upserts)]
        ├──► [Downstream Topics: crypto.bars.1m.v1 | crypto.metrics.1m.v1 | crypto.alerts.v1]
        ├──► [Prometheus (:9090) & Grafana (:3000)]
        ├──► [Apache Airflow Daily Reconciliation DAG (00:15 UTC) vs Binance REST]
        └──► [FastAPI + WebSocket (/ws) Dashboard (:8000)]
```

### Live Interface & Observability Previews

| Real-Time Monitoring Dashboard (FastAPI + WebSocket) | Pipeline Observability (Prometheus + Grafana) |
| :---: | :---: |
| ![Web Dashboard](results/figures/fig03_web_dashboard.png) | ![Grafana Observability](results/figures/fig04_grafana_observability.png) |

---

## Verified Benchmark & Evaluation Results

### 1. Historical Data Audit (180 Days, Binance Spot REST `klines`)
- `BTCUSDT`, `ETHUSDT`, `SOLUSDT`: **259,200 / 259,200** 1-minute UTC bars per symbol (**100.0000%** completeness, **0** duplicates, **0** OHLC anomalies, **0** negative volumes).

### 2. Data Engineering Benchmarks (Docker Live: Redpanda + PostgreSQL + MinIO)
| Scenario | Valid Events | DLQ / Dup | Completeness | Throughput | E2E p50 / p95 (ms) | Notes |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **A** (`1 consumer`, Replay `1x`) | `240` | `0 / 0` | `100.00%` | `10.36 eps` | `430.5 / 1,032.3` | Low-latency baseline (`db p50 = 28.50 ms`) |
| **B** (`1 consumer`, Replay `10x`) | `1,200` | `0 / 0` | `100.00%` | `66.59 eps` | `699.0 / 1,197.0` | Stable under 10x burst (`db p50 = 341.88 ms`) |
| **C** (`2 consumers`, Replay `10x`) | `1,800` | `0 / 0` | `100.00%` | `74.13 eps` | `1,485.5 / 3,241.3` | +11.3% throughput (`db p50 = 480.05 ms`) |
| **D** (`3 consumers`, Replay `50x`) | `3,600` | `9 / 0` | `100.00%` | `114.65 eps` | `5,924.0 / 15,185.1` | 6 producer + 3 consumer DLQ events isolated |
| **E** (*Consumer Restart*) | `1,200` | `0 / 0` | `100.00%` | — | Recovery `7.035 s` | `500 + 700` events recovered with zero duplicates |
| **F** (*PostgreSQL Down 12s*) | `900` | `0 / 0` | `100.00%` | — | Total `23.282 s` | `4` backoff retries, `0` events lost to DLQ |

- **Controlled Scalability (`3,600` events, `N=3` repeats):** Up to **170.86 eps** (`50x`, `1 consumer`); adding consumers on `50x` reduces `p95` latency from `2,019 ms` to `1,004 ms` (`-50.3%`).
- **Live Binance WebSocket:** `60/60` real `@aggTrade` events persisted end-to-end into PostgreSQL and MinIO (`538` Hive-partitioned Parquet objects).
- **Streaming Reconciliation:** `100.00%` match rate across `360` streaming bars vs Binance REST (`120` bars/symbol); `6` intentionally deleted bars were accurately detected, backfilled, and confirmed idempotent on re-run.

### 3. Supporting ML Module: 5-Minute Future Volatility Spike (`BTCUSDT`)
Chronological split `60% / 20% / 20%` (`Train = 155,499`, `Val = 51,833`, `Test = 51,824`), `PURGE_GAP = 5` min, threshold $Q_{0.95}^{\text{train}}$ fitted strictly on train, cutoff optimized for F1 on validation:

| Model | PR-AUC | ROC-AUC | F1 | POD (Recall) | FAR | CSI | Brier Score |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `Persistence_Rule` | `0.5550` | `0.8490` | `0.5440` | `0.5487` | `0.4606` | `0.3736` | `0.0912` |
| `Logistic_Regression_L2` | **`0.6534`** | `0.8833` | **`0.6074`** | **`0.6086`** | **`0.3938`** | **`0.4362`** | `0.0787` |
| `LightGBM_Classifier` | `0.6519` | **`0.8878`** | `0.5958` | `0.6018` | `0.4101` | `0.4243` | **`0.0781`** |

- Both ML models significantly outperform `Persistence_Rule` ($\Delta\text{PR-AUC} = +0.0970$, 95% Moving Block Bootstrap CI `[+0.0841, +0.1111]`).
- `Logistic_Regression_L2` and `LightGBM_Classifier` are statistically tied on PR-AUC (`95% CI [-0.0084, +0.0093]` includes 0); LightGBM achieves the best ROC-AUC and probability calibration (Brier Score).
- **Random-Label Sanity Check:** `val PR-AUC = 0.0430` (vs base rate `0.0296`), `ROC-AUC = 0.4805` — no indication of target leakage.

---

## Quickstart

### Prerequisites
- Python **3.11+** (tested on **3.12.5**)
- Docker & Docker Compose (minimum 4 GB RAM allocated to Docker)

### 1. Clone & Configure Environment
```bash
git clone https://github.com/desmanveliushalawa/crypto-event-driven-volatility-platform.git
cd crypto-event-driven-volatility-platform
cp .env.example .env
python -m venv .venv
# Linux/macOS: source .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

> **Security Note:** Default credentials in `.env.example` are strictly for local development. Always change passwords and secret keys before any non-local deployment (see [SECURITY.md](SECURITY.md)).

### 2. Start Core Infrastructure
```bash
docker compose up -d postgres redpanda minio prometheus grafana
```
Service ports: PostgreSQL `5433` | Redpanda `19092` | MinIO API `19000` & Console `19001` | Prometheus `9090` | Grafana `3000`.

### 3. Run Pipeline & Dashboard
```bash
# Option A: Deterministic replay from MinIO (works offline)
python -m src.streaming.run_pipeline --mode replay --speed 10 --consumers 1 --max-events 1200

# Option B: Live Binance Spot WebSocket stream
python -m src.streaming.run_pipeline --mode live --consumers 1 --max-events 0

# Start FastAPI + WebSocket Dashboard (http://127.0.0.1:8000)
python -m uvicorn web.app:app --host 127.0.0.1 --port 8000
```

### 4. Historical Ingestion, ML Training, & Test Suite
```bash
python -m src.data.fetch_binance_klines --days 180
python -m src.data.audit_klines
python -m src.ml.train_volatility_spike
python -m pytest -v --cov=src --cov=web --cov-report=term-missing
```

---

## API & WebSocket Reference

| Endpoint | Method / Protocol | Description | Example |
| :--- | :---: | :--- | :--- |
| `/` | `GET` | Interactive real-time monitoring dashboard (HTML + Chart.js) | `http://127.0.0.1:8000/` |
| `/health` | `GET` | Liveness & PostgreSQL connectivity check (`200` / `503`) | `{"status":"healthy","database_connected":true,"minute_bars_count":360}` |
| `/api/snapshot` | `GET` | Latest bar, ML spike probability, DQ SLA, incidents, and history (`limit`: `1..500`) | `/api/snapshot?symbol=BTCUSDT&limit=30` |
| `/ws` | `WebSocket` | Pushes JSON snapshots every 2s; send `"BTCUSDT"`, `"ETHUSDT"`, or `"SOLUSDT"` to switch symbol | `ws://127.0.0.1:8000/ws` |

---

## Project Structure

```text
├── .github/workflows/ci.yml        # GitHub Actions CI (Ruff lint + Pytest + 85% coverage gate)
├── dags/reconcile_binance_daily.py # Apache Airflow daily reconciliation DAG (00:15 UTC)
├── docs/                           # Technical specification, data contract, dictionary, model card
├── infra/                          # PostgreSQL init, Prometheus scrape config, Grafana dashboards
├── paper/                          # Full academic report (LaTeX & PDF)
├── results/                        # Audit summaries, benchmark JSONs, ML model artifact, figures
├── src/
│   ├── config.py                   # Centralized environment-driven configuration
│   ├── data/                       # Binance REST ingestion & DuckDB/Pandas data audit
│   ├── database/                   # SQLAlchemy models & idempotent ON CONFLICT upserts
│   ├── experiments/                # Reproducible DE benchmarks & ML bootstrap diagnostics
│   ├── features/                   # Single-contract causal microstructure features (de_vol_v1.0.0)
│   ├── ml/                         # Target generation & LightGBM/LogReg training pipeline
│   ├── observability/              # Prometheus counters, gauges, & latency histograms
│   ├── quality/                    # Pydantic trade schema & OHLCV/SLA data quality validator
│   ├── reconciliation/             # Daily streaming vs Binance REST reconciliation & backfill
│   ├── storage/                    # MinIO buffered Hive-partitioned Parquet writer & reader
│   └── streaming/                  # Redpanda admin, producer, event-time aggregator, & consumer
├── tests/test_pipeline.py          # Automated unit, contract, parity, anti-leakage, & API tests
├── web/                            # FastAPI REST/WebSocket server & dashboard UI
├── docker-compose.yml              # Pinned-version local stack (Postgres, Redpanda, MinIO, Prom, Grafana, Airflow)
├── pyproject.toml                  # Project metadata, Pytest, Coverage, & Ruff configuration
└── requirements.txt                # Python dependencies
```

---

## Troubleshooting & Limitations

- **Dashboard shows "Warm-up" for ML score:** The 21 causal microstructure features require at least `35` finalized 1-minute bars (`MINIMUM_HISTORY_BARS = 35`) for `BTCUSDT` before emitting ML probabilities.
- **PostgreSQL / Redpanda port conflicts:** Ensure local ports `5433`, `19092`, `19000`, `9090`, `3000`, and `8000` are free before running `docker compose up -d`.
- **Known Limitations:** Evaluated on a single-host Docker environment with 3 symbols (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`) and thousands of replay events (not multi-node / millions of events); Airflow DAG is provisioned and unit-tested, while continuous Airflow scheduler operation is optional (`docker compose up -d airflow`).

---

## Documentation & Authors

- [Technical Specification](docs/specification.md) | [Architecture](docs/architecture.md) | [Data Contract](docs/data_contract.md) | [Data Dictionary](docs/data_dictionary.md) | [Model Card](docs/model_card.md) | [Security Policy](SECURITY.md) | [Contributing](CONTRIBUTING.md)
- **Authors (Data Science, Institut Teknologi Sumatera — 2026):** Desman Velius Halawa, Vania Claresta, Zahra Putri Salsabilla.
- **License:** Released under the [MIT License](LICENSE).
