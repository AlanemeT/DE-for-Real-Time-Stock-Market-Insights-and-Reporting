# Real-Time Stock Market Analytics Pipeline

## Overview

This project implements an end-to-end **real-time stock market data
streaming and analytics pipeline** using modern data engineering and
analytics tools.

The pipeline ingests intraday stock market OHLCV (Open, High, Low,
Close, Volume) data from Alpha Vantage via API, streams it through
Apache Kafka, processes it in real-time using Apache Spark Structured
Streaming, and stores enriched analytics-ready data in PostgreSQL for
visualization and reporting.

------------------------------------------------------------------------

## Architecture

**Data Source** - Alpha Vantage Intraday Stock Market API

**Streaming Layer** - Apache Kafka (Message Broker)

**Processing Layer** - Apache Spark Structured Streaming

**Storage Layer** - PostgreSQL (Time-Series Data Store)

**Monitoring Layer** - Prometheus (Metrics Collection) - Grafana
(Visualization & Dashboards)

**Visualization** - Power BI (Business Intelligence Dashboarding)

**Containerization** - Docker & Docker Compose

------------------------------------------------------------------------

## Key Features Implemented

-   Real-time ingestion of stock OHLCV data
-   Kafka-based streaming pipeline
-   Spark Structured Streaming transformations
-   Timestamp normalization and schema enforcement
-   Deduplication using (symbol, date) unique constraint
-   Upsert logic for streaming database writes
-   Returns calculation (Price Change %)
-   Rolling analytics indicators:
    -   Simple Moving Average (SMA)
    -   Rolling Volatility
-   PostgreSQL time-series storage
-   Prometheus system monitoring
-   Grafana performance dashboards
-   Power BI business reporting integration

------------------------------------------------------------------------

## Database Analytics Layer

Rolling indicators implemented:

-   1-period return
-   12-period SMA
-   12-period volatility

Materialized through SQL view:

    CREATE OR REPLACE VIEW stock_features AS
    SELECT
      date,
      symbol,
      open,
      high,
      low,
      close,
      volume,
      (close / LAG(close) OVER (PARTITION BY symbol ORDER BY date) - 1) AS return_1,
      AVG(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 11 PRECEDING AND CURRENT ROW) AS sma_12,
      STDDEV_SAMP(close / LAG(close) OVER (PARTITION BY symbol ORDER BY date) - 1)
        OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 11 PRECEDING AND CURRENT ROW) AS vol_12
    FROM stock_ohlc;

------------------------------------------------------------------------

## Monitoring

Prometheus collects: - Container CPU usage - Container memory usage -
PostgreSQL connections - Transaction commit rate

Grafana visualizes: - Streaming job health - Database load - Resource
utilization - Data ingestion throughput

------------------------------------------------------------------------

## How to Run

### 1. Clone Repository

    git clone <your_repo_url>
    cd Real_time_Stock

### 2. Configure Environment Variables

Create a `.env` file with:

    AV_PROVIDER=native
    ALPHAVANTAGE_API_KEY=your_api_key
    POSTGRES_USER=stock
    POSTGRES_PASSWORD=your_password
    POSTGRES_DB=your_dbname
    KAFKA_TOPIC=stock_ticks

### 3. Start Services

    docker compose up --build

------------------------------------------------------------------------

## Dashboards

-   Kafka UI → http://localhost:8085
-   Grafana → http://localhost:3000
-   Prometheus → http://localhost:9090
-   pgAdmin → http://localhost:5050

------------------------------------------------------------------------

## Use Cases

### Data Analysts

-   Real-time price trend visualization
-   Moving average tracking
-   Volatility monitoring

### Data Scientists

-   Feature engineering for ML models
-   Time-series forecasting
-   Strategy backtesting

### Stakeholders

-   Market trend dashboards
-   Portfolio insights
-   Risk analysis metrics

------------------------------------------------------------------------

## Tech Stack

-   Python
-   Apache Kafka
-   Apache Spark
-   PostgreSQL
-   Docker
-   Prometheus
-   Grafana
-   Power BI

------------------------------------------------------------------------

## Project Outcome

Built a production-style streaming analytics pipeline capable of
ingesting, transforming, storing, and visualizing real-time financial
market data for advanced analytics and decision support.
