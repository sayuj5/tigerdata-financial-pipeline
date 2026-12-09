# Real-Time Financial Data Pipeline for Tiger Cloud

A Python pipeline that streams live cryptocurrency prices from the [Twelve Data](https://twelvedata.com) websocket API and batch-inserts them into a TimescaleDB hypertable on [Tiger Cloud](https://www.tigerdata.com).

Built for **Global Hack Week: Open Source Week** (MLH).

## How It Works

```
Twelve Data WebSocket  -->  Python (batching in memory)  -->  Tiger Cloud (TimescaleDB hypertable)
```

1. Connects to the Twelve Data websocket and subscribes to crypto symbols.
2. Each `price` event is converted into a row: `(time, symbol, price, day_volume)`.
3. Rows are collected in memory and inserted in batches of 10 using `execute_values`, which is much more efficient than row-by-row inserts.
4. Data is stored in a hypertable named `crypto_ticks`, automatically partitioned by time.

## Tech Stack

- Python 3
- Tiger Cloud (TimescaleDB / PostgreSQL)
- Twelve Data API (websocket)
- psycopg2, python-dotenv, twelvedata

## Database Schema

```sql
CREATE TABLE crypto_ticks (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT,
    price DOUBLE PRECISION,
    day_volume NUMERIC
) WITH (
    tsdb.hypertable,
    tsdb.segmentby = 'symbol',
    tsdb.orderby = 'time DESC'
);
```

The script creates this table automatically on first run.

## Prerequisites

- A [Tiger Cloud](https://console.cloud.tigerdata.com) service
- A free [Twelve Data](https://twelvedata.com) account and API key
- Python 3.9+

## Setup

1. **Clone the repository**
   ```bash
   git clone https://github.com/sayuj5/tigerdata-financial-pipeline.git
   cd tigerdata-financial-pipeline
   ```

2. **Install dependencies**
   ```bash
   pip install twelvedata websocket-client psycopg2-binary python-dotenv
   ```

3. **Create a `.env` file** in the project root:
   ```
   DATABASE_URL=postgresql://tsdbadmin:<PASSWORD>@<HOST>:<PORT>/tsdb?sslmode=require
   TWELVE_DATA_API_KEY=<YOUR_TWELVE_DATA_API_KEY>
   ```
   Find the host and port in the Tiger Cloud console under **Connect**. If your password contains special characters, URL-encode them.

   > Never commit `.env`. It is listed in `.gitignore`.

4. **Run the pipeline**
   ```bash
   python3 pipeline.py
   ```

## Example Output

```
Database setup complete
Received BTC/USD @ 47535.43 | batch size: 1
...
Received BTC/USD @ 47546.05 | batch size: 10
Batch insert #1 complete
```

Stop the pipeline with `Ctrl+C`. Any partial batch (fewer than 10 rows) is not saved.

## Verify the Data

Run this in the Tiger Cloud SQL editor:

```sql
SELECT symbol, count(*) AS row_count, min(time), max(time)
FROM crypto_ticks
GROUP BY symbol;

SELECT * FROM crypto_ticks ORDER BY time DESC LIMIT 10;
```

## Notes

- The Twelve Data free plan may stream only some symbols and does not provide volume for crypto, so `day_volume` can be `NULL`.
- You can change the symbols in `pipeline.py` (`["BTC/USD", "ETH/USD"]`) and the batch size via `MAX_BATCH_SIZE`.

## Possible Next Steps

- Create a continuous aggregate for OHLCV candlesticks (for example, 1-minute or 1-day candles).
- Visualize the candles in Grafana.
- Add reconnect and error handling for long-running use.

## Acknowledgements

- [Tiger Data tutorial: Ingest real-time financial data](https://www.tigerdata.com/docs)
- [Major League Hacking](https://www.mlh.com) for Global Hack Week
