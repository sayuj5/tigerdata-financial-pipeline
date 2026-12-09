import os
import time
import psycopg2
from datetime import datetime, timezone
from dotenv import load_dotenv
from psycopg2.extras import execute_values
from twelvedata import TDClient

load_dotenv()
conn = psycopg2.connect(os.getenv("DATABASE_URL"))


def setup_db():
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS crypto_ticks (
            time TIMESTAMPTZ NOT NULL,
            symbol TEXT,
            price DOUBLE PRECISION,
            day_volume NUMERIC
        ) WITH (
            tsdb.hypertable,
            tsdb.segmentby='symbol',
            tsdb.orderby='time DESC'
        );
    """)
    conn.commit()
    cur.close()


class WebsocketPipeline:
    DB_TABLE = "crypto_ticks"
    DB_COLUMNS = ["time", "symbol", "price", "day_volume"]
    MAX_BATCH_SIZE = 10

    def __init__(self, conn):
        self.conn = conn
        self.current_batch = []
        self.insert_counter = 0

    def _insert_values(self, data):
        cur = self.conn.cursor()
        sql = f"INSERT INTO {self.DB_TABLE} ({','.join(self.DB_COLUMNS)}) VALUES %s;"
        execute_values(cur, sql, data)
        self.conn.commit()
        cur.close()

    def _on_event(self, event):
        if event.get("event") == "price":
            ts = datetime.fromtimestamp(event["timestamp"], tz=timezone.utc)
            row = (ts, event["symbol"], event["price"], event.get("day_volume"))
            self.current_batch.append(row)
            print(f"Received {event['symbol']} @ {event['price']} | batch size: {len(self.current_batch)}")
            if len(self.current_batch) >= self.MAX_BATCH_SIZE:
                self._insert_values(self.current_batch)
                self.insert_counter += 1
                print(f"Batch insert #{self.insert_counter} complete")
                self.current_batch = []

    def start(self, symbols):
        td = TDClient(apikey=os.getenv("TWELVE_DATA_API_KEY"))
        ws = td.websocket(on_event=self._on_event)
        ws.subscribe(symbols)
        ws.connect()
        while True:
            ws.heartbeat()
            time.sleep(10)


if __name__ == "__main__":
    setup_db()
    print("Database setup complete")
    WebsocketPipeline(conn).start(["BTC/USD", "ETH/USD"])
