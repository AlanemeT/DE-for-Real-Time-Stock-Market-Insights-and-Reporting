import json
import os
import time
from kafka import KafkaProducer

from app.alphavantage import load_alphavantage_from_env

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "stock_ticks")

# Start with ONE symbol to avoid RapidAPI/AV rate limits.
# Later you can expand to more.
SYMBOLS = os.getenv("SYMBOLS", "AAPL").split(",")  # e.g. "AAPL,MSFT"
SYMBOLS = [s.strip().upper() for s in SYMBOLS if s.strip()]

SLEEP_SECONDS = int(os.getenv("PRODUCER_SLEEP_SECONDS", "300"))  # 3 minutes default


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=5,
        linger_ms=50,
    )


def main():
    # Builds your AlphaVantage client from env
    # (your alphavantage.py currently expects ALPHAVANTAGE_API_KEY)
    client = load_alphavantage_from_env()
    producer = build_producer()

    print(f"[PRODUCER] Producing to topic={TOPIC} bootstrap={BOOTSTRAP}", flush=True)
    print(f"[PRODUCER] Symbols={SYMBOLS} sleep={SLEEP_SECONDS}s", flush=True)

    while True:
        for symbol in SYMBOLS:
            try:
                event = client.fetch_latest_ohlc_event(symbol)

                # IMPORTANT: spark consumer expects these keys:
                # date, open, high, low, close, symbol
                producer.send(TOPIC, value=event)
                print(
                    f"[PRODUCER] sent symbol={event['symbol']} close={event.get('close')} date={event.get('date')}",
                    flush=True,
                )

            except Exception as e:
                msg = str(e)

                # Backoff on rate-limit errors
                if "429" in msg or "rate limit" in msg.lower():
                    backoff = int(os.getenv("RATE_LIMIT_BACKOFF_SECONDS", "300"))  # 5 minutes
                    print(f"[PRODUCER] rate limit hit for {symbol}. Backing off {backoff}s. Error: {msg}", flush=True)
                    time.sleep(backoff)
                else:
                    print(f"[PRODUCER] error for {symbol}: {msg}", flush=True)

        producer.flush()
        time.sleep(SLEEP_SECONDS)


if __name__ == "__main__":
    main()