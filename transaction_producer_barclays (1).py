"""
Barclays real-time market data producer.
"""

import json
import os
import time
from datetime import datetime

import requests
from kafka import KafkaProducer

API_KEY = os.getenv("ALPHAVANTAGE_API_KEY", "V77U3HV2J37S6LCL")
TICKER = "BARC.L"
BASE_URL = "https://www.alphavantage.co/query"

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = "trades-topic"

POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", "3600"))
POSITION_SIZE = int(os.getenv("POSITION_SIZE", "10000"))


def fetch_quote():
    params = {
        "function": "GLOBAL_QUOTE",
        "symbol": TICKER,
        "apikey": API_KEY,
    }

    try:
        response = requests.get(BASE_URL, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()

        if "Global Quote" not in data:
            if "Note" in data:
                print(f"API limit: {data['Note']}")
                return None
            if "Error Message" in data:
                print(f"API error: {data['Error Message']}")
                return None
            print(f"Unexpected response: {data}")
            return None

        return data["Global Quote"]
    except requests.exceptions.RequestException as exc:
        print(f"Request failed: {exc}")
        return None


def parse_quote(quote: dict) -> dict:
    symbol = quote.get("01. symbol", TICKER)
    open_price = float(quote.get("02. open", 0)) / 100
    high_price = float(quote.get("03. high", 0)) / 100
    low_price = float(quote.get("04. low", 0)) / 100
    close_price = float(quote.get("05. price", 0)) / 100
    volume = int(quote.get("06. volume", 0))
    trading_day = quote.get("07. latest trading day", "")
    previous_close = float(quote.get("08. previous close", 0)) / 100
    change = float(quote.get("09. change", 0)) / 100
    change_pct = quote.get("10. change percent", "0%").replace("%", "")

    notional_value = round(close_price * volume, 2)
    price_range = round(high_price - low_price, 4)
    direction = "BUY" if close_price >= open_price else "SELL"

    return {
        "event_id": f"{symbol}-{int(datetime.now().timestamp() * 1000)}",
        "timestamp": datetime.now().isoformat(),
        "trading_day": trading_day,
        "instrument_id": symbol,
        "open_price": round(open_price, 4),
        "high_price": round(high_price, 4),
        "low_price": round(low_price, 4),
        "close_price": round(close_price, 4),
        "volume": volume,
        "notional_value": notional_value,
        "reference_price": round(previous_close, 4),
        "position_size": POSITION_SIZE,
        "price_range": price_range,
        "price_change": round(change, 4),
        "price_change_pct": round(float(change_pct), 4),
        "direction": direction,
    }


def create_producer():
    max_retries = 20
    for attempt in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                key_serializer=lambda key: key.encode("utf-8") if key else None,
            )
            print(f"Connected to Kafka at {KAFKA_BOOTSTRAP}")
            return producer
        except Exception:
            print(f"Waiting for Kafka... (attempt {attempt + 1}/{max_retries})")
            time.sleep(3)

    raise RuntimeError("Could not connect to Kafka. Is docker-compose running?")


def main():
    print("=" * 65)
    print("BARCLAYS REAL-TIME MARKET DATA PRODUCER")
    print("=" * 65)
    print(f"Ticker:        {TICKER}")
    print(f"Kafka topic:   {KAFKA_TOPIC}")
    print(f"Poll interval: {POLL_INTERVAL} seconds")
    print(f"Position size: {POSITION_SIZE:,} shares")
    print("=" * 65)

    if API_KEY in {"", "YOUR_API_KEY_HERE"}:
        raise RuntimeError(
            "Set ALPHAVANTAGE_API_KEY before starting the producer."
        )

    producer = create_producer()
    events_sent = 0
    errors = 0

    try:
        while True:
            quote = fetch_quote()
            if quote:
                trade_event = parse_quote(quote)
                pnl = (
                    trade_event["close_price"] - trade_event["reference_price"]
                ) * POSITION_SIZE

                producer.send(
                    KAFKA_TOPIC,
                    key=trade_event["instrument_id"],
                    value=trade_event,
                )
                producer.flush()

                events_sent += 1
                print(f"\nEvent #{events_sent} | {trade_event['timestamp'][:19]}")
                print(
                    f"  Price:    {trade_event['close_price']:.4f} ({trade_event['direction']})"
                )
                print(
                    f"  Change:   {trade_event['price_change']:+.4f} ({trade_event['price_change_pct']:+.2f}%)"
                )
                print(f"  Volume:   {trade_event['volume']:,}")
                print(f"  Notional: {trade_event['notional_value']:,.2f}")
                print(f"  P&L:      {pnl:+,.2f}")
                print(f"  Range:    {trade_event['price_range']:.4f}")
            else:
                errors += 1
                print(f"Failed to fetch quote (errors: {errors})")

            print(f"\nNext poll in {POLL_INTERVAL} seconds... (Ctrl+C to stop)")
            time.sleep(POLL_INTERVAL)
    except KeyboardInterrupt:
        print("\nProducer stopped")
        print(f"Total events sent: {events_sent}")
        print(f"Total errors:     {errors}")
        producer.close()


if __name__ == "__main__":
    main()
