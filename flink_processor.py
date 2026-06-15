"""
Barclays real-time stream processor powered by PyFlink.
"""

import json
from collections import deque
from typing import Optional

from pyflink.common import Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource

KAFKA_BOOTSTRAP = "kafka:29092"
KAFKA_TOPIC = "trades-topic"

NOTIONAL_THRESHOLD = 500000
VOLUME_THRESHOLD = 1000000
PRICE_DEVIATION_THRESHOLD = 0.05

VOLATILITY_WINDOW = 5
VAR_WINDOW = 20
VAR_CONFIDENCE = 0.95


class TradingState:
    def __init__(self):
        self.price_history = deque(maxlen=VAR_WINDOW)
        self.range_history = deque(maxlen=VOLATILITY_WINDOW)
        self.session_sum = 0.0
        self.event_count = 0
        self.reference_price = None


state = {}


def get_state(instrument_id: str) -> TradingState:
    if instrument_id not in state:
        state[instrument_id] = TradingState()
    return state[instrument_id]


def detect_fraud(trade: dict, inst_state: TradingState) -> Optional[dict]:
    alerts = []

    notional = trade.get("notional_value", 0)
    volume = trade.get("volume", 0)
    price = trade.get("close_price", 0)

    if notional > NOTIONAL_THRESHOLD:
        alerts.append(
            f"HIGH_NOTIONAL: {notional:,.2f} exceeds {NOTIONAL_THRESHOLD:,}"
        )

    if volume > VOLUME_THRESHOLD:
        alerts.append(
            f"HIGH_VOLUME: {volume:,} shares exceeds {VOLUME_THRESHOLD:,}"
        )

    if inst_state.event_count > 0:
        session_avg = inst_state.session_sum / inst_state.event_count
        if session_avg > 0:
            deviation = abs(price - session_avg) / session_avg
            if deviation > PRICE_DEVIATION_THRESHOLD:
                alerts.append(
                    f"PRICE_DEVIATION: {deviation:.2%} from session avg {session_avg:.4f}"
                )

    if not alerts:
        return None

    return {
        "type": "FRAUD_ALERT",
        "timestamp": trade.get("timestamp"),
        "instrument_id": trade.get("instrument_id"),
        "alerts": alerts,
        "trade": trade,
    }


def calculate_pnl(trade: dict, inst_state: TradingState) -> dict:
    current_price = trade.get("close_price", 0)
    reference_price = trade.get("reference_price", current_price)
    position_size = trade.get("position_size", 10000)

    if inst_state.reference_price is None:
        inst_state.reference_price = reference_price

    pnl = (current_price - inst_state.reference_price) * position_size
    if inst_state.reference_price > 0:
        pnl_pct = ((current_price - inst_state.reference_price) / inst_state.reference_price) * 100
    else:
        pnl_pct = 0

    return {
        "type": "PNL_UPDATE",
        "timestamp": trade.get("timestamp"),
        "instrument_id": trade.get("instrument_id"),
        "current_price": current_price,
        "reference_price": inst_state.reference_price,
        "position_size": position_size,
        "pnl_value": round(pnl, 2),
        "pnl_percent": round(pnl_pct, 4),
    }


def calculate_volatility(trade: dict, inst_state: TradingState) -> dict:
    high = trade.get("high_price", 0)
    low = trade.get("low_price", 0)
    price_range = high - low

    inst_state.range_history.append(price_range)
    volatility = sum(inst_state.range_history) / len(inst_state.range_history)

    return {
        "type": "VOLATILITY_UPDATE",
        "timestamp": trade.get("timestamp"),
        "instrument_id": trade.get("instrument_id"),
        "current_range": round(price_range, 6),
        "rolling_volatility": round(volatility, 6),
        "window_size": len(inst_state.range_history),
        "window_full": len(inst_state.range_history) >= VOLATILITY_WINDOW,
    }


def calculate_var(trade: dict, inst_state: TradingState) -> dict:
    current_price = trade.get("close_price", 0)
    inst_state.price_history.append(current_price)

    if len(inst_state.price_history) < 2:
        return {
            "type": "VAR_UPDATE",
            "timestamp": trade.get("timestamp"),
            "instrument_id": trade.get("instrument_id"),
            "var_95": None,
            "window_size": len(inst_state.price_history),
            "message": "Insufficient data for VaR calculation",
        }

    prices = list(inst_state.price_history)
    returns = []
    for index in range(1, len(prices)):
        prior_price = prices[index - 1]
        if prior_price > 0:
            returns.append((prices[index] - prior_price) / prior_price)

    if len(returns) < 2:
        return {
            "type": "VAR_UPDATE",
            "timestamp": trade.get("timestamp"),
            "instrument_id": trade.get("instrument_id"),
            "var_95": None,
            "window_size": len(inst_state.price_history),
            "message": "Insufficient returns for VaR calculation",
        }

    sorted_returns = sorted(returns)
    percentile_index = int(len(sorted_returns) * (1 - VAR_CONFIDENCE))
    percentile_index = min(percentile_index, len(sorted_returns) - 1)
    var_95 = sorted_returns[percentile_index]

    position_value = current_price * trade.get("position_size", 10000)
    var_monetary = abs(var_95 * position_value)

    return {
        "type": "VAR_UPDATE",
        "timestamp": trade.get("timestamp"),
        "instrument_id": trade.get("instrument_id"),
        "var_95_pct": round(var_95 * 100, 4),
        "var_95_monetary": round(var_monetary, 2),
        "current_price": current_price,
        "window_size": len(inst_state.price_history),
        "returns_count": len(returns),
        "window_full": len(inst_state.price_history) >= VAR_WINDOW,
    }


def process_trade(trade_json: str) -> str:
    try:
        trade = json.loads(trade_json)
    except json.JSONDecodeError:
        return json.dumps({"error": "Invalid JSON", "raw": trade_json})

    instrument_id = trade.get("instrument_id", "UNKNOWN")
    inst_state = get_state(instrument_id)

    results = {
        "event_id": trade.get("event_id"),
        "timestamp": trade.get("timestamp"),
        "instrument_id": instrument_id,
        "raw_trade": trade,
    }

    fraud_alert = detect_fraud(trade, inst_state)
    if fraud_alert:
        results["fraud_alert"] = fraud_alert

    price = trade.get("close_price", 0)
    inst_state.session_sum += price
    inst_state.event_count += 1

    results["pnl"] = calculate_pnl(trade, inst_state)
    results["volatility"] = calculate_volatility(trade, inst_state)
    results["var"] = calculate_var(trade, inst_state)

    return json.dumps(results)


def main():
    print("=" * 60)
    print("BARCLAYS REAL-TIME STREAM PROCESSOR")
    print("=" * 60)
    print(f"Kafka topic: {KAFKA_TOPIC}")
    print(f"Kafka bootstrap: {KAFKA_BOOTSTRAP}")
    print("=" * 60)

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP)
        .set_topics(KAFKA_TOPIC)
        .set_group_id("barclays-flink-processor")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    trade_stream = env.from_source(
        kafka_source,
        WatermarkStrategy.no_watermarks(),
        "Kafka Trade Source",
    )

    trade_stream.map(process_trade, output_type=Types.STRING()).print()

    print("Starting Flink job...")
    env.execute("Barclays Real-Time Analytics Pipeline")


if __name__ == "__main__":
    main()
