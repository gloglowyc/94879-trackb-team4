"""
features/featurizer.py

Kafka consumer/producer that turns raw Coinbase ticker messages (ticks.raw)
into a small set of predictive features (ticks.features).

Kept deliberately small: parse -> compute_features() -> produce. The pure
functions at the top have no Kafka dependency, so scripts/replay.py can
import them directly and guarantee replay == live processing.
"""
import argparse
import csv
import json
import os
import time
from collections import deque
from datetime import datetime, timedelta, timezone

import pandas as pd

WINDOW_SIZE_SECONDS = 60
FEATURE_COLUMNS = [
    "midprice_returns",
    "spread_normalized",
    "order_book_imbalance",
    "trade_intensity",
]


def parse_ticker_message(raw_value):
    """Extract the fields we need from one Coinbase ticker JSON message."""
    try:
        data = json.loads(raw_value)
        for event in data.get("events", []):
            if event.get("type") in ("update", "snapshot") and "tickers" in event:
                t = event["tickers"][0]
                return {
                    "timestamp": data.get("timestamp"),
                    "price": float(t.get("price", 0)),
                    "best_bid": float(t.get("best_bid", 0)),
                    "best_ask": float(t.get("best_ask", 0)),
                    "best_bid_quantity": float(t.get("best_bid_quantity", 0)),
                    "best_ask_quantity": float(t.get("best_ask_quantity", 0)),
                }
    except (json.JSONDecodeError, KeyError, IndexError, TypeError):
        return None
    return None


def compute_features(tick, previous_midprice=None):
    """Turn one parsed tick into a feature row (no windowing yet)."""
    if tick is None:
        return None
    midprice = (tick["best_bid"] + tick["best_ask"]) / 2
    if previous_midprice and previous_midprice > 0:
        midprice_returns = (midprice - previous_midprice) / previous_midprice
    else:
        midprice_returns = 0.0

    spread = tick["best_ask"] - tick["best_bid"]
    spread_normalized = spread / midprice if midprice > 0 else 0.0

    total_qty = tick["best_bid_quantity"] + tick["best_ask_quantity"]
    imbalance = (
        (tick["best_bid_quantity"] - tick["best_ask_quantity"]) / total_qty
        if total_qty > 0
        else 0.0
    )

    return {
        "timestamp": tick["timestamp"],
        "price": tick["price"],
        "midprice": midprice,
        "midprice_returns": midprice_returns,
        "spread_normalized": spread_normalized,
        "order_book_imbalance": imbalance,
    }


def parse_timestamp(ts_str):
    if ts_str.endswith("Z"):
        ts_str = ts_str[:-1] + "+00:00"
    ts = datetime.fromisoformat(ts_str)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts


class TradeIntensityWindow:
    """Rolling count of ticks in the last WINDOW_SIZE_SECONDS. Shared by
    the live consumer and replay so both compute trade_intensity the same way."""

    def __init__(self, window_seconds=WINDOW_SIZE_SECONDS):
        self._timestamps = deque()
        self._delta = timedelta(seconds=window_seconds)

    def update(self, current_ts):
        window_start = current_ts - self._delta
        while self._timestamps and self._timestamps[0] < window_start:
            self._timestamps.popleft()
        self._timestamps.append(current_ts)
        return len(self._timestamps)


def run_featurizer(broker, topic_in, topic_out, max_messages=None,
                    parquet_path="data/processed/features.parquet", flush_every=25,
                    parquet_mode="rewrite", metrics_csv=None):
    """Live mode: consume ticks.raw, produce ticks.features, and periodically
    persist the same rows to Parquet (used by training + drift report).

    [Track B / B1 additions -- original behaviour is parquet_mode="rewrite"]
      parquet_mode="rewrite": ORIGINAL. Each flush re-reads the whole Parquet file,
                              concatenates the new rows and rewrites the file.
      parquet_mode="parts":   B1 CHANGE. Each flush writes only the new rows to a new
                              part file in <parquet_path stem>_parts/ (O(batch) cost).
      parquet_mode="off":     DIAGNOSTIC ONLY. No persistence; used to test whether
                              persistence is the bottleneck. Not for deployment.
      metrics_csv:            optional per-flush timing breakdown (instrumentation).
    """
    from quixstreams import Application

    app = Application(
        broker_address=broker,
        consumer_group="featurizer_group",
        auto_offset_reset="earliest",
    )
    producer = app.get_producer()
    window = TradeIntensityWindow()
    previous_midprice = None
    processed = 0
    buffer = []
    os.makedirs(os.path.dirname(parquet_path), exist_ok=True)

    sink = _make_sink(parquet_mode, parquet_path)
    rows_persisted = sink.initial_rows()
    metrics = _Metrics(metrics_csv)

    with app.get_consumer() as consumer:
        consumer.subscribe([topic_in])
        print(f"[featurizer] listening on {topic_in} -> {topic_out} (parquet_mode={parquet_mode})")
        while True:
            t0 = time.perf_counter()
            msg = consumer.poll(1.0)
            metrics.poll += time.perf_counter() - t0
            if msg is None:
                continue
            if msg.error() is not None:
                print(f"[featurizer] consumer error: {msg.error()}")
                continue
            metrics.raw_msgs += 1

            t0 = time.perf_counter()
            tick = parse_ticker_message(msg.value())
            if tick is None or not tick.get("timestamp"):
                # This message was intentionally inspected and skipped. Store its
                # offset so Kafka can still report meaningful consumer-group lag.
                consumer.store_offsets(msg)
                metrics.compute += time.perf_counter() - t0
                continue

            features = compute_features(tick, previous_midprice)
            if features is None:
                continue
            features["trade_intensity"] = window.update(parse_timestamp(tick["timestamp"]))
            previous_midprice = features["midprice"]
            t1 = time.perf_counter()
            metrics.compute += t1 - t0

            producer.produce(topic=topic_out, key="BTC-USD", value=json.dumps(features))
            t2 = time.perf_counter()
            metrics.produce += t2 - t1
            buffer.append(features)
            processed += 1

            if len(buffer) >= flush_every:
                n = len(buffer)
                tf = time.perf_counter()
                sink.write(buffer)
                flush_s = time.perf_counter() - tf
                rows_persisted += n
                metrics.record_flush(processed, rows_persisted, n, flush_s)
                print(f"[featurizer] produced {processed} feature rows (flushed {n} to parquet)")
                buffer = []

            # get_consumer() does not automatically store consumed offsets.
            # Store only after this message has been handled successfully; the
            # consumer's normal auto-commit interval then publishes group progress.
            consumer.store_offsets(msg)

            if max_messages and processed >= max_messages:
                if buffer:
                    sink.write(buffer)
                print(f"[featurizer] reached max_messages={max_messages}, exiting")
                break
    metrics.close()


def _append_parquet(rows, path):
    """ORIGINAL persistence: read the whole file, append, rewrite the whole file."""
    new_df = pd.DataFrame(rows)
    if os.path.exists(path):
        existing = pd.read_parquet(path)
        new_df = pd.concat([existing, new_df], ignore_index=True)
    new_df.to_parquet(path, engine="pyarrow", index=False)


class _RewriteSink:
    def __init__(self, path):
        self.path = path

    def initial_rows(self):
        return len(pd.read_parquet(self.path)) if os.path.exists(self.path) else 0

    def write(self, rows):
        _append_parquet(rows, self.path)


class _PartsSink:
    """B1 change: write each batch to its own small Parquet file. Cost per flush
    depends only on the batch size, not on how much has been written before.
    Readers load the directory: pd.read_parquet("data/processed/features_parts")."""

    def __init__(self, path):
        self.dir = os.path.splitext(path)[0] + "_parts"
        os.makedirs(self.dir, exist_ok=True)
        self.seq = len([f for f in os.listdir(self.dir) if f.endswith(".parquet")])

    def initial_rows(self):
        return 0

    def write(self, rows):
        fname = os.path.join(self.dir, f"part-{self.seq:07d}.parquet")
        pd.DataFrame(rows).to_parquet(fname, engine="pyarrow", index=False)
        self.seq += 1


class _NoSink:
    def initial_rows(self):
        return 0

    def write(self, rows):
        pass


def _make_sink(mode, path):
    if mode == "rewrite":
        return _RewriteSink(path)
    if mode == "parts":
        return _PartsSink(path)
    if mode == "off":
        return _NoSink()
    raise ValueError(f"unknown parquet_mode {mode!r}")


class _Metrics:
    """Per-flush timing breakdown, written to CSV (instrumentation only)."""

    FIELDS = ["wall_time", "feature_rows", "raw_msgs", "rows_persisted", "batch_rows",
              "flush_ms", "poll_ms", "compute_ms", "produce_ms", "interval_ms"]

    def __init__(self, path):
        self.poll = self.compute = self.produce = 0.0
        self.raw_msgs = 0
        self._last = time.perf_counter()
        self._f = None
        if path:
            os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
            self._f = open(path, "w", newline="")
            self._w = csv.writer(self._f)
            self._w.writerow(self.FIELDS)

    def record_flush(self, feature_rows, rows_persisted, batch_rows, flush_s):
        now = time.perf_counter()
        if self._f:
            self._w.writerow([f"{time.time():.3f}", feature_rows, self.raw_msgs, rows_persisted,
                              batch_rows, f"{flush_s*1000:.2f}", f"{self.poll*1000:.2f}",
                              f"{self.compute*1000:.2f}", f"{self.produce*1000:.2f}",
                              f"{(now - self._last)*1000:.2f}"])
            self._f.flush()
        self.poll = self.compute = self.produce = 0.0
        self._last = now

    def close(self):
        if self._f:
            self._f.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kafka consumer that computes features")
    parser.add_argument("--broker", default=os.environ.get("KAFKA_BROKER", "localhost:9092"))
    parser.add_argument("--topic_in", default="ticks.raw")
    parser.add_argument("--topic_out", default="ticks.features")
    parser.add_argument("--max_messages", type=int, default=None,
                         help="Optional: exit after N messages (handy for smoke tests / grading)")
    parser.add_argument("--parquet_mode", choices=["rewrite", "parts", "off"], default="rewrite",
                         help="rewrite = original behaviour; parts = B1 change; off = diagnostic only")
    parser.add_argument("--metrics_csv", default=None,
                         help="Optional: write per-flush timing breakdown to this CSV")
    args = parser.parse_args()
    try:
        run_featurizer(args.broker, args.topic_in, args.topic_out, args.max_messages,
                       parquet_mode=args.parquet_mode, metrics_csv=args.metrics_csv)
    except KeyboardInterrupt:
        print("[featurizer] stopped")
