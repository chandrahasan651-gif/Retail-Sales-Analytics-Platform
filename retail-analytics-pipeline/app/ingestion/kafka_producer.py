"""
Kafka POS Event Producer.

Simulates real-time POS transaction events being streamed
to a Kafka topic. Each message is a JSON-serialised transaction.

Run:
    python -m app.ingestion.kafka_producer --topic pos-transactions --rate 50
    python -m app.ingestion.kafka_producer --replay data/sample/transactions.csv
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, date
from pathlib import Path

import pandas as pd

from app.utils.logger import get_logger

logger = get_logger(__name__)

DEFAULT_TOPIC      = "pos-transactions"
DEFAULT_BOOTSTRAP  = "localhost:9092"


def _serialise(record: dict) -> bytes:
    """Serialise a record dict to UTF-8 JSON bytes."""
    def _convert(obj):
        if isinstance(obj, (datetime, date)):
            return obj.isoformat()
        raise TypeError(f"Not serialisable: {type(obj)}")
    return json.dumps(record, default=_convert).encode("utf-8")


class POSKafkaProducer:
    """
    Produces POS transaction events to a Kafka topic.

    Falls back to a dry-run console logger if kafka-python is not installed,
    so the pipeline works in dev without a running Kafka cluster.
    """

    def __init__(self, bootstrap_servers: str = DEFAULT_BOOTSTRAP, topic: str = DEFAULT_TOPIC):
        self.topic = topic
        self._producer = None
        self._dry_run  = False
        self._init_producer(bootstrap_servers)

    def _init_producer(self, bootstrap_servers: str) -> None:
        try:
            from kafka import KafkaProducer
            self._producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: v,
                acks="all",
                retries=3,
                max_block_ms=5_000,
            )
            logger.info("kafka_producer_connected", servers=bootstrap_servers, topic=self.topic)
        except ImportError:
            logger.warning("kafka_not_installed", msg="pip install kafka-python — using dry-run mode")
            self._dry_run = True
        except Exception as exc:
            logger.warning("kafka_connection_failed", error=str(exc), msg="Falling back to dry-run")
            self._dry_run = True

    def send(self, record: dict) -> None:
        """Send a single transaction record to the Kafka topic."""
        payload = _serialise(record)
        if self._dry_run:
            logger.debug("dry_run_message", topic=self.topic, size=len(payload))
            return
        self._producer.send(self.topic, value=payload, key=record.get("store_id", "").encode())

    def replay_csv(self, csv_path: str, rate_per_second: int = 100) -> int:
        """
        Replay historical transactions from a CSV file to Kafka.

        Args:
            csv_path:        Path to transactions CSV
            rate_per_second: Messages per second (throttled with sleep)

        Returns:
            Total messages sent
        """
        df = pd.read_csv(csv_path)
        total  = 0
        delay  = 1.0 / rate_per_second

        logger.info("replay_started", file=csv_path, rows=len(df), rate=rate_per_second)

        for _, row in df.iterrows():
            self.send(row.to_dict())
            total += 1
            if total % 1000 == 0:
                logger.info("replay_progress", sent=total, total=len(df))
            time.sleep(delay)

        if not self._dry_run and self._producer:
            self._producer.flush()

        logger.info("replay_complete", total_sent=total)
        return total

    def produce_live(self, rate_per_second: int = 50) -> None:
        """
        Produce synthetic live transactions continuously.
        Runs until interrupted (Ctrl+C).
        """
        from app.ingestion.data_generator import generate_transactions
        import itertools

        logger.info("live_producer_started", rate=rate_per_second, topic=self.topic)
        txns, _, _ = generate_transactions(n_stores=5, n_days=1)
        records    = txns.to_dict(orient="records")
        delay      = 1.0 / rate_per_second
        count      = 0

        try:
            for record in itertools.cycle(records):
                record["timestamp"] = datetime.utcnow().isoformat()
                self.send(record)
                count += 1
                if count % 500 == 0:
                    logger.info("live_producer_heartbeat", sent=count)
                time.sleep(delay)
        except KeyboardInterrupt:
            logger.info("live_producer_stopped", total_sent=count)
        finally:
            if not self._dry_run and self._producer:
                self._producer.flush()
                self._producer.close()

    def close(self) -> None:
        if self._producer:
            self._producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kafka POS event producer")
    parser.add_argument("--topic",     default=DEFAULT_TOPIC)
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--rate",      type=int, default=50)
    parser.add_argument("--replay",    default=None, help="Path to CSV for replay mode")
    args = parser.parse_args()

    producer = POSKafkaProducer(bootstrap_servers=args.bootstrap, topic=args.topic)

    if args.replay:
        producer.replay_csv(args.replay, rate_per_second=args.rate)
    else:
        producer.produce_live(rate_per_second=args.rate)

    producer.close()
