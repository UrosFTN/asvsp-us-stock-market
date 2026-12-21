"""Shared code for the Alpaca producers: WebSocket session, Kafka output, logging.

Flow for one producer:
  connect -> authenticate -> subscribe -> read event batches -> one Kafka message per event.
The producers do not transform data: each Alpaca event is sent to Kafka as it arrived.
"""
import asyncio
import json
import logging
import os
import signal
import sys
from collections import Counter
from datetime import datetime, timezone
from typing import Callable

from confluent_kafka import Producer
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

# Alpaca error codes after which retrying cannot help: wrong keys, too many
# symbols for the plan, or a feed the plan does not include.
FATAL_ERROR_CODES = {402, 405, 409}
# Another client already holds the single connection the free plan allows.
CONNECTION_LIMIT_CODE = 406
CONNECTION_LIMIT_WAIT_SECONDS = 60
MAX_BACKOFF_SECONDS = 60
STATS_INTERVAL_SECONDS = 60


def setup_logging(name: str) -> logging.Logger:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
        stream=sys.stdout,
    )
    return logging.getLogger(name)


def require_env(name: str, log: logging.Logger) -> str:
    """Reads a required environment variable and exits with a clear message if it is missing."""
    value = os.getenv(name, "").strip()
    if not value:
        log.error("Environment variable %s is not set. Add it to .env (see .env.example).", name)
        sys.exit(2)
    return value


def backoff_seconds(attempt: int) -> int:
    """Reconnect delay: 1, 2, 4, 8 ... seconds, capped at MAX_BACKOFF_SECONDS."""
    return min(2 ** max(attempt - 1, 0), MAX_BACKOFF_SECONDS)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class AlpacaStreamError(ConnectionError):
    """An error message sent by Alpaca; the session ends and is retried."""

    def __init__(self, code: int | None, message: str | None) -> None:
        super().__init__(f"Alpaca error {code}: {message}")
        self.code = code


class FatalStreamError(AlpacaStreamError):
    """An Alpaca error that retrying cannot fix."""


class AlpacaKafkaProducer:
    """Keeps one Alpaca WebSocket connection open and forwards its events to Kafka.

    routing maps the Alpaca event type (field "T") to a Kafka topic.
    key_for builds the Kafka message key from an event (the ticker for price events).
    """

    def __init__(
        self,
        name: str,
        url: str,
        subscribe_message: dict,
        routing: dict[str, str],
        key_for: Callable[[dict], str | None],
    ) -> None:
        self.log = setup_logging(name)
        self.url = url
        self.subscribe_message = subscribe_message
        self.routing = routing
        self.key_for = key_for
        self.api_key = require_env("APCA_API_KEY_ID", self.log)
        self.api_secret = require_env("APCA_API_SECRET_KEY", self.log)
        self.kafka = Producer({
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            "client.id": name,
            "linger.ms": 50,             # small batches: fewer requests, still well under 1 s
            "compression.type": "lz4",
        })
        self.stats: Counter[str] = Counter()
        self.stop_event = asyncio.Event()

    # ---------- Kafka output ----------

    def _on_delivery(self, error, message) -> None:
        if error is not None:
            self.stats["kafka_errors"] += 1
            self.log.warning("Kafka delivery failed for topic %s: %s", message.topic(), error)

    def send_event(self, event: dict, received_at: str) -> None:
        """Sends one Alpaca event to the topic for its type. The payload is not changed."""
        topic = self.routing[event["T"]]
        key = self.key_for(event)
        value = json.dumps(event, separators=(",", ":"))
        headers = [("source", b"live"), ("received_at", received_at.encode())]
        while True:
            try:
                self.kafka.produce(
                    topic,
                    key=key.encode() if key else None,
                    value=value.encode(),
                    headers=headers,
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:
                # Local queue is full (e.g. Kafka is restarting): wait for deliveries, then retry.
                self.kafka.poll(0.5)
        self.kafka.poll(0)
        self.stats[topic] += 1

    # ---------- Alpaca protocol ----------

    def handle_batch(self, raw: str | bytes) -> None:
        """Alpaca sends a JSON array; each element is one event or a control message."""
        received_at = utc_now_iso()
        for event in json.loads(raw):
            event_type = event.get("T")
            if event_type in self.routing:
                self.send_event(event, received_at)
            elif event_type == "error":
                self.raise_for_error(event)
            elif event_type == "subscription":
                self.log.info("Active subscription: %s", self.describe_subscription(event))
            elif event_type == "success":
                self.log.info("Alpaca: %s", event.get("msg"))
            else:
                self.stats["ignored"] += 1
                self.log.debug("Ignored message type %r", event_type)

    def raise_for_error(self, event: dict) -> None:
        code, message = event.get("code"), event.get("msg")
        if code in FATAL_ERROR_CODES:
            raise FatalStreamError(code, message)
        raise AlpacaStreamError(code, message)

    @staticmethod
    def describe_subscription(event: dict) -> str:
        parts = []
        for channel, symbols in event.items():
            if channel != "T" and isinstance(symbols, list) and symbols:
                parts.append(f"{channel}={len(symbols)} symbols")
        return ", ".join(parts) or "nothing"

    async def expect_success(self, websocket, expected_msg: str) -> None:
        """Reads control messages until Alpaca confirms the step (connected / authenticated)."""
        while True:
            for event in json.loads(await websocket.recv()):
                if event.get("T") == "error":
                    self.raise_for_error(event)
                if event.get("T") == "success" and event.get("msg") == expected_msg:
                    self.log.info("Alpaca: %s", expected_msg)
                    return

    async def session(self) -> None:
        """One connection: connect, authenticate, subscribe, then forward events until it closes."""
        self.log.info("Connecting to %s", self.url)
        async with connect(self.url, ping_interval=20, ping_timeout=20, max_size=None) as websocket:
            await self.expect_success(websocket, "connected")
            await websocket.send(json.dumps(
                {"action": "auth", "key": self.api_key, "secret": self.api_secret}
            ))
            await self.expect_success(websocket, "authenticated")
            await websocket.send(json.dumps(self.subscribe_message))
            self.attempt = 0  # a working session resets the reconnect backoff
            async for raw in websocket:
                self.handle_batch(raw)
                if self.stop_event.is_set():
                    return

    # ---------- main loop ----------

    async def log_stats(self) -> None:
        while not self.stop_event.is_set():
            await asyncio.sleep(STATS_INTERVAL_SECONDS)
            counts = ", ".join(f"{k}={v}" for k, v in sorted(self.stats.items())) or "no events"
            self.log.info("Last %ss: %s", STATS_INTERVAL_SECONDS, counts)
            self.stats.clear()

    async def run_forever(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self.stop_event.set)
        stats_task = asyncio.create_task(self.log_stats())
        self.attempt = 0
        try:
            while not self.stop_event.is_set():
                session_task = asyncio.create_task(self.session())
                stop_task = asyncio.create_task(self.stop_event.wait())
                done, _ = await asyncio.wait(
                    {session_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
                )
                if stop_task in done:
                    session_task.cancel()
                    break
                stop_task.cancel()
                delay = self.retry_delay(session_task.exception())
                self.log.info("Reconnecting in %s s", delay)
                await asyncio.sleep(delay)
        finally:
            stats_task.cancel()
            self.log.info("Stopping: flushing pending Kafka messages")
            self.kafka.flush(10)

    def retry_delay(self, error: BaseException | None) -> int:
        """Decides how long to wait after a session ended; re-raises fatal errors."""
        if isinstance(error, FatalStreamError):
            self.log.error("%s. Not retrying: check the keys and the plan.", error)
            raise error
        if isinstance(error, AlpacaStreamError) and error.code == CONNECTION_LIMIT_CODE:
            self.log.warning(
                "Connection limit reached (406): another client uses this Alpaca stream "
                "(e.g. the cloud recorder). Stop it, then this producer reconnects."
            )
            return CONNECTION_LIMIT_WAIT_SECONDS
        if isinstance(error, (ConnectionClosed, InvalidStatus, OSError, ConnectionError)):
            self.log.warning("Connection lost: %s", error)
        elif error is not None:
            self.log.exception("Unexpected error in session", exc_info=error)
        else:
            self.log.warning("Connection closed by the server")
        self.attempt += 1
        return backoff_seconds(self.attempt)


def run(producer: AlpacaKafkaProducer) -> None:
    try:
        asyncio.run(producer.run_forever())
    except FatalStreamError:
        sys.exit(1)
