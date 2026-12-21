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
import time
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
# How often the Kafka watchdog looks for progress.
KAFKA_CHECK_SECONDS = 5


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


class KafkaStalledError(RuntimeError):
    """Messages are waiting, but Kafka has confirmed none of them for too long."""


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
        # After a broker stall the Kafka client may never recover on its own. If nothing is
        # delivered for this long, the process exits and Docker starts it with a new client.
        # 120 s leaves enough time for a normal Kafka restart.
        self.stall_seconds = float(os.getenv("KAFKA_STALL_SECONDS", "120"))
        self.last_progress = time.monotonic()
        self.failed_in_a_row = 0
        self.stats: Counter[str] = Counter()
        self.stop_event = asyncio.Event()

    # ---------- Kafka output ----------

    def _on_delivery(self, error, message) -> None:
        """Called once per message: Kafka confirmed it, or the client gave up on it."""
        if error is not None:
            self.stats["kafka_errors"] += 1
            self.failed_in_a_row += 1
            if self.failed_in_a_row == 1:   # the rest are only counted, not logged one by one
                self.log.warning("Kafka delivery failed for topic %s: %s", message.topic(), error)
            return
        if self.failed_in_a_row:
            self.log.info("Kafka delivery works again, %d messages were lost", self.failed_in_a_row)
            self.failed_in_a_row = 0
        self.last_progress = time.monotonic()
        self.stats[message.topic()] += 1

    def check_kafka(self) -> None:
        """Raises KafkaStalledError if messages are waiting and none was delivered for too long."""
        if len(self.kafka) == 0:
            self.last_progress = time.monotonic()   # nothing is waiting: a quiet stream is fine
            return
        waited = time.monotonic() - self.last_progress
        if waited > self.stall_seconds:
            raise KafkaStalledError(
                f"Kafka confirmed no message for {waited:.0f} s, {len(self.kafka)} are waiting"
            )

    async def watch_kafka(self) -> None:
        while True:
            await asyncio.sleep(KAFKA_CHECK_SECONDS)
            self.kafka.poll(0)      # runs the delivery callbacks also when the stream is quiet
            self.check_kafka()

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
                self.check_kafka()
        self.kafka.poll(0)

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
        watchdog_task = asyncio.create_task(self.watch_kafka())
        self.attempt = 0
        try:
            while not self.stop_event.is_set():
                session_task = asyncio.create_task(self.session())
                stop_task = asyncio.create_task(self.stop_event.wait())
                done, _ = await asyncio.wait(
                    {session_task, stop_task, watchdog_task}, return_when=asyncio.FIRST_COMPLETED
                )
                if stop_task in done:
                    session_task.cancel()
                    break
                stop_task.cancel()
                if watchdog_task in done:
                    session_task.cancel()
                    watchdog_task.result()  # raises the error that stopped the watchdog
                delay = self.retry_delay(session_task.exception())
                self.log.info("Reconnecting in %s s", delay)
                await asyncio.sleep(delay)
        finally:
            stats_task.cancel()
            watchdog_task.cancel()
            self.log.info("Stopping: flushing pending Kafka messages")
            undelivered = self.kafka.flush(10)
            if undelivered:
                self.log.warning("%d messages were not delivered to Kafka", undelivered)

    def retry_delay(self, error: BaseException | None) -> int:
        """Decides how long to wait after a session ended; re-raises fatal errors."""
        if isinstance(error, FatalStreamError):
            self.log.error("%s. Not retrying: check the keys and the plan.", error)
            raise error
        if isinstance(error, KafkaStalledError):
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
    except KafkaStalledError as error:
        producer.log.error("%s. Exiting so that Docker restarts the producer.", error)
        sys.exit(1)
