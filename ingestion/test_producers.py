"""Tests for the producer logic, against a fake Alpaca server and a fake Kafka producer.

Run with: python -m unittest test_producers.py   (inside the ingestion folder)
No Alpaca keys, network or Kafka are needed.
"""
import asyncio
import json
import os
import unittest
from datetime import datetime, timedelta

from websockets.asyncio.server import serve

os.environ.setdefault("APCA_API_KEY_ID", "test-key")
os.environ.setdefault("APCA_API_SECRET_KEY", "test-secret")

import common  # noqa: E402
import producer_prices  # noqa: E402
from replayer import shift_time  # noqa: E402
from symbols import watchlist  # noqa: E402


class FakeKafka:
    def __init__(self):
        self.messages = []

    def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
        self.messages.append((topic, key, value, dict(headers or [])))

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=0):
        return 0


def fake_alpaca(events_after_subscribe, auth_error=None):
    """Builds a WebSocket handler that speaks the Alpaca stream protocol."""
    async def handler(websocket):
        await websocket.send(json.dumps([{"T": "success", "msg": "connected"}]))
        auth = json.loads(await websocket.recv())
        assert auth["action"] == "auth"
        if auth_error:
            await websocket.send(json.dumps([{"T": "error", "code": auth_error, "msg": "test error"}]))
            await websocket.close()
            return
        await websocket.send(json.dumps([{"T": "success", "msg": "authenticated"}]))
        subscription = json.loads(await websocket.recv())
        await websocket.send(json.dumps([{"T": "subscription", **{
            k: v for k, v in subscription.items() if k != "action"}}]))
        await websocket.send(json.dumps(events_after_subscribe))
        await asyncio.sleep(0.2)
        await websocket.close()
    return handler


def make_producer(url):
    producer = common.AlpacaKafkaProducer(
        name="test-prices",
        url=url,
        subscribe_message=producer_prices.build_subscription(["AAPL"]),
        routing=producer_prices.ROUTING,
        key_for=lambda e: e.get("S"),
    )
    producer.kafka = FakeKafka()
    return producer


class ProducerTests(unittest.IsolatedAsyncioTestCase):

    async def test_events_are_routed_by_type_and_keyed_by_ticker(self):
        events = [
            {"T": "t", "S": "AAPL", "p": 190.1, "s": 100, "t": "2026-12-21T15:31:02Z"},
            {"T": "q", "S": "AAPL", "bp": 190.0, "ap": 190.2, "t": "2026-12-21T15:31:02Z"},
            {"T": "b", "S": "AAPL", "o": 190, "h": 191, "l": 189, "c": 190.5, "v": 900},
            {"T": "x", "S": "AAPL", "i": 7},
        ]
        async with serve(fake_alpaca(events), "localhost", 0) as server:
            port = server.sockets[0].getsockname()[1]
            producer = make_producer(f"ws://localhost:{port}")
            await producer.session()

        topics = [m[0] for m in producer.kafka.messages]
        self.assertEqual(topics, ["trades", "quotes", "bars", "trades"])
        topic, key, value, headers = producer.kafka.messages[0]
        self.assertEqual(key, b"AAPL")
        self.assertEqual(json.loads(value), events[0])      # payload is unchanged
        self.assertEqual(headers["source"], b"live")
        self.assertTrue(headers["received_at"])             # time of arrival is recorded

    async def test_auth_failure_is_fatal(self):
        async with serve(fake_alpaca([], auth_error=402), "localhost", 0) as server:
            port = server.sockets[0].getsockname()[1]
            producer = make_producer(f"ws://localhost:{port}")
            with self.assertRaises(common.FatalStreamError):
                await producer.session()

    async def test_connection_limit_waits_and_retries(self):
        async with serve(fake_alpaca([], auth_error=406), "localhost", 0) as server:
            port = server.sockets[0].getsockname()[1]
            producer = make_producer(f"ws://localhost:{port}")
            producer.attempt = 0
            with self.assertRaises(common.AlpacaStreamError) as ctx:
                await producer.session()
            self.assertEqual(producer.retry_delay(ctx.exception), common.CONNECTION_LIMIT_WAIT_SECONDS)


class HelperTests(unittest.TestCase):

    def test_backoff_doubles_and_is_capped(self):
        self.assertEqual([common.backoff_seconds(n) for n in range(1, 9)], [1, 2, 4, 8, 16, 32, 60, 60])

    def test_watchlist_fits_the_free_plan(self):
        symbols = watchlist()
        self.assertEqual(len(symbols), 30)
        self.assertEqual(len(set(symbols)), 30)

    def test_price_subscription_fits_the_free_plan(self):
        # Free plan: trades + quotes together at most 30 symbols; bars are not counted
        # (checked against the live IEX endpoint, which answers 405 otherwise).
        subscription = producer_prices.build_subscription(watchlist())
        counted = len(subscription.get("trades", [])) + len(subscription.get("quotes", []))
        self.assertLessEqual(counted, 30)
        self.assertEqual(len(subscription["quotes"]), 30)   # processor 5: spread
        self.assertEqual(len(subscription["bars"]), 30)     # processors 1-4: minute bars

    def test_replay_time_shift_keeps_gaps(self):
        first = datetime(2027, 1, 12, 15, 0, 0)
        start = datetime(2027, 1, 25, 10, 0, 0)
        later = first + timedelta(minutes=10)
        self.assertEqual(shift_time(first, first, start, 1), start)
        self.assertEqual(shift_time(later, first, start, 1), start + timedelta(minutes=10))
        self.assertEqual(shift_time(later, first, start, 10), start + timedelta(minutes=1))


if __name__ == "__main__":
    unittest.main()
