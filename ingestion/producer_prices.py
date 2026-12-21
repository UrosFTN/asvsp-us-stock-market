"""Price producer: Alpaca market data stream -> Kafka topics trades, quotes, bars.

One WebSocket connection carries three event types for the 30 watchlist symbols.
Trade corrections (c) and cancellations (x) go to the trades topic, next to the
trades they refer to.
"""
import os

from common import AlpacaKafkaProducer, run
from symbols import watchlist

ALPACA_STREAM_BASE = "wss://stream.data.alpaca.markets/v2"
TEST_SYMBOL = "FAKEPACA"

ROUTING = {
    "t": "trades",   # trade
    "q": "quotes",   # quote (best bid and ask)
    "b": "bars",     # minute bar
    "c": "trades",   # trade correction
    "x": "trades",   # trade cancellation
}


def build_subscription(symbols: list[str]) -> dict:
    return {"action": "subscribe", "trades": symbols, "quotes": symbols, "bars": symbols}


def main() -> None:
    # "iex" is the live feed of the free plan; "test" is Alpaca's test feed,
    # which sends fake data for FAKEPACA at any time (useful outside market hours).
    feed = os.getenv("ALPACA_PRICES_FEED", "iex").strip().lower()
    symbols = [TEST_SYMBOL] if feed == "test" else watchlist()

    producer = AlpacaKafkaProducer(
        name="producer-prices",
        url=f"{ALPACA_STREAM_BASE}/{feed}",
        subscribe_message=build_subscription(symbols),
        routing=ROUTING,
        key_for=lambda event: event.get("S"),   # ticker: keeps per-ticker order in Kafka
    )
    producer.log.info("Feed: %s, symbols: %d", feed, len(symbols))
    run(producer)


if __name__ == "__main__":
    main()
