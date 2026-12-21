"""Price producer: Alpaca market data stream -> Kafka topics quotes and bars.

One WebSocket connection carries quotes and minute bars for the 30 watchlist symbols.

The free plan allows at most 30 symbols for trades and quotes together; bars are not
counted (checked against the live IEX endpoint, which answers 405 otherwise). Quotes
are needed for the spread processor (5), and minute bars, which Alpaca builds from the
same IEX trades, cover price and volume for processors 1-4. So trades are not
subscribed. Their routing stays, so adding trades back (e.g. on a paid plan) is a
one-line change in build_subscription.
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
    return {"action": "subscribe", "quotes": symbols, "bars": symbols}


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
