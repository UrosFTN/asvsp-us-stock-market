"""News producer: Alpaca news stream -> Kafka topic news.

A separate WebSocket connection from prices. By default it subscribes to all
news ("*"); filtering to the watchlist and splitting the symbols list happen
later in Spark, so the raw archive keeps every news item as received.
"""
import os

from common import AlpacaKafkaProducer, run

ALPACA_NEWS_URL = "wss://stream.data.alpaca.markets/v1beta1/news"

ROUTING = {"n": "news"}


def main() -> None:
    # Comma-separated symbols, or "*" for all news.
    raw = os.getenv("NEWS_SUBSCRIPTION", "*")
    symbols = [s.strip().upper() for s in raw.split(",") if s.strip()]

    producer = AlpacaKafkaProducer(
        name="producer-news",
        url=ALPACA_NEWS_URL,
        subscribe_message={"action": "subscribe", "news": symbols},
        routing=ROUTING,
        # A news item can mention several tickers, so the key is the news id.
        key_for=lambda event: str(event["id"]) if "id" in event else None,
    )
    producer.log.info("News subscription: %s", ",".join(symbols))
    run(producer)


if __name__ == "__main__":
    main()
