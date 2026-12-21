"""Watchlist of the 30 symbols streamed from Alpaca.

Free plan limit: 30 symbols for trades and quotes together (bars are not counted).

24 stocks in 6 sectors plus the 6 sector ETFs. The ETF is the sector reference
for stream processor 4 (a stock moves while its sector stays flat).
"""

SECTORS: dict[str, dict] = {
    "Technology": {"etf": "XLK", "stocks": ["AAPL", "MSFT", "NVDA", "AMD"]},
    "Financials": {"etf": "XLF", "stocks": ["JPM", "BAC", "WFC", "GS"]},
    "Energy": {"etf": "XLE", "stocks": ["XOM", "CVX", "COP", "SLB"]},
    "Health Care": {"etf": "XLV", "stocks": ["JNJ", "UNH", "PFE", "LLY"]},
    "Consumer Discretionary": {"etf": "XLY", "stocks": ["AMZN", "TSLA", "HD", "MCD"]},
    "Communication Services": {"etf": "XLC", "stocks": ["META", "GOOGL", "NFLX", "DIS"]},
}


def watchlist() -> list[str]:
    """Returns all 30 symbols: the stocks of every sector followed by the ETFs."""
    stocks = [s for sector in SECTORS.values() for s in sector["stocks"]]
    etfs = [sector["etf"] for sector in SECTORS.values()]
    return stocks + etfs
