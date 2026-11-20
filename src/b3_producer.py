import asyncio
import yfinance as yf
import redis.asyncio as redis
from src.schemas import MarketEvent, EventType, Side

REDIS_URL = "redis://localhost:6379"
STREAM_KEY = "market:events"
TICKERS = ["PETR4", "VALE3", "ITUB4", "BBDC4"]
POLL_INTERVAL_SECONDS = 5.0


def fetch_b3_quotes_sync(tickers: list[str]) -> list[dict]:
    """Consulta cotações intraday da B3 via Yahoo Finance (.SA) de forma síncrona."""
    results = []
    for symbol in tickers:
        try:
            ticker_obj = yf.Ticker(f"{symbol}.SA")
            info = ticker_obj.fast_info
            price = getattr(info, "last_price", None)
            cum_volume = getattr(info, "last_volume", None)

            if price and price > 0:
                results.append({
                    "symbol": symbol,
                    "price": round(float(price), 2),
                    "cum_volume": int(cum_volume or 0),
                })
        except Exception as exc:
            print(f"⚠️ Erro ao consultar {symbol}.SA no Yahoo Finance: {exc}")
    return results


async def run_b3_live_producer():
    client = redis.from_url(REDIS_URL, decode_responses=True)
    last_volumes: dict[str, int] = {}
    last_prices: dict[str, float] = {}

    print(f"📡 Conectando ao Market Data B3 (yfinance) -> Stream '{STREAM_KEY}'...\n")

    try:
        while True:
            quotes = await asyncio.to_thread(fetch_b3_quotes_sync, TICKERS)

            for item in quotes:
                symbol = item["symbol"]
                price = item["price"]
                cum_volume = item["cum_volume"]

                # Calcula o volume incremental desde a última leitura
                if symbol in last_volumes:
                    delta_vol = max(100, cum_volume - last_volumes[symbol])
                else:
                    delta_vol = 100

                prev_price = last_prices.get(symbol, price)
                side = Side.BUY if price >= prev_price else Side.SELL

                last_volumes[symbol] = cum_volume
                last_prices[symbol] = price

                event = MarketEvent(
                    ticker=symbol,
                    participant_id="B3_YFINANCE_FEED",
                    event_type=EventType.TRADE,
                    side=side,
                    price=price,
                    quantity=delta_vol,
                    injected_anomaly="REAL_B3_FEED",
                )

                await client.xadd(STREAM_KEY, event.to_stream_dict(), maxlen=50000)
                print(
                    f"[B3 LIVE] {symbol:<5} | R$ {price:<6.2f} | "
                    f"Delta Vol: {delta_vol:<8} | Vol Dia: {cum_volume:,}"
                )

            await asyncio.sleep(POLL_INTERVAL_SECONDS)

    except asyncio.CancelledError:
        pass
    finally:
        await client.aclose()


if __name__ == "__main__":
    asyncio.run(run_b3_live_producer())