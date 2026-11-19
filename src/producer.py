import asyncio
import random
import redis.asyncio as redis
from src.schemas import MarketEvent, EventType, Side

REDIS_URL = "redis://localhost:6379"
STREAM_KEY = "market:events"

TICKERS = {
    "PETR4": 38.50,
    "VALE3": 61.20,
    "ITUB4": 34.80,
    "BBDC4": 15.40,
}

PARTICIPANTS = ["CORR_ALPHA", "CORR_BETA", "CORR_GAMMA", "CORR_DELTA", "HFT_QUANT"]


async def inject_spoofing_burst(client: redis.Redis, ticker: str, current_price: float):
    """Simula rajada de ordens grandes seguidas de cancelamento imediato (Spoofing)."""
    spoofer = "HFT_QUANT"
    spoof_price = round(current_price * 0.995, 2)
    print(f"\n[INJEÇÃO DE ANOMALIA] 🚨 Spoofing Burst iniciado em {ticker} por {spoofer}")

    for _ in range(8):
        order = MarketEvent(
            ticker=ticker,
            participant_id=spoofer,
            event_type=EventType.ORDER_NEW,
            side=Side.BUY,
            price=spoof_price,
            quantity=random.randint(50000, 90000),
            injected_anomaly="SPOOFING",
        )
        await client.xadd(STREAM_KEY, order.to_stream_dict(), maxlen=50000)
        await asyncio.sleep(0.03)

        cancel = MarketEvent(
            ticker=ticker,
            participant_id=spoofer,
            event_type=EventType.ORDER_CANCEL,
            side=Side.BUY,
            price=spoof_price,
            quantity=order.quantity,
            injected_anomaly="SPOOFING",
        )
        await client.xadd(STREAM_KEY, cancel.to_stream_dict(), maxlen=50000)
        await asyncio.sleep(0.02)


async def run_market_simulator():
    client = redis.from_url(REDIS_URL, decode_responses=True)
    prices = TICKERS.copy()
    tick_count = 0

    print(f"🚀 Simulador de Mercado iniciado -> Stream '{STREAM_KEY}' (Ctrl+C para parar)\n")

    try:
        while True:
            tick_count += 1
            ticker = random.choice(list(prices.keys()))
            participant = random.choice(PARTICIPANTS)
            side = random.choice([Side.BUY, Side.SELL])
            event_type = random.choices(
                [EventType.TRADE, EventType.ORDER_NEW, EventType.ORDER_CANCEL],
                weights=[0.55, 0.30, 0.15],
            )[0]

            # Movimento normal de preço (Random Walk de +/- 0.15%)
            delta = random.uniform(-0.0015, 0.0015)
            prices[ticker] = round(max(1.0, prices[ticker] * (1 + delta)), 2)

            quantity = random.choice([100, 200, 500, 1000, 1500, 2000])
            anomaly_tag = "NONE"

            # A cada 35 ticks, injeta um cenário de anomalia
            if tick_count % 35 == 0:
                scenario = random.choice(["VOLUME_SPIKE", "PRICE_JUMP", "SPOOFING"])

                if scenario == "VOLUME_SPIKE":
                    quantity = random.randint(25000, 45000)
                    anomaly_tag = "VOLUME_SPIKE"
                    print(f"\n[INJEÇÃO DE ANOMALIA] 📈 Volume Spike em {ticker}: {quantity} ações")

                elif scenario == "PRICE_JUMP":
                    jump = random.choice([-0.045, 0.045])
                    prices[ticker] = round(prices[ticker] * (1 + jump), 2)
                    event_type = EventType.TRADE
                    anomaly_tag = "PRICE_JUMP"
                    print(f"\n[INJEÇÃO DE ANOMALIA] ⚡ Price Jump em {ticker}: R$ {prices[ticker]}")

                elif scenario == "SPOOFING":
                    await inject_spoofing_burst(client, ticker, prices[ticker])
                    continue

            event = MarketEvent(
                ticker=ticker,
                participant_id=participant,
                event_type=event_type,
                side=side,
                price=prices[ticker],
                quantity=quantity,
                injected_anomaly=anomaly_tag,
            )

            # Publica no Redis Stream mantendo até 50.000 eventos recentes na memória
            await client.xadd(STREAM_KEY, event.to_stream_dict(), maxlen=50000)

            if tick_count % 10 == 0:
                print(
                    f"[Tick #{tick_count}] {event.ticker} | {event.event_type.value:<12} | "
                    f"R$ {event.price:<6} | Qtd: {event.quantity:<6} | {event.participant_id}"
                )

            # Gera ~10 eventos por segundo (100ms entre ticks)
            await asyncio.sleep(0.1)

    except asyncio.CancelledError:
        pass
    finally:
        await client.aclose()


if __name__ == "__main__":
    asyncio.run(run_market_simulator())