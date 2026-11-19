import asyncio
import time
import redis.asyncio as redis
from src.schemas import MarketEvent, EventType, Side, AnomalyAlert
from src.detectors import OnlineSurveillanceEngine

REDIS_URL = "redis://localhost:6379"
INPUT_STREAM = "market:events"
ALERTS_STREAM = "market:alerts"
GROUP_NAME = "surveillance_group"
CONSUMER_NAME = "worker_1"


async def run_surveillance_consumer():
    client = redis.from_url(REDIS_URL, decode_responses=True)
    engine = OnlineSurveillanceEngine()

    # Cria o Consumer Group se ainda não existir
    try:
        await client.xgroup_create(INPUT_STREAM, GROUP_NAME, id="$", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise

    print(f"🛡️ Motor SentinelStream ativo -> Lendo '{INPUT_STREAM}' via grupo '{GROUP_NAME}'...\n")
    processed_count = 0
    alerts_count = 0

    try:
        while True:
            # Bloqueia por até 1000ms aguardando novos eventos em lote
            messages = await client.xreadgroup(
                groupname=GROUP_NAME,
                consumername=CONSUMER_NAME,
                streams={INPUT_STREAM: ">"},
                count=20,
                block=1000,
            )

            if not messages:
                continue

            for _, event_list in messages:
                for message_id, raw_data in event_list:
                    event = MarketEvent(
                        event_id=raw_data["event_id"],
                        timestamp_ms=int(raw_data["timestamp_ms"]),
                        ticker=raw_data["ticker"],
                        participant_id=raw_data["participant_id"],
                        event_type=EventType(raw_data["event_type"]),
                        side=Side(raw_data["side"]),
                        price=float(raw_data["price"]),
                        quantity=int(raw_data["quantity"]),
                        injected_anomaly=raw_data.get("injected_anomaly", "NONE"),
                    )

                    detected_alerts = engine.process_event(event)
                    processed_count += 1

                    for raw_alert in detected_alerts:
                        alerts_count += 1
                        now_ms = int(time.time() * 1000)
                        latency = max(0, now_ms - event.timestamp_ms)

                        alert = AnomalyAlert(
                            latency_ms=latency,
                            ticker=event.ticker,
                            participant_id=event.participant_id,
                            anomaly_type=raw_alert["anomaly_type"],
                            severity=raw_alert["severity"],
                            score=raw_alert["score"],
                            details=raw_alert["details"],
                            injected_ground_truth=event.injected_anomaly,
                        )

                        await client.xadd(ALERTS_STREAM, alert.to_stream_dict(), maxlen=5000)

                        print(
                            f"🚨 [{alert.severity}] {alert.anomaly_type} | {alert.ticker} ({alert.participant_id}) | "
                            f"Latência: {alert.latency_ms}ms | Real: {alert.injected_ground_truth}\n"
                            f"   ↳ {alert.details}\n"
                        )

                    # Confirma processamento do evento (ACK) no Redis Stream
                    await client.xack(INPUT_STREAM, GROUP_NAME, message_id)

    except asyncio.CancelledError:
        pass
    finally:
        print(f"\nResumo da sessão: {processed_count} eventos processados | {alerts_count} alertas disparados.")
        await client.aclose()


if __name__ == "__main__":
    asyncio.run(run_surveillance_consumer())