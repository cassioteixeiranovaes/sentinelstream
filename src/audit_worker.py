import asyncio
import redis.asyncio as redis
from src.storage import SurveillanceRepository

REDIS_URL = "redis://localhost:6379"
ALERTS_STREAM = "market:alerts"
AUDIT_GROUP = "audit_writer_group"
CONSUMER_NAME = "duckdb_writer_1"


async def run_audit_worker():
    client = redis.from_url(REDIS_URL, decode_responses=True)
    repo = SurveillanceRepository()

    # Usa id="0" para capturar também alertas que já estavam no stream antes do worker subir
    try:
        await client.xgroup_create(ALERTS_STREAM, AUDIT_GROUP, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise

    print(f"🗄️ Worker de Auditoria ativo -> Persistindo '{ALERTS_STREAM}' em 'data/surveillance.duckdb'...\n")
    total_saved = 0

    try:
        while True:
            messages = await client.xreadgroup(
                groupname=AUDIT_GROUP,
                consumername=CONSUMER_NAME,
                streams={ALERTS_STREAM: ">"},
                count=50,
                block=1000,
            )

            if not messages:
                continue

            batch = []
            message_ids = []

            for _, entries in messages:
                for msg_id, data in entries:
                    batch.append(data)
                    message_ids.append(msg_id)

            if batch:
                repo.insert_alerts_batch(batch)
                await client.xack(ALERTS_STREAM, AUDIT_GROUP, *message_ids)
                total_saved += len(batch)
                print(f"[DuckDB Audit] +{len(batch)} alerta(s) persistido(s) | Total acumulado: {total_saved}")

    except asyncio.CancelledError:
        pass
    finally:
        await client.aclose()


if __name__ == "__main__":
    asyncio.run(run_audit_worker())