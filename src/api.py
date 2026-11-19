import asyncio
import json
from pathlib import Path
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import redis.asyncio as redis
from fastapi.responses import HTMLResponse, FileResponse
from src.storage import SurveillanceRepository

audit_repo = SurveillanceRepository()

REDIS_URL = "redis://localhost:6379"
EVENTS_STREAM = "market:events"
ALERTS_STREAM = "market:alerts"


class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        if not self.active_connections:
            return
        payload = json.dumps(message)
        dead_connections = []
        for connection in self.active_connections:
            try:
                await connection.send_text(payload)
            except Exception:
                dead_connections.append(connection)
        for dead in dead_connections:
            self.disconnect(dead)


manager = ConnectionManager()


async def redis_stream_broadcaster():
    """Lê continuamente os streams de eventos e alertas do Redis e envia via WebSocket."""
    client = redis.from_url(REDIS_URL, decode_responses=True)
    last_ids = {EVENTS_STREAM: "$", ALERTS_STREAM: "$"}

    try:
        while True:
            response = await client.xread(streams=last_ids, count=30, block=500)
            if not response:
                continue

            for stream_name, entries in response:
                for entry_id, data in entries:
                    last_ids[stream_name] = entry_id
                    msg_type = "ALERT" if stream_name == ALERTS_STREAM else "TICK"
                    await manager.broadcast({"type": msg_type, "data": data})
    except asyncio.CancelledError:
        pass
    finally:
        await client.aclose()


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(redis_stream_broadcaster())
    yield
    task.cancel()


app = FastAPI(title="SentinelStream Surveillance API", lifespan=lifespan)


@app.get("/", response_class=HTMLResponse)
async def serve_dashboard():
    html_path = Path(__file__).parent / "static" / "index.html"
    return HTMLResponse(content=html_path.read_text(encoding="utf-8"))


@app.get("/health")
async def health_check():
    return {"status": "online", "active_clients": len(manager.active_connections)}


@app.websocket("/ws/live")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)

@app.get("/audit/summary")
async def get_audit_summary():
    """Consulta analítica consolidada diretamente no DuckDB."""
    return audit_repo.get_summary_metrics()


@app.get("/audit/export")
async def export_audit_parquet():
    """Gera e baixa o arquivo Parquet completo para auditoria regulatória."""
    file_path = audit_repo.export_parquet()
    return FileResponse(
        path=file_path,
        media_type="application/octet-stream",
        filename="sentinel_audit_trail.parquet",
    )