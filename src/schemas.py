from enum import Enum
from pydantic import BaseModel, Field
import time
import uuid


class EventType(str, Enum):
    ORDER_NEW = "ORDER_NEW"
    ORDER_CANCEL = "ORDER_CANCEL"
    TRADE = "TRADE"


class Side(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class MarketEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    timestamp_ms: int = Field(default_factory=lambda: int(time.time() * 1000))
    ticker: str
    participant_id: str
    event_type: EventType
    side: Side
    price: float
    quantity: int
    # Tag interna apenas para validarmos a precisão dos nossos algoritmos depois
    injected_anomaly: str = "NONE"

    def to_stream_dict(self) -> dict[str, str]:
        """Converte todos os campos para string, formato exigido pelo Redis Streams (XADD)."""
        return {
            "event_id": self.event_id,
            "timestamp_ms": str(self.timestamp_ms),
            "ticker": self.ticker,
            "participant_id": self.participant_id,
            "event_type": self.event_type.value,
            "side": self.side.value,
            "price": f"{self.price:.2f}",
            "quantity": str(self.quantity),
            "injected_anomaly": self.injected_anomaly,
        }

class AnomalyAlert(BaseModel):
    alert_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    detected_at_ms: int = Field(default_factory=lambda: int(time.time() * 1000))
    latency_ms: int
    ticker: str
    participant_id: str
    anomaly_type: str
    severity: str  # HIGH, CRITICAL
    score: float
    details: str
    injected_ground_truth: str

    def to_stream_dict(self) -> dict[str, str]:
        return {
            "alert_id": self.alert_id,
            "detected_at_ms": str(self.detected_at_ms),
            "latency_ms": str(self.latency_ms),
            "ticker": self.ticker,
            "participant_id": self.participant_id,
            "anomaly_type": self.anomaly_type,
            "severity": self.severity,
            "score": f"{self.score:.3f}",
            "details": self.details,
            "injected_ground_truth": self.injected_ground_truth,
        }