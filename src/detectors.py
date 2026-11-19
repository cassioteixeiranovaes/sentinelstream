from collections import deque
from dataclasses import dataclass, field
import math
from river import anomaly
from src.schemas import MarketEvent, EventType


@dataclass
class WelfordTracker:
    """Calcula média, variância e Z-Score em O(1) de memória (Algoritmo de Welford)."""
    count: int = 0
    mean: float = 0.0
    m2: float = 0.0

    def update_and_zscore(self, value: float) -> float:
        if self.count >= 15:
            variance = self.m2 / (self.count - 1)
            std_dev = math.sqrt(variance) if variance > 0 else 0.0
            z_score = abs(value - self.mean) / std_dev if std_dev > 1e-9 else 0.0
        else:
            z_score = 0.0

        # Atualiza estado incrementalmente
        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        delta2 = value - self.mean
        self.m2 += delta * delta2
        return z_score


@dataclass
class SpoofingWindowTracker:
    """Janela temporal deslizante para detectar rajadas de ordens e cancelamentos (OTR)."""
    window_ms: int = 3000  # Janela de 3 segundos
    events: deque = field(default_factory=deque)

    def evaluate(self, timestamp_ms: int, event_type: EventType) -> tuple[bool, float, int]:
        # Remove eventos mais antigos que a janela de 3 segundos
        cutoff = timestamp_ms - self.window_ms
        while self.events and self.events[0][0] < cutoff:
            self.events.popleft()

        if event_type in (EventType.ORDER_NEW, EventType.ORDER_CANCEL):
            self.events.append((timestamp_ms, event_type))

        new_orders = sum(1 for _, et in self.events if et == EventType.ORDER_NEW)
        cancels = sum(1 for _, et in self.events if et == EventType.ORDER_CANCEL)

        if new_orders >= 5:
            cancel_ratio = cancels / new_orders
            if cancel_ratio >= 0.80:
                return True, cancel_ratio, new_orders

        return False, 0.0, new_orders


class OnlineSurveillanceEngine:
    """Orquestra os detectores estatísticos, comportamentais e de ML online."""

    def __init__(self):
        self.volume_stats: dict[str, WelfordTracker] = {}
        self.price_return_stats: dict[str, WelfordTracker] = {}
        self.last_price: dict[str, float] = {}
        self.spoofing_windows: dict[tuple[str, str], SpoofingWindowTracker] = {}

        # Modelo Half-Space Trees (Streaming Isolation Forest) por ativo
        self.hst_models: dict[str, anomaly.HalfSpaceTrees] = {}
        self.events_seen: dict[str, int] = {}

    def process_event(self, event: MarketEvent) -> list[dict]:
        alerts = []
        ticker = event.ticker

        if ticker not in self.volume_stats:
            self.volume_stats[ticker] = WelfordTracker()
            self.price_return_stats[ticker] = WelfordTracker()
            self.last_price[ticker] = event.price
            self.hst_models[ticker] = anomaly.HalfSpaceTrees(
                n_trees=15, height=6, window_size=100, seed=42
            )
            self.events_seen[ticker] = 0

        self.events_seen[ticker] += 1

        # 1. Detector Estatístico de Volume Spike (Welford Z-Score)
        # Ignora ordens canceladas para não duplicar volume de spoofing
        if event.event_type != EventType.ORDER_CANCEL:
            vol_z = self.volume_stats[ticker].update_and_zscore(float(event.quantity))
            if vol_z >= 4.0 and event.quantity >= 15000:
                alerts.append({
                    "anomaly_type": "VOLUME_SPIKE_WELFORD",
                    "severity": "HIGH",
                    "score": vol_z,
                    "details": f"Volume atípico de {event.quantity} ações (Z-Score: {vol_z:.2f})",
                })

        # 2. Detector Estatístico de Salto de Preço (Price Jump)
        prev_price = self.last_price[ticker]
        pct_return = abs(event.price - prev_price) / prev_price if prev_price > 0 else 0.0
        self.last_price[ticker] = event.price

        price_z = self.price_return_stats[ticker].update_and_zscore(pct_return)
        if price_z >= 4.5 and pct_return >= 0.025:
            alerts.append({
                "anomaly_type": "PRICE_JUMP_WELFORD",
                "severity": "CRITICAL",
                "score": price_z,
                "details": f"Oscilação abrupta de {pct_return * 100:.2f}% para R$ {event.price:.2f} (Z-Score: {price_z:.2f})",
            })

        # 3. Detector Comportamental de Spoofing (Sliding Window OTR)
        key = (event.ticker, event.participant_id)
        if key not in self.spoofing_windows:
            self.spoofing_windows[key] = SpoofingWindowTracker()

        is_spoofing, cancel_ratio, order_count = self.spoofing_windows[key].evaluate(
            event.timestamp_ms, event.event_type
        )
        if is_spoofing and event.event_type == EventType.ORDER_CANCEL:
            alerts.append({
                "anomaly_type": "SPOOFING_SLIDING_WINDOW",
                "severity": "CRITICAL",
                "score": cancel_ratio,
                "details": f"Rajada de {order_count} ordens com {cancel_ratio * 100:.0f}% de cancelamento em < 3s",
            })

        # 4. Detector ML Não Supervisionado (Half-Space Trees)
        features = {
            "log_qty": math.log1p(event.quantity),
            "pct_return": pct_return * 100,
            "is_cancel": 1.0 if event.event_type == EventType.ORDER_CANCEL else 0.0,
        }
        hst_score = self.hst_models[ticker].score_one(features)
        self.hst_models[ticker].learn_one(features)

        if self.events_seen[ticker] > 40 and hst_score >= 0.78 and not alerts:
            alerts.append({
                "anomaly_type": "MULTIVARIATE_OUTLIER_HST",
                "severity": "HIGH",
                "score": hst_score,
                "details": f"Outlier multidimensional detectado pelo Half-Space Trees (Score: {hst_score:.3f})",
            })

        return alerts