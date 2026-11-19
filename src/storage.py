from pathlib import Path
from datetime import datetime, timezone
import duckdb


class SurveillanceRepository:
    """Persistência analítica em DuckDB para trilha de auditoria e relatórios históricos."""

    def __init__(self, db_path: str = "data/surveillance.duckdb"):
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.db_path = db_path
        self._init_schema()

    def _connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(self.db_path)

    def _init_schema(self):
        with self._connect() as con:
            con.execute("""
                CREATE TABLE IF NOT EXISTS alerts_audit (
                    alert_id VARCHAR PRIMARY KEY,
                    detected_at TIMESTAMP,
                    latency_ms INTEGER,
                    ticker VARCHAR,
                    participant_id VARCHAR,
                    anomaly_type VARCHAR,
                    severity VARCHAR,
                    score DOUBLE,
                    details VARCHAR,
                    injected_ground_truth VARCHAR
                )
            """)

    def insert_alerts_batch(self, alerts: list[dict]):
        """Insere um lote de alertas ignorando duplicatas por alert_id (idempotência)."""
        if not alerts:
            return

        rows = []
        for a in alerts:
            dt = datetime.fromtimestamp(int(a["detected_at_ms"]) / 1000.0, tz=timezone.utc)
            rows.append((
                a["alert_id"],
                dt,
                int(a["latency_ms"]),
                a["ticker"],
                a["participant_id"],
                a["anomaly_type"],
                a["severity"],
                float(a["score"]),
                a["details"],
                a["injected_ground_truth"],
            ))

        with self._connect() as con:
            con.executemany("""
                INSERT OR IGNORE INTO alerts_audit VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, rows)

    def get_summary_metrics(self) -> dict:
        """Retorna estatísticas consolidadas da base histórica de auditoria."""
        with self._connect() as con:
            total = con.execute("SELECT COUNT(*) FROM alerts_audit").fetchone()[0]
            by_type = con.execute("""
                SELECT anomaly_type, COUNT(*) AS qty, ROUND(AVG(latency_ms), 2) AS avg_latency_ms
                FROM alerts_audit
                GROUP BY anomaly_type
                ORDER BY qty DESC
            """).fetchall()
            by_participant = con.execute("""
                SELECT participant_id, COUNT(*) AS qty
                FROM alerts_audit
                GROUP BY participant_id
                ORDER BY qty DESC
            """).fetchall()
            recent = con.execute("""
                SELECT detected_at, ticker, participant_id, anomaly_type, severity, score, latency_ms, details
                FROM alerts_audit
                ORDER BY detected_at DESC
                LIMIT 50
            """).fetchall()

        return {
            "total_alerts": total,
            "by_type": [{"anomaly_type": r[0], "count": r[1], "avg_latency_ms": r[2]} for r in by_type],
            "by_participant": [{"participant_id": r[0], "count": r[1]} for r in by_participant],
            "recent_alerts": [
                {
                    "detected_at": r[0].isoformat() if r[0] else None,
                    "ticker": r[1],
                    "participant_id": r[2],
                    "anomaly_type": r[3],
                    "severity": r[4],
                    "score": r[5],
                    "latency_ms": r[6],
                    "details": r[7],
                }
                for r in recent
            ],
        }

    def export_parquet(self, output_path: str = "data/audit_export.parquet") -> str:
        """Exporta toda a trilha de auditoria para arquivo colunar Parquet."""
        with self._connect() as con:
            con.execute(f"COPY alerts_audit TO '{output_path}' (FORMAT PARQUET)")
        return output_path