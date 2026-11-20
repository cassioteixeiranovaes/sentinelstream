import argparse
import subprocess
import sys
import threading
import time
import os

COLORS = {
    "API": "\033[96m",       # Ciano
    "CONSUMER": "\033[92m",  # Verde
    "AUDIT": "\033[95m",     # Magenta
    "PRODUCER": "\033[93m",  # Amarelo
    "B3_FEED": "\033[94m",   # Azul
    "RESET": "\033[0m",
}


def get_services(source: str) -> list[tuple[str, list[str]]]:
    base_services = [
        ("API", [sys.executable, "-m", "uvicorn", "src.api:app", "--port", "8000"]),
        ("CONSUMER", [sys.executable, "-m", "src.consumer"]),
        ("AUDIT", [sys.executable, "-m", "src.audit_worker"]),
    ]

    if source == "b3":
        base_services.append(("B3_FEED", [sys.executable, "-m", "src.b3_producer"]))
    elif source == "hybrid":
        base_services.append(("B3_FEED", [sys.executable, "-m", "src.b3_producer"]))
        base_services.append(("PRODUCER", [sys.executable, "-m", "src.producer"]))
    else:
        base_services.append(("PRODUCER", [sys.executable, "-m", "src.producer"]))

    return base_services


def stream_logs(name: str, pipe):
    color = COLORS.get(name, "")
    reset = COLORS["RESET"]
    try:
        for line in iter(pipe.readline, ""):
            if line:
                print(f"{color}[{name:<8}]{reset} {line.rstrip()}", flush=True)
    except Exception:
        pass
    finally:
        pipe.close()


def main():
    parser = argparse.ArgumentParser(description="Orquestrador SentinelStream")
    parser.add_argument(
        "--source",
        choices=["sim", "b3", "hybrid"],
        default="sim",
        help="Fonte de dados: 'sim' (Simulador), 'b3' (brapi.dev B3) ou 'hybrid' (Ambos)",
    )
    args = parser.parse_args()

    os.system("")
    services = get_services(args.source)
    processes: list[tuple[str, subprocess.Popen]] = []

    print(f"🚀 Iniciando SentinelStream no modo [{args.source.upper()}] (Ctrl+C para encerrar)...\n")

    try:
        for name, cmd in services:
            env = os.environ.copy()
            env["PYTHONUNBUFFERED"] = "1"

            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                env=env,
            )
            processes.append((name, proc))

            t = threading.Thread(target=stream_logs, args=(name, proc.stdout), daemon=True)
            t.start()
            time.sleep(0.8)

        print("\n✅ Todos os serviços ativos! Acesse http://localhost:8000\n")

        while True:
            time.sleep(1)
            for name, proc in processes:
                if proc.poll() is not None:
                    print(f"\n⚠️ O serviço [{name}] encerrou inesperadamente (código {proc.returncode}).")
                    raise KeyboardInterrupt

    except KeyboardInterrupt:
        print("\n🛑 Encerrando todos os serviços do SentinelStream...")
        for name, proc in reversed(processes):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
        print("👋 Todos os processos foram encerrados com segurança.")


if __name__ == "__main__":
    main()