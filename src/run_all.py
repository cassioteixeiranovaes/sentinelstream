import subprocess
import sys
import threading
import time
import os

# Códigos de cores ANSI para o terminal do Windows/VS Code
COLORS = {
    "API": "\033[96m",       # Ciano
    "CONSUMER": "\033[92m",  # Verde
    "AUDIT": "\033[95m",     # Magenta
    "PRODUCER": "\033[93m",  # Amarelo
    "RESET": "\033[0m",
}

SERVICES = [
    ("API", [sys.executable, "-m", "uvicorn", "src.api:app", "--port", "8000"]),
    ("CONSUMER", [sys.executable, "-m", "src.consumer"]),
    ("AUDIT", [sys.executable, "-m", "src.audit_worker"]),
    ("PRODUCER", [sys.executable, "-m", "src.producer"]),
]


def stream_logs(name: str, pipe):
    """Lê a saída de cada processo em tempo real e imprime com prefixo colorido."""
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
    # Habilita cores ANSI no terminal do Windows
    os.system("")
    processes: list[tuple[str, subprocess.Popen]] = []

    print("🚀 Iniciando ecossistema SentinelStream (Ctrl+C para encerrar todos)...\n")

    try:
        for name, cmd in SERVICES:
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

            # Pequena pausa para garantir que API e Consumer subam antes do Producer
            time.sleep(0.8)

        print("\n✅ Todos os serviços ativos! Acesse http://localhost:8000\n")

        # Mantém o processo principal vivo monitorando os filhos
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