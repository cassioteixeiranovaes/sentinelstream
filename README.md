# 🛡️ SentinelStream — Real-Time Market Surveillance & Anomaly Detection

![Python](https://img.shields.io/badge/Python-3.11+-3776AB?style=flat&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-WebSockets-009688?style=flat&logo=fastapi&logoColor=white)
![Redis Streams](https://img.shields.io/badge/Redis-Streams-DC382D?style=flat&logo=redis&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-OLAP_Audit-FFF000?style=flat&logo=duckdb&logoColor=black)

**SentinelStream** é um motor de supervisão de mercado financeiro e detecção de anomalias em tempo real (*Event-Driven Architecture*). Projetado para operar em baixa latência, o sistema ingere fluxos contínuos de ordens e negócios (*ticks*), mantém estados deslizantes em memória e detecta padrões clássicos de abuso de mercado — como **Spoofing**, **Volume Spikes** e **Price Jumps** — persistindo uma trilha de auditoria analítica imutável.

---

## 🏗️ Arquitetura do Sistema

```text
┌──────────────────────┐      XADD (market:events)      ┌─────────────────────────┐
│   Market Simulator   │ ─────────────────────────────▶ │      Redis Streams      │
│   (src/producer.py)  │                                │   (Event Log Broker)    │
└──────────────────────┘                                └───────┬─────────┬───────┘
                                                                │         │
                                  XREADGROUP (surveillance)     │         │ XREAD (Live UI)
                                                                ▼         ▼
┌──────────────────────┐      XADD (market:alerts)      ┌─────────────────────────┐
│   Surveillance       │ ─────────────────────────────▶ │   FastAPI + WebSocket   │
│   Detection Engine   │                                │      (src/api.py)       │
│  (src/consumer.py)   │                                └───────────┬─────────────┘
└──────────────────────┘                                            │
                                                                    ▼
┌──────────────────────┐      XREADGROUP (audit_writer) ┌─────────────────────────┐
│  DuckDB Audit Store  │ ◀───────────────────────────── │   Live Surveillance     │
│ (src/audit_worker.py)│     Batch Insert + Parquet     │  Dashboard (index.html) │
└──────────────────────┘                                └─────────────────────────┘

Decisões de Engenharia & Algoritmos Online

Desacoplamento via Redis Streams & Consumer Groups: Permite processamento paralelo e independente entre o motor de detecção em tempo real (surveillance_group) e o gravador de trilha de auditoria (audit_writer_group), garantindo entrega sem perda de mensagens (XACK).

Algoritmo de Welford ($O(1)$ de memória): Calcula média móvel, variância e Z-Score dinâmico incrementalmente a cada tick para volume e retorno percentual de preço, eliminando a necessidade de varrer janelas históricas em disco.

Janelas Temporais Deslizantes (Sliding Windows): Utiliza estruturas collections.deque indexadas por (ticker, participant_id) para monitorar o Order-to-Trade Ratio (OTR) em janelas estritas de 3.000 ms, identificando rajadas de ordens seguidas de cancelamento imediato (Spoofing Burst).

Streaming Machine Learning (Half-Space Trees): Modelo não supervisionado da biblioteca river que aprende continuamente a distribuição conjunta de volume logarítmico, oscilação de preço e taxa de cancelamento para pontuar outliers multidimensionais.

Trilha de Auditoria OLAP (DuckDB + Parquet): Persistência em micro-lotes em banco analítico colunar embarcado, com exportação nativa para arquivos .parquet para auditoria regulatória.

🚀 Como Executar Localmente

Pré-requisitos
Python 3.11+
Docker Desktop (para Redis e RedisInsight)

1.Subir a Infraestrutura de Streaming

PowerShell

docker compose up -d
(O painel visual do RedisInsight estará acessível em http://localhost:5540 na porta 6379).

2. Configurar o Ambiente Virtual e Dependências

PowerShellpython -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt

3. Iniciar Todo o Ecossistema (Comando Único)

Execute o orquestrador que inicia simultaneamente a API WebSocket, o Motor de Detecção, o Worker de Auditoria DuckDB e o Simulador de Mercado:

PowerShell

.venv\Scripts\python.exe run_all.py

Acesse http://localhost:8000 no navegador para acompanhar:

Monitoramento Live: Gráfico tick-by-tick, latência de detecção em milissegundos, taxa de aderência ao ground truth e feed de alertas via WebSocket.

Auditoria Histórica (DuckDB): Agregações por tipologia de anomalia, ranking por participante e download imediato da trilha em formato .parquet.

📂 Estrutura do ProjetoArquivo / PastaResponsabilidadedocker-compose.ymlProvisiona Redis 7.2 (com persistência AOF) e RedisInsight.run_all.pyOrquestrador multi-processo com logs unificados e graceful shutdown.src/schemas.pyContratos estritos de eventos (MarketEvent) e alertas (AnomalyAlert) via Pydantic.src/producer.pySimulador assíncrono de Order Book com injeção controlada de anomalias.src/detectors.pyImplementação dos algoritmos de Welford, Sliding Window OTR e Half-Space Trees.src/consumer.pyWorker de baixa latência consumindo market:events e publicando em market:alerts.src/audit_worker.pyConsumidor assíncrono responsável pela persistência em micro-lotes no DuckDB.src/storage.pyCamada de acesso analítico ao DuckDB e exportação colunar Parquet.src/api.pyServidor FastAPI com broadcaster WebSocket e endpoints REST de auditoria.src/static/index.htmlDashboard interativo em tempo real (Tailwind CSS + Chart.js).
---

### 4. Comandos Git para Publicar no GitHub

No terminal do VS Code (dentro da pasta `sentinelstream`), inicialize o repositório e envie para a sua conta do GitHub (crie antes um repositório vazio chamado `sentinel-stream` no GitHub):

```powershell
git init
git add .
git commit -m "feat: complete SentinelStream real-time market surveillance engine with Redis Streams, Welford Z-Score, Half-Space Trees and DuckDB audit trail"
git branch -M main
git remote add origin https://github.com/SEU_USUARIO/sentinel-stream.git
git push -u origin main