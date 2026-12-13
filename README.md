# DGX Spark Monitor (NeXTSTEP Vibe)

A zero-dependency, NAS/Linux-hosted monitoring dashboard for NVIDIA DGX Spark (GB10) clusters, styled with a classic NeXTSTEP workstation aesthetic.

Runs on Python 3.8+ standard library + SQLite3—no Node, no Docker, no pip packages required.

## Highlights

- **NeXTSTEP Workstation UI** — Crisp beveled wells, titlebars, monospace telemetry, zero external CDN dependencies, and a built-in **Privacy Mode** toggle for safe screenshots.
- **Multi-Instance ComfyUI Workflow Inspector** — Automatically discovers all running ComfyUI instances on any port (`:8188`, `:8190`, etc.), parses live `/queue`, `/history`, `/internal/logs/raw`, and saved workflows, and displays:
  - Active workflow & model pills (UNET / Transformer, LoRA, CLIP, VAE, Upscaler, TAEHV)
  - 5-stage pipeline (`Load → Encode → Sample → Decode → Save`)
  - Live `tqdm` step progress, `s/it` speed, ETA, and log tail
  - Instance switcher tabs (`Auto`, per-port ComfyUI, and Imagination Studio)
- **LLM Engine Telemetry (vLLM)** — Live decode/prefill `tok/s` sparkline, concurrency (`running / waiting`), KV cache occupancy, prefix cache hit rate, TTFT/ITL, and speculative decoding acceptance stats.
- **Workload Auto-Detection & Experiment History** — Automatically tracks vLLM, SGLang, TensorFold, TensorRT-LLM, llama.cpp, Ollama, ComfyUI, RL training (Isaac Lab, MuJoCo/MJX), and Docker containers into SQLite with peak VRAM/RAM/temperature tracking, plus a built-in **Schedule** planner.
- **Fast & Resilient Polling**
  - **SSH ControlMaster multiplexing** (`ControlPersist=300`) cuts poll latency ~8–10x and avoids spamming `auth.log`.
  - **Automatic LAN → Tailscale failover** with periodic LAN recovery.
  - **In-memory Gzip + ETag (`304 Not Modified`) caching** for `/api/overview`, `/api/metrics`, and `index.html`.
  - **Visibility-aware frontend polling** pauses background tabs and refreshes immediately on focus.

## Quick Start

1. Clone the repository on your NAS or monitoring host:
   ```bash
   git clone https://github.com/jeff-defuser/dgx-spark-monitor.git
   cd dgx-spark-monitor
   ```

2. Create your `config.json` from the example:
   ```bash
   cp config.example.json config.json
   ```
   Edit `config.json` with your DGX Spark node IPs, optional Tailscale IPs (`ts_ip`), SSH usernames, and SSH key path. Make sure passwordless SSH works from the monitoring host to each node.

3. Start the server:
   ```bash
   ./spark-monitor-ctl.sh start
   ```
   Open `http://<host>:8765/` in your browser.

## Configuration

`config.json` (gitignored) controls all settings. Environment variables override config values:

| Env Var | Default | Description |
| --- | --- | --- |
| `SPARK_MON_CONFIG` | `./config.json` | Path to JSON configuration file |
| `SPARK_MON_HOST` | `0.0.0.0` | Listen address |
| `SPARK_MON_PORT` | `8765` | HTTP port |
| `SPARK_MON_INTERVAL` | `15` | Poll interval in seconds |
| `SPARK_MON_SSH_KEY` | `~/.ssh/id_ed25519` | SSH private key path |
| `SPARK_MON_RETENTION_DAYS` | `7` | SQLite telemetry retention window |

## API Endpoints

- `GET /` — Dashboard UI (Gzip + ETag cached)
- `GET /api/overview` — Live node telemetry, workloads, LLM metrics, and ComfyUI/Studio workflows (Gzip + ETag)
- `GET /api/metrics?hours=6` — Downsampled historical time-series (`0.25`–`168` hours)
- `GET / POST / PATCH / DELETE /api/sessions` — Experiment history log
- `GET / POST / PATCH / DELETE /api/schedules` — Cluster schedule planner
- `POST /api/poll` — Trigger an immediate poll
- `GET /healthz` — Lightweight health & latency check

## Running on Boot

- **Synology NAS (DSM):** Control Panel → Task Scheduler → Create → Triggered Task → User-defined script (Boot-up):
  ```sh
  /path/to/dgx-spark-monitor/spark-monitor-ctl.sh start
  ```
- **Linux (systemd):** Create a unit calling `python3 /path/to/dgx-spark-monitor/server.py` with `Restart=on-failure`.

## License

MIT
