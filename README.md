# Monitor All (NeXTSTEP Edition)

*Formerly **DGX Spark Monitor**.*

<p align="center">
  <strong>English</strong> | <a href="README.zh-CN.md">简体中文</a> | <a href="README.zh-TW.md">繁體中文</a>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <img src="https://img.shields.io/badge/Version-v1.5-goldenrod.svg" alt="Version: v1.5">
  <img src="https://img.shields.io/badge/Runtime-Python%203.8%2B%20Stdlib%20%2B%20SQLite3-3776AB.svg" alt="Runtime: Python 3.8+ Stdlib + SQLite3">
  <img src="https://img.shields.io/badge/Hardware-NVIDIA%20DGX%20Spark%20(GB10)%20%2B%20VPS-76B900.svg" alt="Hardware: NVIDIA DGX Spark GB10 + VPS">
</p>

**A zero-dependency, pull-based monitoring dashboard for NVIDIA DGX Spark (GB10) clusters, VPS nodes, and ASUS router proxy health, styled after a classic NeXTSTEP workstation.**

Runs on a Synology NAS or any Linux host using only Python 3.8+ standard library and SQLite3. Installs nothing on the GPU nodes. No Docker, no Node.js, no `pip` packages, and no external CDNs.

---

## 1. Why We Built This

Running a twin NVIDIA DGX Spark cluster (`MSI EdgeXpert` + `ASUS Ascent GX10`, each with 128 GB Unified Memory) creates a specific operational problem. On any given day, the nodes switch between:

- Single-node and dual-node Tensor Parallel (`TP2`) LLM serving via `vLLM` (for example, `Qwen4-35B-A3B` and `DeepSeek-V4.1-Flash-1214`)
- Multi-instance `ComfyUI` video and image pipelines (`:8188`, `:8189`, `:8190`) and `Imagination Studio`
- Reinforcement learning runs (`Isaac Lab`, `MuJoCo`) and ad-hoc GPU compute scripts

Standard monitoring stacks did not fit this environment for four practical reasons:

1. **Unified Memory runs close to the ceiling.** A dual-node 100+ GiB model regularly pushes both DGX Spark nodes to 99–100% Unified Memory utilization. Running resident monitoring agents or browser-heavy dashboards on the GPU nodes adds memory pressure and freezes right when you need telemetry most.
2. **The always-on host is a modest NAS.** Our always-on machine is a Synology DS218+ NAS. Running Prometheus, Grafana, and multiple exporters in Docker containers is heavy to maintain on low-RAM NAS hardware.
3. **Hardware graphs alone miss engine behavior.** Knowing that GPU utilization is 96% does not tell you whether `vLLM` is decoding tokens or stuck in prefill, whether prefix caching is hitting, or which step a `ComfyUI` video render is currently on.
4. **Screenshots need safe privacy defaults.** Sharing cluster status publicly risks leaking local IP addresses, hostnames, ports, file paths, container names, and media prompts.

Our goal was straightforward: build a single-binary-feel Python monitor that stays on the NAS, pulls complete hardware and engine state over SSH without installing anything on the Sparks, records experiment history in SQLite, and stays readable at a glance.

---

## 2. How It Works (Architecture)

```mermaid
flowchart LR
    NAS["Synology NAS / Linux Host\nserver.py (Stdlib + SQLite3)"]
    Browser["Web Browser\nstatic/index.html (NeXTSTEP UI)"]
    SP1["DGX Spark Node 1 (sp1)\nLAN / Tailscale Failover"]
    SP2["DGX Spark Node 2 (sp2)\nLAN / Tailscale Failover"]
    VPS["VPS Node\nXray · SSH Scanners · Fail2ban"]
    RTR["ASUS Router\nfancyss Health · ICMP Ping"]

    NAS -- "SSH ControlMaster\n(1 multiplexed probe / 15s)" --> SP1
    NAS -- "SSH ControlMaster\n(1 multiplexed probe / 15s)" --> SP2
    NAS -- "Forced-Command SSH\n(vps-monitor-probe.sh)" --> VPS
    NAS -- "Forced-Command SSH\n(router-monitor-probe.sh)" --> RTR
    Browser -- "GET /api/overview · /api/metrics\nGET /api/vps/summary · /api/vps/metrics\n/api/sessions & /api/schedules" --> NAS
```

Every 15 seconds, a background poller thread runs one multiplexed SSH command per node in parallel:

1. **System & GPU Snapshot:** Collects `hostname`, `uptime`, `/proc/loadavg`, `nvidia-smi` GPU telemetry (temperature, utilization, power, clock) and per-PID compute memory, `free -m`, `df -BG /`, `/sys/class/thermal`, `docker ps`, and the top 45 processes by RSS.
2. **Dynamic vLLM Metrics Scrape:** Extracts `--port` directly from live `vllm` process arguments, probes `http://127.0.0.1:<port>/metrics`, verifies Prometheus `^vllm:` output, and filters the 17 metrics needed for throughput, latency, cache, and speculative decoding calculations.
3. **Embedded Multi-Instance ComfyUI & Studio Probe:** Runs a compact base64-encoded Python snippet on the Spark that discovers running ComfyUI processes via `ps` and `/proc/<pid>/cwd`, queries `/queue`, `/system_stats`, `/history`, `/internal/logs/raw`, and `/api/userdata?dir=workflows`, and also checks Imagination Studio (`:7870/api/jobs`).
4. **State Persistence & Caching:** Saves hardware samples to a 7-day SQLite ring (`samples`), tracks workload start/end times and peak resource usage (`sessions`), pre-compresses `/api/overview` with Gzip + ETag, and serves everything from memory.

---

## 3. Step-by-Step Build History (Why & How Each Stage Happened)

We did not write `server.py` (3,699 lines) and `static/index.html` (3,900 lines) at once. The monitor grew in five clear stages, each driven by a concrete operational bottleneck.

### Stage 1 (`v0.1` · ~1,242 lines): Pull-Based Hardware & Workload Foundation
- **Why:** We needed a reliable view of both Sparks from the NAS without installing agents on the GPU hosts.
- **How:** Built `server.py` with a threaded poller, one remote shell command per node, SQLite tables (`samples`, `sessions`, `schedules`), and a single-file NeXTSTEP web UI (`static/index.html`) with inline SVG charts.
- **Result:** Real-time GPU temp/utilization/power, Unified Memory + swap tracking, automatic workload detection (`vLLM`, `SGLang`, `TensorFold`, `TensorRT-LLM`, `llama.cpp`, `Ollama`, `ComfyUI`, `Isaac Lab`, `MuJoCo`, Docker), and persistent experiment history.

### Stage 2 (`v0.2` · ~1,507 lines): Engine-Level Telemetry (`vLLM` + Media Workflows)
- **Why:** Seeing "vLLM is using 105 GiB" was not enough during tuning runs. We needed live `tok/s`, TTFT, ITL, KV cache usage, prefix cache hit rate, and video render progress.
- **How:** Added `parse_vllm_metrics()` to compute rate deltas between consecutive polls (`generation_tokens_total`, `prompt_tokens_total`, `request_prefill_kv_computed_tokens_sum`, TTFT/ITL averages, and speculative decoding acceptance). Added `parse_video_workflow()` to map rendering logs into a 5-stage progress bar.
- **Result:** The Overview tab gained live **LLM Engine Telemetry** (with a session decode sparkline) and **Video & Media Workflow** panels.

### Stage 3 (`v1.0.0` · ~2,212 lines): NAS Hardening, `ControlMaster`, and Multi-Instance ComfyUI
- **Why:** Running `v0.2` continuously exposed three production problems:
  1. Opening a fresh SSH connection every 15 seconds took 1–2 seconds per poll and flooded `/var/log/auth.log` on the Sparks.
  2. Multiple ComfyUI instances ran concurrently on different ports (`:8188`, `:8190`) with different workflows, models, and `tqdm` progress logs.
  3. Hardcoded node IPs made the repository unsafe to publish, and frequent browser polls wasted NAS CPU.
- **How:**
  - Added **SSH `ControlMaster` multiplexing** (`ControlPersist=300`) with automatic stale-socket cleanup after node reboots.
  - Added **LAN → Tailscale automatic failover** with periodic LAN recovery (300s backoff).
  - Embedded `COMFY_PROBE_PY` to auto-discover every ComfyUI instance, parse workflow graphs (identifying `LTX-2.5`, `MiniMax H3`, `Wan`, `HunyuanVideo`, `Cosmos`, `Qwen-Image`, `Flux`), strip ANSI codes from `tqdm` logs, and deduplicate overlapping `:8190` Studio/ComfyUI entries.
  - Added **in-memory Gzip + ETag (`304 Not Modified`) caching**, 160-point chart downsampling, SQLite WAL mode with passive checkpoints, visibility-aware frontend polling (`document.hidden`), external `config.json`, and **Privacy Mode**.
- **Result:** Cut poll latency by roughly 8–10x, kept NAS CPU load minimal, and made the codebase clean enough to open-source as `v1.0.0`.

### Stage 4 (`v1.0.1` · ~2,245 lines): Dual-Node TP2 `DeepSeek-V4.1-Flash` Fix
- **Why:** When we switched our local AI from single-node `Qwen4-35B-A3B` (`:18301`) to dual-node TP2 `DeepSeek-V4.1-Flash-1214` (`:18401`, container `dsv41-surgical-v3`), the dashboard broke in three distinct ways:
  1. **LLM Engine Telemetry showed `NO ENGINE`** because the probe only checked hardcoded ports `18301 8000 8001 30000`.
  2. **The model appeared as `dsv41-surgical-v3` instead of `DeepSeek-V4.1-Flash-1214`** because `--served-model-name` listed two aliases (`dsv41-surgical-v3` and `DeepSeek-V4.1-Flash-1214`), and the old parser picked the first string longer than 10 characters.
  3. **Both nodes showed a duplicate `OTHER · Docker` card** because container `dsv41-surgical-v3` did not match the static keyword list (`vllm`, `qwen`, `deepseek`, etc.).
- **How:**
  - Replaced the static port loop with dynamic `--port` extraction from live `vllm` processes (plus fallback ports `18401 18301 8000 8001 30000`) and verified `^vllm:` in the `/metrics` payload before exiting the loop.
  - Replaced length-only alias selection with deterministic ranking (prefers `org/model` slash → known model family → mixed/uppercase canonical name → length).
  - Matched Docker containers against all `--served-model-name` aliases, added `TP2` and `rank 1 worker` labels for `--headless` worker nodes, and renamed the UI footer label from `DFlash` to `Spec`.
- **Result:** Switching models or ports now updates both node cards and live LLM telemetry automatically, with zero duplicate container entries.

### Stage 5 (`v1.5` · Monitor All): VPS, Router, Security Telemetry & NeXTSTEP Visual Redesign
- **Why:** Operating the Sparks alongside an overseas VPS proxy and ASUS router meant checking separate tools for Xray health, `fancyss` failover status, router-to-VPS latency, SSH brute-force activity, Fail2ban bans, and monthly plan-rate cost estimates.
- **How:**
  - Renamed the dashboard to **Monitor All** and added a **VPS** scope tab backed by read-only forced-command SSH probes (`probes/vps-monitor-probe.sh`, `probes/router-monitor-probe.sh`, `probes/vps-fail2ban-probe.sh`, and `probes/vps-xray-egress-probe.sh`).
  - Added **SSH Scanner & Fail2ban** telemetry with aggregate journal statistics and recent Ban/Unban events (no raw logs sent to the browser).
  - Added **Xray**, **`fancyss` health**, **router ICMP latency**, **CPU usage sampling & persistence**, and a **plan-rate estimated charge** breakdown (no cloud API key required).
  - Added the **Hardware Telemetry** CPU chart and redesigned the VPS and DGX Sparks views with NeXTSTEP visual diagrams, charts, and `sing-box` labels.
- **Result:** One zero-dependency dashboard now covers the DGX Spark cluster, VPS, and router link with read-only probes. See [`probes/README.md`](probes/README.md) for probe setup details.

---

## 4. What We Learned (Engineering Nuances & Traps)

These lessons came directly from real failures observed while operating the cluster:

1. **Do not hardcode service ports when `ps` already contains `--port`.**
   Hardcoding `:18301` worked for one model and broke immediately on the next. Discovering the active port from the process list first—and keeping common ports as fallbacks—eliminates an entire class of silent blind spots.
2. **Beware of probe self-observation in `ps`.**
   During Stage 4 testing, our new `awk '/vllm serve/'` command inside the SSH probe appeared in the remote `ps` output itself. The workload detector then matched our own SSH probe and created a phantom `"vLLM Model"` job with `elapsed: 00:00`. Using the classic bracketed regex (`/[v]llm serve|[v]llm\.entrypoints/`) plus filtering `===vllm_metrics===` in Python fixed it completely.
3. **Validate payload content, not just non-empty HTTP responses.**
   Earlier code broke out of the port loop on `[ -n "$out" ]`. If another web service listens on `:8000` and returns an HTML 404 page for `/metrics`, the probe stops early and misses the real vLLM port. Checking `grep -q '^vllm:'` ensures only a genuine vLLM metrics endpoint terminates the loop.
4. **Monitor `MemAvailable` and `swap` alongside GPU memory on Unified Memory hardware.**
   On NVIDIA GB10, CPU and GPU share the same 128 GB pool. A node can report stable GPU compute allocation while `MemAvailable` drops below 1 GiB and swap climbs. Showing both Unified Memory and swap on the main card catches memory pressure before OOM kills a long run.
5. **Multiplexed SSH (`ControlMaster`) is a better fit than resident agents on small clusters.**
   You avoid maintaining daemon versions on GPU nodes, keep zero extra footprint on the compute hosts, and still achieve sub-second polls once the control socket is warm. Always include automatic stale-socket removal so a node reboot does not leave a dead control socket behind.
6. **Keep monitoring read-only and separate from power/control actions.**
   Separating telemetry (this tool) from node control avoids accidental reboots or stops from an open browser tab, while SQLite still gives you editable experiment notes and scheduling.
7. **Synology NAS deployment details matter.**
   Standard-library Python avoids broken package upgrades across DSM updates. Pre-compressing JSON in memory with ETag `304` keeps browser refreshes near-zero cost, WAL mode with `busy_timeout=15000` prevents database lock errors during concurrent reads, and SFTP may be disabled (plain `ssh host 'cat > file'` always works).

---

## 5. What We Achieved

- **Zero-dependency footprint:** Only two core files ([`server.py`](server.py) and [`static/index.html`](static/index.html)), running on Python 3.8+ stdlib and SQLite3.
- **Proven continuous operation on Synology DS218+:** Verified across `41,000+` telemetry samples (`93+` continuous hours) and `280+` automatically tracked experiment sessions in SQLite with automatic 7-day retention pruning.
- **Full visibility across modern AI workloads:**
  - Single-node and multi-node `TP2` `vLLM` telemetry (`decode tok/s`, `prefill tok/s`, concurrency, KV cache %, prefix cache hit %, TTFT, ITL, speculative decoding)
  - Multi-instance `ComfyUI` graph, model, and live `tqdm` step inspection + `Imagination Studio` job tracking
  - Automatic detection of `SGLang`, `TensorFold`, `TensorRT-LLM`, `llama.cpp`, `Ollama`, `Isaac Lab`, `MuJoCo`, and Docker workloads
- **Clean human interface:** Authentic NeXTSTEP light and dark themes, one-click **Privacy Mode** for public sharing, visibility-aware polling, and resilient LAN/Tailscale connectivity.

---

## 6. Quick Start

### 1. Clone on Your NAS or Linux Host
```bash
git clone https://github.com/jeff-defuser/Monitor-All.git
cd Monitor-All
```

### 2. Configure Your Nodes
```bash
cp config.example.json config.json
```
Edit `config.json` with each node's LAN IP (`ip`), optional Tailscale IP (`ts_ip`), SSH username (`user`), and SSH private key path (`ssh_key`). Confirm passwordless SSH works from the monitoring host to each Spark node:
```bash
ssh -i ~/.ssh/id_ed25519 user@<node-ip> hostname
```

### 3. Start the Server
```bash
./spark-monitor-ctl.sh start
./spark-monitor-ctl.sh status
```
Open `http://<monitor-host>:8765/` in your browser.

---

## 7. Configuration

`config.json` (gitignored) sets default options. Environment variables override file values:

| Env Var | Default | Description |
| --- | --- | --- |
| `SPARK_MON_CONFIG` | `./config.json` | Path to JSON configuration file |
| `SPARK_MON_HOST` | `0.0.0.0` | HTTP listen address |
| `SPARK_MON_PORT` | `8765` | HTTP listen port |
| `SPARK_MON_INTERVAL` | `15` | Poll interval in seconds |
| `SPARK_MON_SSH_KEY` | `~/.ssh/id_ed25519` | SSH private key path |
| `SPARK_MON_RETENTION_DAYS` | `7` | SQLite telemetry retention window (days) |
| `SPARK_MON_SSH_MUX_DIR` | System temp dir | Directory for SSH `ControlMaster` sockets |

### Running on Boot
- **Synology NAS (DSM):** Control Panel → Task Scheduler → Create → Triggered Task → User-defined script (Boot-up):
  ```sh
  /path/to/Monitor-All/spark-monitor-ctl.sh start
  ```
- **Linux (`systemd`):** Create a service running `python3 /path/to/Monitor-All/server.py` with `Restart=on-failure`.

---

## 8. API Endpoints

| Method & Path | Description |
| --- | --- |
| `GET /` | Dashboard UI (Gzip + ETag cached) |
| `GET /api/overview` | Live node telemetry, workloads, vLLM metrics, and ComfyUI/Studio state (Gzip + ETag) |
| `GET /api/metrics?hours=6` | Downsampled historical time-series (`0.25`–`168` hours, max 160 points/node) |
| `GET /api/vps/summary` | Live VPS, Xray, SSH scanner, Fail2ban, router `fancyss`, and estimated charge summary |
| `GET /api/vps/metrics` | Historical VPS time-series metrics |
| `GET / POST / PATCH / DELETE /api/sessions` | Experiment history log (auto-tracked + manual notes/tags) |
| `GET / POST / PATCH / DELETE /api/schedules` | Cluster schedule planner |
| `POST /api/poll` | Trigger an immediate out-of-cycle poll |
| `GET /healthz` | Lightweight health check (`uptime_s`, `poll_ms`, `nodes_online`) |

---

## 9. Repository Layout

```text
Monitor-All/
├── server.py               # Poller, SSH probe, parsers, SQLite persistence, HTTP API
├── static/
│   └── index.html          # Single-file NeXTSTEP UI (DGX Sparks & VPS tabs, SVG charts, Privacy Mode)
├── probes/                 # Read-only forced-command SSH probes & setup guide for VPS/router
│   ├── README.md
│   ├── router-monitor-probe.sh
│   ├── vps-fail2ban-probe.sh
│   ├── vps-monitor-probe.sh
│   └── vps-xray-egress-probe.sh
├── spark-monitor-ctl.sh    # Start / stop / restart / status wrapper with log rotation
├── config.example.json     # Template configuration (copy to config.json)
├── README.md               # English documentation
├── README.zh-CN.md         # Simplified Chinese documentation
├── README.zh-TW.md         # Traditional Chinese documentation
└── LICENSE                 # MIT License
```

---

## License

MIT — see [LICENSE](LICENSE).
