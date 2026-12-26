# Monitor All（NeXTSTEP 風格）

*原名 **DGX Spark Monitor**。*

<p align="center">
  <a href="README.md">English</a> | <a href="README.zh-CN.md">简体中文</a> | <strong>繁體中文</strong>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <img src="https://img.shields.io/badge/Version-v1.5-goldenrod.svg" alt="Version: v1.5">
  <img src="https://img.shields.io/badge/Runtime-Python%203.8%2B%20Stdlib%20%2B%20SQLite3-3776AB.svg" alt="Runtime: Python 3.8+ Stdlib + SQLite3">
  <img src="https://img.shields.io/badge/Hardware-NVIDIA%20DGX%20Spark%20(GB10)%20%2B%20VPS-76B900.svg" alt="Hardware: NVIDIA DGX Spark GB10 + VPS">
</p>

**專為 NVIDIA DGX Spark（GB10）叢集、VPS 節點與 ASUS 路由器代理健康狀態設計的零相依拉取式監控儀表板，介面採用經典 NeXTSTEP 工作站風格。**

本程式可直接執行於 Synology NAS 或任何 Linux 伺服器，僅使用 Python 3.8+ 標準函式庫與 SQLite3。GPU 節點上無需安裝任何常駐代理程式。不需要 Docker、Node.js、`pip` 第三方套件或外部 CDN。

---

## 1. 為什麼要做這個專案

日常維運雙節點 NVIDIA DGX Spark 叢集（`MSI EdgeXpert` + `ASUS Ascent GX10`，單機配備 128 GB 統一記憶體）時，節點會頻繁切換不同類型的高負載任務：

- 透過 `vLLM` 執行單機或雙機張量平行（`TP2`）大型語言模型推論（例如 `Qwen4-35B-A3B` 與 `DeepSeek-V4.1-Flash-1214`）
- 多執行個體 `ComfyUI` 影片與影像生成管線（`:8188`、`:8189`、`:8190`）及 `Imagination Studio`
- 強化學習訓練任務（`Isaac Lab`、`MuJoCo`）與臨時 GPU 運算腳本

傳統監控架構（例如 Prometheus + Grafana + 各種 exporter）在這個環境中存在四個實際限制：

1. **統一記憶體經常接近滿載。** 執行 100+ GiB 雙機模型時，兩台 DGX Spark 的統一記憶體使用率常會維持在 99%–100%。若在 GPU 節點本機安裝常駐採集程式或執行瀏覽器介面，不僅會消耗珍貴記憶體，還會在最需要排查問題時一併失去回應。
2. **長期開機的主機是低規格 NAS。** 我們用來 24 小時待命的主機是一台 Synology DS218+ NAS。在低記憶體 NAS 上維護一整套 Docker 監控堆疊、時序資料庫與相依套件升級，維運負擔過重。
3. **只看硬體曲線無法掌握推論引擎狀態。** 單憑 GPU 使用率 96%，無法判斷 `vLLM` 正在穩定輸出 token 還是停在 prefill 階段，也看不到前綴快取命中率或 `ComfyUI` 影片算圖的即時步數。
4. **公開截圖需要安全的預設隱私保護。** 分享叢集狀態時，畫面上的區域網路 IP、主機名稱、連接埠、檔案路徑、容器名稱與媒體提示詞都容易不小心外洩。

因此我們的目標很明確：打造一套部署在 NAS 上的純 Python 輕量監控程式，透過 SSH 主動拉取完整的硬體與推論引擎狀態，不在 Spark 節點安裝任何常駐程式，以 SQLite 保存實驗歷史，並提供一目了然且可安全截圖的介面。

---

## 2. 系統如何運作（架構設計）

```mermaid
flowchart LR
    NAS["Synology NAS / Linux 伺服器\nserver.py（Python 標準函式庫 + SQLite3）"]
    Browser["瀏覽器\nstatic/index.html（NeXTSTEP 介面）"]
    SP1["DGX Spark 節點 1 (sp1)\n區域網路 / Tailscale 自動容錯轉移"]
    SP2["DGX Spark 節點 2 (sp2)\n區域網路 / Tailscale 自動容錯轉移"]
    VPS["VPS 節點\nXray · SSH 掃描統計 · Fail2ban"]
    RTR["ASUS 路由器\nfancyss 健康 · ICMP 延遲"]

    NAS -- "SSH ControlMaster\n（每 15 秒 1 次多工探測）" --> SP1
    NAS -- "SSH ControlMaster\n（每 15 秒 1 次多工探測）" --> SP2
    NAS -- "受限指令 SSH\n（vps-monitor-probe.sh）" --> VPS
    NAS -- "受限指令 SSH\n（router-monitor-probe.sh）" --> RTR
    Browser -- "GET /api/overview · /api/metrics\nGET /api/vps/summary · /api/vps/metrics\n/api/sessions 與 /api/schedules" --> NAS
```

背景輪詢執行緒每隔 15 秒會針對每個節點平行執行一條多工複用的 SSH 探測指令：

1. **系統與 GPU 快照：** 一次收集 `hostname`、`uptime`、`/proc/loadavg`、`nvidia-smi` GPU 指標（溫度、使用率、功耗、時脈）與各 PID 計算記憶體用量、`free -m`、`df -BG /`、`/sys/class/thermal`、`docker ps`，以及依 RSS 排序的前 45 個背景程式。
2. **vLLM 指標動態擷取：** 直接從執行中的 `vllm` 程式命令列擷取 `--port`，探測 `http://127.0.0.1:<port>/metrics`，確認回傳內容包含 Prometheus `^vllm:` 指標後，只保留計算吞吐量、延遲、快取與推測解碼所需的 17 項核心指標。
3. **內嵌多執行個體 ComfyUI 與 Studio 探測：** 在遠端 Spark 上執行一段經 Base64 編碼的精簡 Python 腳本，透過 `ps` 與 `/proc/<pid>/cwd` 自動探索所有 ComfyUI 執行個體，查詢 `/queue`、`/system_stats`、`/history`、`/internal/logs/raw` 與 `/api/userdata?dir=workflows`，並同步檢查 Imagination Studio（`:7870/api/jobs`）。
4. **狀態寫入與記憶體快取：** 將硬體採樣寫入保留 7 天的 SQLite 環形資料表（`samples`），自動記錄各工作負載的起訖時間與峰值資源用量（`sessions`），並在記憶體中預先壓縮 `/api/overview` 的 Gzip 回應與 ETag。

---

## 3. 開發歷程：每一步為什麼做、怎麼做

`server.py`（3,699 行）與 `static/index.html`（3,900 行）不是一次寫成，而是隨著實際維運遇到的瓶頸，分五個階段逐步演進而來。

### 第一階段（`v0.1` · 約 1,242 行）：拉取式硬體監控與工作負載紀錄基礎
- **為什麼做：** 需要在不在 GPU 節點安裝任何代理程式的前提下，從 NAS 持續掌握兩台 Spark 的資源用量與執行歷史。
- **怎麼做：** 實作多執行緒 SSH 輪詢器 `server.py`，建立三張 SQLite 資料表（`samples`、`sessions`、`schedules`），並以單一檔案 `static/index.html` 實作內嵌 SVG 折線圖與 NeXTSTEP 介面。
- **成果：** 完成 GPU 溫度/使用率/功耗、統一記憶體與 Swap 即時監控、常見工作負載自動偵測（`vLLM`、`SGLang`、`TensorFold`、`TensorRT-LLM`、`llama.cpp`、`Ollama`、`ComfyUI`、`Isaac Lab`、`MuJoCo`、Docker 容器）以及持久化實驗紀錄。

### 第二階段（`v0.2` · 約 1,507 行）：深入引擎層遙測（`vLLM` + 媒體工作流程）
- **為什麼做：** 在調校推論引擎時，只看到「vLLM 佔用 105 GiB」並不足夠。我們需要即時的 decode/prefill `tok/s`、TTFT、ITL、KV Cache 佔用率、前綴快取命中率以及影片算圖進度。
- **怎麼做：** 加入 `parse_vllm_metrics()`，計算連續兩次輪詢之間的計數器差值以得出即時速率（`generation_tokens_total`、`prompt_tokens_total`、`request_prefill_kv_computed_tokens_sum`、TTFT/ITL 平均與推測解碼接受率）；加入 `parse_video_workflow()` 將算圖日誌對應為 5 階段進度條。
- **成果：** 概覽頁新增 **LLM Engine Telemetry**（附帶工作階段生成速率迷你折線圖）與 **Video & Media Workflow** 兩個面板。

### 第三階段（`v1.0.0` · 約 2,212 行）：NAS 正式環境加固、`ControlMaster` 與多執行個體 ComfyUI
- **為什麼做：** 持續執行 `v0.2` 後浮現三個實務問題：
  1. 每 15 秒重新建立一次 SSH 連線需要 1–2 秒，且不斷洗版兩台 Spark 的 `/var/log/auth.log`。
  2. 節點上會同時跑多個不同連接埠的 ComfyUI 執行個體（`:8188`、`:8190`），各自載入不同模型並輸出 `tqdm` 進度條。
  3. 寫死在程式碼中的節點 IP 不利於公開分享，且多個瀏覽器分頁輪詢會浪費 NAS CPU 效能。
- **怎麼做：**
  - 導入 **SSH `ControlMaster` 連線多工**（`ControlPersist=300`），並在節點重開機導致控制 socket 失效時自動清除重連。
  - 導入 **區域網路 → Tailscale 自動容錯轉移**，切換至 Tailscale 後每 300 秒自動探測區域網路是否恢復。
  - 內嵌 `COMFY_PROBE_PY`，自動探索所有 ComfyUI 執行個體、解析節點圖（辨識 `LTX-2.5`、`MiniMax H3`、`Wan`、`HunyuanVideo`、`Cosmos`、`Qwen-Image`、`Flux`）、清除 `tqdm` 日誌中的 ANSI 控制碼，並移除 `:8190` 與 Studio 重疊的歷史項目。
  - 加入 **記憶體內 Gzip + ETag（`304 Not Modified`）快取**、160 點圖表降採樣、SQLite WAL 模式與被動檢查點、依 `document.hidden` 自動暫停的背景分頁輪詢、獨立設定檔 `config.json` 及一鍵 **Privacy Mode（隱私模式）**。
- **成果：** 輪詢延遲降低約 8–10 倍，NAS 資源佔用極低，程式碼整理至可正式開源的 `v1.0.0` 水準。

### 第四階段（`v1.0.1` · 約 2,245 行）：切換雙機 TP2 `DeepSeek-V4.1-Flash` 的實戰修正
- **為什麼做：** 當我們將本機 AI 模型從單機 `Qwen4-35B-A3B`（連接埠 `:18301`）切換為雙機 TP2 `DeepSeek-V4.1-Flash-1214`（連接埠 `:18401`、容器名稱 `dsv41-surgical-v3`）時，儀表板立刻出現三個問題：
  1. **LLM Engine Telemetry 顯示 `NO ENGINE`**：因為遠端探測腳本只檢查寫死的連接埠 `18301 8000 8001 30000`，完全漏掉了 `:18401`。
  2. **畫面只顯示 `dsv41-surgical-v3`，看不到 `DeepSeek` 名稱**：因為啟動參數帶了兩個別名 `--served-model-name dsv41-surgical-v3 DeepSeek-V4.1-Flash-1214`，舊解析邏輯直接挑第一個長度超過 10 字元的字串，選中了內部代號而非正式模型名稱。
  3. **兩台節點都多出一筆重複的 `OTHER · Docker` 項目**：因為容器名稱 `dsv41-surgical-v3` 不在靜態關鍵字清單（`vllm`、`qwen`、`deepseek` 等）內，未能合併至 vLLM 工作負載。
- **怎麼做：**
  - 改為優先從執行中的 `vllm` 程式參數動態擷取 `--port`，再嘗試預設備用連接埠（`18401 18301 8000 8001 30000`），且必須在 `/metrics` 回應中確認出現 `^vllm:` 才結束迴圈。
  - 將別名選擇改為確定性排序（優先含 `/` 的儲存庫名稱 → 已知模型家族名稱 → 含大寫字母的正式命名 → 字串長度）。
  - 容器比對改為同時檢查所有 `--served-model-name` 別名；為 `--headless` 工作節點補上 `TP2` 與 `rank 1 worker` 資訊；並將前端頁尾標籤 `DFlash` 改為通用的 `Spec`。
- **成果：** 之後切換任何模型或連接埠，節點卡片與即時 LLM 遙測都會自動更新且不再產生重複容器項目。

### 第五階段（`v1.5` · Monitor All）：VPS、路由器、安全遙測與 NeXTSTEP 視覺重構
- **為什麼做：** 同時維運 Spark 叢集、海外 VPS 代理與 ASUS 路由器後，需要將 Xray 狀態、`fancyss` 容錯轉移、路由器至 VPS 延遲、SSH 掃描與 Fail2ban 封鎖以及依方案估算的費用集中在同一個介面。
- **怎麼做：**
  - 將專案更名為 **Monitor All**，新增 **VPS** 分頁，並搭配唯讀受限 SSH 探測腳本（`probes/vps-monitor-probe.sh`、`probes/router-monitor-probe.sh`、`probes/vps-fail2ban-probe.sh`、`probes/vps-xray-egress-probe.sh`）。
  - 新增 **SSH 掃描與 Fail2ban** 面板，僅回傳彙總統計與近期封鎖/解除封鎖事件（不傳送原始日誌至瀏覽器）。
  - 新增 **Xray**、**`fancyss` 健康檢查**、**路由器 ICMP 延遲**、**CPU 使用率採樣與持久化**，以及不需雲端 API Key 的**依方案費率估算費用**。
  - 新增 **Hardware Telemetry** CPU 圖表，並以 NeXTSTEP 風格重繪 VPS 與 DGX Sparks 頁面圖表及 `sing-box` 標籤。
- **成果：** 以同一個零相依儀表板統一監控 DGX Spark 叢集、VPS 與路由器連線。探測腳本部署方式請參閱 [`probes/README.md`](probes/README.md)。

---

## 4. 我們學到的經驗與踩過的陷阱

以下幾點均來自叢集實際運作與除錯過程：

1. **既然 `ps` 裡已經有 `--port`，就不要寫死服務連接埠。**
   寫死 `:18301` 只適用單一模型，一換連接埠就會靜默失效。先從執行中程式動態讀取連接埠，再以常見連接埠作為備援，才能避免切換模型時失明。
2. **小心探測指令在 `ps` 中偵測到自己。**
   第四階段測試時，SSH 探測指令裡新增的 `awk '/vllm serve/'` 本身出現在遠端 `ps` 清單中，導致工作負載偵測器誤把監控自己的 SSH 指令識別成一個幽靈 `"vLLM Model"`（執行時間 `00:00`）。改用經典的方括號正規表示式（`/[v]llm serve|[v]llm\.entrypoints/`），並在 Python 解析端過濾含 `===vllm_metrics===` 的項目後，徹底解決了自我偵測問題。
3. **驗證回傳內容本身，而不只檢查 HTTP 回應非空。**
   舊版腳本看到 `[ -n "$out" ]` 就跳出連接埠迴圈。若本機剛好有其他服務監聽 `:8000` 並回傳一段 HTML 404 頁面，探測便會提前結束並錯過真正的 vLLM 連接埠。改用 `grep -q '^vllm:'` 可確保只有真正的 vLLM 指標端點才會命中。
4. **在統一記憶體硬體上，必須同時監看 `MemAvailable` 與 `swap`。**
   NVIDIA GB10 的 CPU 與 GPU 共用同一個 128 GB 記憶體池。有時 GPU 計算記憶體配置看來穩定，但系統可用記憶體已跌破 1 GiB 且開始使用 Swap。在節點主卡片上同時呈現統一記憶體與 Swap，能在 OOM 中斷長跑任務前及早察覺壓力。
5. **小型 AI 叢集採用 SSH `ControlMaster` 拉取優於本機常駐代理。**
   GPU 節點完全零安裝、零額外記憶體負擔，也不必跨節點維護代理程式版本；連線多工預熱後即可達到亞秒級輪詢。實作時務必加入過期 socket 自動清理，避免節點重開機後殘留無效控制檔。
6. **監控介面保持唯讀，與電源或啟停控制分離。**
   將日常長開的監控儀表板與關機/重啟操作切開，能避免誤點中斷數小時的推論或訓練任務，同時仍可透過本機 SQLite 管理實驗筆記與排程。
7. **Synology NAS 部署的實務細節。**
   只依賴 Python 標準函式庫可避免 DSM 更新後第三方套件損壞；記憶體預壓縮 Gzip 搭配 ETag `304` 讓瀏覽器更新幾乎不耗 NAS CPU；SQLite WAL 模式加上 `busy_timeout=15000` 可避免並行讀寫鎖表；若 NAS 停用 SFTP，改用 `ssh host 'cat > file'` 管線傳輸同樣可靠。

---

## 5. 目前達成的成果

- **徹底零外部相依：** 核心程式僅兩個檔案（[`server.py`](server.py) 與 [`static/index.html`](static/index.html)），僅需 Python 3.8+ 標準函式庫與 SQLite3。
- **Synology DS218+ 連續實測驗證：** 已穩定累積超過 `41,000+` 筆硬體遙測樣本（連續運作 `93+` 小時），自動追蹤 `280+` 次實驗工作階段，並自動維護 7 天歷史資料視窗。
- **完整涵蓋現代本機 AI 工作負載：**
  - 單機與雙機 `TP2` `vLLM` 即時引擎遙測（decode/prefill `tok/s`、並行數、KV Cache 佔用率、前綴快取命中率、TTFT、ITL、推測解碼統計）
  - 多執行個體 `ComfyUI` 節點圖、載入模型清單與 `tqdm` 即時步數解析，加上 `Imagination Studio` 任務追蹤
  - 自動偵測 `SGLang`、`TensorFold`、`TensorRT-LLM`、`llama.cpp`、`Ollama`、`Isaac Lab`、`MuJoCo` 與 Docker 容器
- **清楚俐落的使用者介面：** 經典 NeXTSTEP 淺色/深色主題、一鍵 **隱私模式** 安全截圖、分頁可見度感知輪詢，以及區域網路/Tailscale 自動容錯。

---

## 6. 快速開始

### 1. 在 NAS 或 Linux 伺服器複製儲存庫
```bash
git clone https://github.com/jeff-defuser/Monitor-All.git
cd Monitor-All
```

### 2. 設定節點資訊
```bash
cp config.example.json config.json
```
編輯 `config.json`，填入各節點的區域網路 IP（`ip`）、選填的 Tailscale IP（`ts_ip`）、SSH 使用者名稱（`user`）與私鑰路徑（`ssh_key`）。先確認監控主機能以無密碼 SSH 連線至每個 Spark 節點：
```bash
ssh -i ~/.ssh/id_ed25519 user@<node-ip> hostname
```

### 3. 啟動伺服器
```bash
./spark-monitor-ctl.sh start
./spark-monitor-ctl.sh status
```
以瀏覽器開啟 `http://<monitor-host>:8765/`。

---

## 7. 設定說明

`config.json`（已列入 `.gitignore`）負責保存預設設定，環境變數可覆寫設定檔中的數值：

| 環境變數 | 預設值 | 說明 |
| --- | --- | --- |
| `SPARK_MON_CONFIG` | `./config.json` | JSON 設定檔路徑 |
| `SPARK_MON_HOST` | `0.0.0.0` | HTTP 監聽位址 |
| `SPARK_MON_PORT` | `8765` | HTTP 監聽連接埠 |
| `SPARK_MON_INTERVAL` | `15` | 輪詢間隔（秒） |
| `SPARK_MON_SSH_KEY` | `~/.ssh/id_ed25519` | SSH 私鑰路徑 |
| `SPARK_MON_RETENTION_DAYS` | `7` | SQLite 遙測資料保留天數 |
| `SPARK_MON_SSH_MUX_DIR` | 系統暫存目錄 | SSH `ControlMaster` socket 存放目錄 |

### 開機自動啟動
- **Synology NAS（DSM）：** 控制台 → 任務排程表 → 新增 → 觸發的任務 → 使用者定義的指令碼（開機）：
  ```sh
  /path/to/Monitor-All/spark-monitor-ctl.sh start
  ```
- **Linux（`systemd`）：** 建立服務單元執行 `python3 /path/to/Monitor-All/server.py`，並設定 `Restart=on-failure`。

---

## 8. API 端點一覽

| 方法與路徑 | 說明 |
| --- | --- |
| `GET /` | 監控儀表板首頁（Gzip + ETag 快取） |
| `GET /api/overview` | 即時節點遙測、工作負載、vLLM 指標與 ComfyUI/Studio 狀態（Gzip + ETag） |
| `GET /api/metrics?hours=6` | 降採樣歷史時序資料（`0.25`–`168` 小時，每節點最多 160 點） |
| `GET /api/vps/summary` | 即時 VPS、Xray、SSH 掃描、Fail2ban、路由器 `fancyss` 與估算費用摘要 |
| `GET /api/vps/metrics` | VPS 歷史時序指標 |
| `GET / POST / PATCH / DELETE /api/sessions` | 實驗歷史紀錄（自動追蹤 + 手動備註/標籤） |
| `GET / POST / PATCH / DELETE /api/schedules` | 叢集實驗排程規劃 |
| `POST /api/poll` | 立即觸發一次即時輪詢 |
| `GET /healthz` | 輕量健康檢查（`uptime_s`、`poll_ms`、`nodes_online`） |

---

## 9. 儲存庫目錄結構

```text
Monitor-All/
├── server.py               # 輪詢器、SSH 探測、指標解析、SQLite 儲存與 HTTP API
├── static/
│   └── index.html          # 單檔 NeXTSTEP 前端（DGX Sparks 與 VPS 分頁、SVG 圖表、隱私模式）
├── probes/                 # VPS / 路由器唯讀受限 SSH 探測腳本與部署說明
│   ├── README.md
│   ├── router-monitor-probe.sh
│   ├── vps-fail2ban-probe.sh
│   ├── vps-monitor-probe.sh
│   └── vps-xray-egress-probe.sh
├── spark-monitor-ctl.sh    # 啟動 / 停止 / 重新啟動 / 狀態管理腳本（含日誌輪替）
├── config.example.json     # 設定檔範本（複製為 config.json 後修改）
├── README.md               # 英文文件
├── README.zh-CN.md         # 简体中文文档
├── README.zh-TW.md         # 繁體中文文件
└── LICENSE                 # MIT 授權條款
```

---

## 授權條款

MIT —— 詳見 [LICENSE](LICENSE)。
