# Monitor All（NeXTSTEP 风格）

*原名 **DGX Spark Monitor**。*

<p align="center">
  <a href="README.md">English</a> | <strong>简体中文</strong> | <a href="README.zh-TW.md">繁體中文</a>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <img src="https://img.shields.io/badge/Version-v1.5-goldenrod.svg" alt="Version: v1.5">
  <img src="https://img.shields.io/badge/Runtime-Python%203.8%2B%20Stdlib%20%2B%20SQLite3-3776AB.svg" alt="Runtime: Python 3.8+ Stdlib + SQLite3">
  <img src="https://img.shields.io/badge/Hardware-NVIDIA%20DGX%20Spark%20(GB10)%20%2B%20VPS-76B900.svg" alt="Hardware: NVIDIA DGX Spark GB10 + VPS">
</p>

**面向 NVIDIA DGX Spark（GB10）集群、VPS 节点与 ASUS 路由器代理健康状态的零依赖拉取式监控面板，界面采用经典 NeXTSTEP 工作站风格。**

本程序运行在 Synology NAS 或任意 Linux 主机上，仅依赖 Python 3.8+ 标准库和 SQLite3。GPU 节点上无需安装任何客户端程序。不需要 Docker、Node.js、`pip` 第三方包或外部 CDN。

---

## 1. 为什么要做这个项目

日常维护双节点 NVIDIA DGX Spark 集群（`MSI EdgeXpert` + `ASUS Ascent GX10`，单机 128 GB 统一内存）时，机器会频繁切换不同类型的高负载任务：

- 基于 `vLLM` 的单机或双机张量并行（`TP2`）大模型推理（例如 `Qwen4-35B-A3B` 与 `DeepSeek-V4.1-Flash-1214`）
- 多实例 `ComfyUI` 视频与图像生成管线（`:8188`、`:8189`、`:8190`）以及 `Imagination Studio`
- 强化学习训练任务（`Isaac Lab`、`MuJoCo`）和临时 GPU 计算脚本

常见的监控方案（如 Prometheus + Grafana + 各类 exporter）在这个场景下有四个实际问题：

1. **统一内存经常逼近上限。** 运行 100+ GiB 双机模型时，两台 DGX Spark 的统一内存占用会长期停在 99%–100%。如果在 GPU 节点本地运行常驻采集程序或浏览器界面，既会占用宝贵内存，又会在最需要排查问题时跟着一起卡死。
2. **常开宿主机是低配置 NAS。** 负责长期开机的机器是一台 Synology DS218+ NAS。在低内存 NAS 上维护一整套 Docker 监控栈、数据库容器和依赖升级，维护成本过高。
3. **只看硬件曲线无法判断引擎状态。** GPU 利用率显示 96% 时，硬件指标无法告诉你 `vLLM` 正在正常生成 token 还是卡在 prefill 阶段，无法反映前缀缓存命中率，也看不到 `ComfyUI` 视频渲染进行到哪一步。
4. **公开截图需要默认隐私保护。** 分享集群运行状态时，界面上的局域网 IP、主机名、端口、文件路径、容器名和媒体提示词都容易意外泄露。

因此我们的目标很明确：做一个部署在 NAS 上的纯 Python 轻量监控程序，通过 SSH 主动拉取完整的硬件和推理引擎状态，不在 Spark 节点安装任何常驻进程，用 SQLite 记录实验历史，并提供一眼可读、适合安全截图的界面。

---

## 2. 系统如何工作（架构设计）

```mermaid
flowchart LR
    NAS["Synology NAS / Linux 宿主机\nserver.py（Python 标准库 + SQLite3）"]
    Browser["浏览器\nstatic/index.html（NeXTSTEP 界面）"]
    SP1["DGX Spark 节点 1 (sp1)\n局域网 / Tailscale 自动切换"]
    SP2["DGX Spark 节点 2 (sp2)\n局域网 / Tailscale 自动切换"]
    VPS["VPS 节点\nXray · SSH 扫描统计 · Fail2ban"]
    RTR["ASUS 路由器\nfancyss 健康 · ICMP 延迟"]

    NAS -- "SSH ControlMaster\n（每 15 秒 1 次复用探测）" --> SP1
    NAS -- "SSH ControlMaster\n（每 15 秒 1 次复用探测）" --> SP2
    NAS -- "受限命令 SSH\n（vps-monitor-probe.sh）" --> VPS
    NAS -- "受限命令 SSH\n（router-monitor-probe.sh）" --> RTR
    Browser -- "GET /api/overview · /api/metrics\nGET /api/vps/summary · /api/vps/metrics\n/api/sessions 与 /api/schedules" --> NAS
```

后台轮询线程每隔 15 秒对每个节点并发执行一条复用的 SSH 探测命令：

1. **系统与 GPU 快照：** 一次性采集 `hostname`、`uptime`、`/proc/loadavg`、`nvidia-smi` GPU 指标（温度、利用率、功耗、频率）与按 PID 统计的显存占用、`free -m`、`df -BG /`、`/sys/class/thermal`、`docker ps`，以及按 RSS 排序的前 45 个进程。
2. **vLLM 指标动态抓取：** 直接从运行中的 `vllm` 进程命令行提取 `--port`，探测 `http://127.0.0.1:<port>/metrics`，验证返回内容包含 Prometheus `^vllm:` 指标后，只过滤计算吞吐、延迟、缓存和投机解码所需的 17 项核心指标。
3. **内嵌多实例 ComfyUI 与 Studio 探测：** 在远程 Spark 上执行一段经 Base64 编码的轻量 Python 探测脚本，通过 `ps` 和 `/proc/<pid>/cwd` 自动发现所有 ComfyUI 实例，读取 `/queue`、`/system_stats`、`/history`、`/internal/logs/raw` 与 `/api/userdata?dir=workflows`，并同步查询 Imagination Studio（`:7870/api/jobs`）。
4. **状态落盘与内存缓存：** 将硬件采样写入保留 7 天的 SQLite 环形表（`samples`），自动追踪每个工作负载的起止时间与峰值资源占用（`sessions`），在内存中预压缩 `/api/overview` 的 Gzip 响应并生成 ETag。

---

## 3. 演进过程：每一步为什么做、怎么做

`server.py`（3,699 行）和 `static/index.html`（3,900 行）并非一次写完，而是根据真实使用中暴露的瓶颈，分五个阶段逐步迭代出来的。

### 第一阶段（`v0.1` · 约 1,242 行）：拉取式硬件监控与工作负载记录底座
- **为什么做：** 需要在不在 GPU 节点安装任何服务的前提下，从 NAS 持续观测两台 Spark 的资源占用和运行历史。
- **怎么做：** 编写多线程 SSH 轮询器 `server.py`，建立三张 SQLite 表（`samples`、`sessions`、`schedules`），并用单文件 `static/index.html` 实现内联 SVG 折线图与 NeXTSTEP 界面。
- **成果：** 实现 GPU 温度/利用率/功耗、统一内存与 Swap 实时监控、主流工作负载自动识别（`vLLM`、`SGLang`、`TensorFold`、`TensorRT-LLM`、`llama.cpp`、`Ollama`、`ComfyUI`、`Isaac Lab`、`MuJoCo`、Docker 容器），以及自动化的实验历史记录。

### 第二阶段（`v0.2` · 约 1,507 行）：深入引擎层遥测（`vLLM` + 媒体工作流）
- **为什么做：** 在模型调优期间，只知道“vLLM 占用了 105 GiB”远远不够。我们需要看到实时的 decode/prefill `tok/s`、TTFT、ITL、KV Cache 占用、前缀缓存命中率，以及视频渲染进度。
- **怎么做：** 新增 `parse_vllm_metrics()`，通过对比连续两次采样的计数器增量计算实时速度（`generation_tokens_total`、`prompt_tokens_total`、`request_prefill_kv_computed_tokens_sum`、TTFT/ITL 均值及投机解码接受率）；新增 `parse_video_workflow()` 将渲染日志映射为 5 阶段进度条。
- **成果：** 概览页新增 **LLM Engine Telemetry**（含会话生成速率迷你折线图）与 **Video & Media Workflow** 两个核心面板。

### 第三阶段（`v1.0.0` · 约 2,212 行）：NAS 生产级加固、`ControlMaster` 与多实例 ComfyUI
- **为什么做：** 连续运行 `v0.2` 后暴露出三个实际问题：
  1. 每 15 秒新建一次 SSH 握手耗时 1–2 秒，且持续刷爆两台 Spark 的 `/var/log/auth.log`。
  2. 机器上会同时运行多个不同端口的 ComfyUI 实例（`:8188`、`:8190`），各自加载不同模型、执行不同工作流并输出 `tqdm` 进度条。
  3. 节点 IP 写死在代码中不利于开源分享，且多个浏览器标签页同时轮询会增加 NAS 的 CPU 负担。
- **怎么做：**
  - 引入 **SSH `ControlMaster` 连接复用**（`ControlPersist=300`），并在节点重启导致控制套接字失效时自动清理重试。
  - 引入 **局域网 → Tailscale 自动故障切换**，切到 Tailscale 后每隔 300 秒自动尝试回切局域网。
  - 内嵌 `COMFY_PROBE_PY`，自动发现全部 ComfyUI 进程，解析工作流图结构（识别 `LTX-2.5`、`MiniMax H3`、`Wan`、`HunyuanVideo`、`Cosmos`、`Qwen-Image`、`Flux`），清理 `tqdm` 日志中的 ANSI 转义符，并对 `:8190` 与 Studio 的重复记录做去重。
  - 加入 **内存级 Gzip + ETag（`304 Not Modified`）缓存**、160 点图表降采样、SQLite WAL 模式与被动检查点、基于 `document.hidden` 的前后台感知轮询、独立的 `config.json` 配置以及一键 **Privacy Mode（隐私模式）**。
- **成果：** 单次轮询延迟降低约 8–10 倍，NAS 负载极低，代码结构达到可公开发布的 `v1.0.0` 标准。

### 第四阶段（`v1.0.1` · 约 2,245 行）：切换双机 TP2 `DeepSeek-V4.1-Flash` 的实战修复
- **为什么做：** 当我们将本地模型从单机 `Qwen4-35B-A3B`（端口 `:18301`）切换为双机 TP2 `DeepSeek-V4.1-Flash-1214`（端口 `:18401`、容器名 `dsv41-surgical-v3`）后，面板立即出现三个问题：
  1. **LLM Engine Telemetry 显示 `NO ENGINE`**：原因在于远程探测脚本写死了端口列表 `18301 8000 8001 30000`，根本没有探测 `:18401`。
  2. **页面上只显示 `dsv41-surgical-v3`，看不到 `DeepSeek` 名称**：原因在于启动参数传入了两个别名 `--served-model-name dsv41-surgical-v3 DeepSeek-V4.1-Flash-1214`，旧逻辑直接取第一个长度大于 10 的字符串，选中了内部代号而非模型正式名称。
  3. **两个节点都多出一条重复的 `OTHER · Docker` 记录**：原因在于容器名 `dsv41-surgical-v3` 不在静态关键词列表（`vllm`、`qwen`、`deepseek` 等）中，未被归并到 vLLM 工作负载。
- **怎么做：**
  - 改为优先从运行中的 `vllm` 进程参数动态提取 `--port`，再依次尝试默认兜底端口（`18401 18301 8000 8001 30000`），并确认响应中包含 `^vllm:` 才结束循环。
  - 将别名选择改为确定性评分排序（优先含 `/` 的仓库名 → 已知模型家族名 → 含大写字母的规范名称 → 长度最长者）。
  - 将容器匹配扩展为同时比对所有 `--served-model-name` 别名；为 `--headless` 从节点补充 `TP2` 与 `rank 1 worker` 标识；并将前端页脚标签 `DFlash` 改为通用的 `Spec`。
- **成果：** 此后切换任何模型或端口，节点卡片和 LLM 引擎遥测均会自动识别并准确展示，不再出现重复容器条目。

### 第五阶段（`v1.5` · Monitor All）：VPS、路由器、安全遥测与 NeXTSTEP 视觉重构
- **为什么做：** 在同时运维 Spark 集群、海外 VPS 代理和 ASUS 路由器后，需要把 Xray 状态、`fancyss` 故障转移、路由器到 VPS 的延迟、SSH 扫描与 Fail2ban 封禁以及按套餐估算的费用集中到同一个界面。
- **怎么做：**
  - 将项目更名为 **Monitor All**，新增 **VPS** 标签页，并配套只读受限 SSH 探测脚本（`probes/vps-monitor-probe.sh`、`probes/router-monitor-probe.sh`、`probes/vps-fail2ban-probe.sh`、`probes/vps-xray-egress-probe.sh`）。
  - 新增 **SSH 扫描与 Fail2ban** 面板，仅返回聚合统计与最近封禁/解封事件（不向浏览器发送原始日志）。
  - 新增 **Xray**、**`fancyss` 健康检查**、**路由器 ICMP 延迟**、**CPU 使用率采样与持久化**，以及无需云厂商 API Key 的**按套餐费率费用估算**。
  - 新增 **Hardware Telemetry** CPU 图表，并以 NeXTSTEP 风格重绘 VPS 与 DGX Sparks 页面图表及 `sing-box` 标签。
- **成果：** 用同一个零依赖面板统一观测 DGX Spark 集群、VPS 与路由器链路。探测脚本部署说明见 [`probes/README.md`](probes/README.md)。

---

## 4. 我们学到的经验与排查过的坑

以下经验全部来自集群运行与迭代过程中的真实问题：

1. **只要进程命令行里已经写了 `--port`，就不要写死探测端口。**
   写死 `:18301` 只对单个模型有效，一换模型端口就会静默失效。优先从 `ps` 动态提取真实端口，再保留常见端口兜底，可以根治这类盲区。
2. **警惕探测脚本在 `ps` 中“识别到自己”。**
   第四阶段联调时，我们在 SSH 探测命令中新增了 `awk '/vllm serve/'`，结果这条远程命令本身出现在了 `ps` 输出里，导致工作负载解析器误把监控自己的 SSH 命令当成一个新的 `"vLLM Model"`（运行时长 `00:00`）。改用经典的方括号正则技巧（`/[v]llm serve|[v]llm\.entrypoints/`），并在 Python 解析器中显式过滤含 `===vllm_metrics===` 的进程后，彻底消除了自匹配问题。
3. **验证响应内容，不要只判断 HTTP 返回非空。**
   旧版脚本用 `[ -n "$out" ]` 判断探测是否成功。如果本机恰好有其他服务监听 `:8000` 并返回一段 HTML 404 页面，循环就会提前终止，跳过真正的 vLLM 端口。改为 `grep -q '^vllm:'` 后，只有真正的 vLLM 指标端点才会命中。
4. **在统一内存设备上，必须同时监控 `MemAvailable` 和 `swap`。**
   NVIDIA GB10 的 CPU 与 GPU 共享 128 GB 统一内存。有时 GPU 显存分配数字看似稳定，但系统可用内存已跌破 1 GiB 且开始写入 Swap。把统一内存与 Swap 放在节点主卡片上，能在 OOM 杀掉长跑任务之前提前发现内存压力。
5. **小型 AI 集群中，SSH `ControlMaster` 拉取优于节点常驻 Agent。**
   GPU 主机零安装、零额外内存占用，不需要同步升级各节点的采集程序；配合持久化复用套接字，单次探测仍可保持亚秒级响应。唯一需要注意的是做好陈旧套接字的自动清理，避免节点重启后连接卡死。
6. **保持监控面板只读，与电源/启停控制解耦。**
   不把关机或重启按钮放进日常常开的监控页面，可以避免误操作中断数小时的推理或训练任务；实验笔记与排程则安全地保存在本地 SQLite 中。
7. **Synology NAS 部署中的实用细节。**
   纯 Python 标准库可避免 DSM 系统更新后第三方依赖损坏；内存预压缩 Gzip + ETag `304` 让浏览器频繁刷新几乎不消耗 NAS CPU；SQLite WAL 模式配合 `busy_timeout=15000` 可避免并发读写锁表；如果 NAS 关闭了 SFTP，使用标准 `ssh host 'cat > file'` 管道部署同样可靠。

---

## 5. 当前取得的成果

- **真正的零外部依赖：** 核心代码只有两个文件（[`server.py`](server.py) 与 [`static/index.html`](static/index.html)），仅需 Python 3.8+ 标准库与 SQLite3。
- **Synology DS218+ 长期稳定实测：** 已累计稳定采集超过 `41,000+` 条遥测样本（连续运行 `93+` 小时），自动记录 `280+` 次实验会话，并按 7 天窗口自动清理历史数据。
- **覆盖现代本地 AI 全栈工作负载：**
  - 单机与双机 `TP2` `vLLM` 实时引擎遥测（decode/prefill `tok/s`、并发数、KV Cache 占用、前缀缓存命中率、TTFT、ITL、投机解码统计）
  - 多实例 `ComfyUI` 工作流图结构、加载模型列表与 `tqdm` 实时步数解析，以及 `Imagination Studio` 任务追踪
  - 自动识别 `SGLang`、`TensorFold`、`TensorRT-LLM`、`llama.cpp`、`Ollama`、`Isaac Lab`、`MuJoCo` 及 Docker 容器
- **清晰克制的人机交互：** 还原 NeXTSTEP 浅色/深色主题、一键 **隐私模式** 安全截图、前后台感知轮询以及局域网/Tailscale 自动容灾。

---

## 6. 快速上手

### 1. 在 NAS 或 Linux 主机克隆仓库
```bash
git clone https://github.com/jeff-defuser/Monitor-All.git
cd Monitor-All
```

### 2. 配置节点信息
```bash
cp config.example.json config.json
```
编辑 `config.json`，填入各节点的局域网 IP（`ip`）、可选 Tailscale IP（`ts_ip`）、SSH 用户名（`user`）和私钥路径（`ssh_key`）。先确认宿主机可以免密 SSH 登录每个 Spark 节点：
```bash
ssh -i ~/.ssh/id_ed25519 user@<node-ip> hostname
```

### 3. 启动服务
```bash
./spark-monitor-ctl.sh start
./spark-monitor-ctl.sh status
```
在浏览器打开 `http://<monitor-host>:8765/`。

---

## 7. 配置说明

`config.json`（已被 `.gitignore` 忽略）保存默认配置，环境变量优先级高于配置文件：

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `SPARK_MON_CONFIG` | `./config.json` | JSON 配置文件路径 |
| `SPARK_MON_HOST` | `0.0.0.0` | HTTP 监听地址 |
| `SPARK_MON_PORT` | `8765` | HTTP 监听端口 |
| `SPARK_MON_INTERVAL` | `15` | 轮询间隔（秒） |
| `SPARK_MON_SSH_KEY` | `~/.ssh/id_ed25519` | SSH 私钥路径 |
| `SPARK_MON_RETENTION_DAYS` | `7` | SQLite 历史指标保留天数 |
| `SPARK_MON_SSH_MUX_DIR` | 系统临时目录 | SSH `ControlMaster` 套接字存放目录 |

### 开机自启
- **Synology NAS（DSM）：** 控制面板 → 任务计划 → 新增 → 触发的任务 → 用户定义的脚本（开机）：
  ```sh
  /path/to/Monitor-All/spark-monitor-ctl.sh start
  ```
- **Linux（`systemd`）：** 新建服务单元运行 `python3 /path/to/Monitor-All/server.py`，并设置 `Restart=on-failure`。

---

## 8. API 接口一览

| 方法与路径 | 说明 |
| --- | --- |
| `GET /` | 监控面板首页（Gzip + ETag 缓存） |
| `GET /api/overview` | 实时节点状态、工作负载、vLLM 遥测与 ComfyUI/Studio 工作流（Gzip + ETag） |
| `GET /api/metrics?hours=6` | 降采样历史时序数据（`0.25`–`168` 小时，每节点最多 160 个点） |
| `GET /api/vps/summary` | 实时 VPS、Xray、SSH 扫描、Fail2ban、路由器 `fancyss` 及费用估算摘要 |
| `GET /api/vps/metrics` | VPS 历史时序指标 |
| `GET / POST / PATCH / DELETE /api/sessions` | 实验历史记录（自动采集 + 手动备注/标签） |
| `GET / POST / PATCH / DELETE /api/schedules` | 集群实验排程管理 |
| `POST /api/poll` | 立即触发一次即时轮询 |
| `GET /healthz` | 轻量健康检查（`uptime_s`、`poll_ms`、`nodes_online`） |

---

## 9. 仓库目录结构

```text
Monitor-All/
├── server.py               # 轮询器、SSH 探测、指标解析、SQLite 存储与 HTTP API
├── static/
│   └── index.html          # 单文件 NeXTSTEP 前端（DGX Sparks 与 VPS 标签页、SVG 图表、隐私模式）
├── probes/                 # VPS / 路由器只读受限 SSH 探测脚本与部署说明
│   ├── README.md
│   ├── router-monitor-probe.sh
│   ├── vps-fail2ban-probe.sh
│   ├── vps-monitor-probe.sh
│   └── vps-xray-egress-probe.sh
├── spark-monitor-ctl.sh    # 启动 / 停止 / 重启 / 状态管理脚本（含日志轮转）
├── config.example.json     # 配置模板（复制为 config.json 后修改）
├── README.md               # 英文文档
├── README.zh-CN.md         # 简体中文文档
├── README.zh-TW.md         # 繁體中文文件
└── LICENSE                 # MIT 开源协议
```

---

## 开源协议

MIT —— 详见 [LICENSE](LICENSE)。
