# 02｜Kairos Stage 1：技术栈与 2C4G 工程实现规划（2026-12-06 记忆 v2.1 修订版）

> **文档聚焦**：本文是 [01 总览与架构愿景](./01_Kairos_总览与架构愿景.md) 的配套工程落地蓝图，完整记录当前已落地并验证的 **M4 + 记忆系统 v2.1 + 本地按需托管与推理分工工程规格**：涵盖双预设收敛、动态合并窗口、5 段式 KV 复用与历史统一前标防模仿机制、**M1 存储与注入解耦（`max_staged_items=500` 只增不删暂存池 vs `2400 tok` 相关性裁剪热工作台）、L4-a 中立高召回事件记录、Dreaming 正向分页全量补扫与 16 条分片入库、单主题 60 叶冷档保留与 `utility_score` 写回、全库轻量向量缓存（消除 128 叶子盲区）与本地 `llama.cpp` `bge-base-zh-v1.5` CPU/GPU 实测基准、本地 AI 服务按需启停托管（`ManagedLocalService`：bge 与 sdcpp 闲置 30 分钟自动停机）、OpenCode Go 订阅推理槽（`deepseek-v4.1-flash` + `reasoning_model` 预算下限）与 `subagents.web`/`draw` 独立模型槽**，以及 **Admin「记忆观测台」与「消息流水线」全链路规格**。Phase 3（外部沙箱）继续延后至 M5。

---

## 一、 运行时基线与硬件边界

核心进程沿用轻量化栈：Python 3.12 + `uvloop` + `asyncpg` + 共享 `httpx` 连接池 + 原生 PostgreSQL 16（核心运行时 2C4G 稳态 RSS 约 **74 MB `< 180 MB`**）。

* **Embedding 部署解耦原则与本地 `bge-base-zh-v1.5` CPU/GPU 实测（2026-12-06）**：核心进程内仍严禁直接加载重型本地深度学习权重；Embedding 通过标准 HTTP OpenAI-compatible `/embeddings` 客户端（[src/kairos/memory/embedding.py](../../src/kairos/memory/embedding.py)）外部调用，访问 loopback（`127.0.0.1` / `localhost` / `::1`）时自动设置 `trust_env=False` 防止系统代理截胡，未启用或服务离线时 fail-open 退回纯语料级 BM25F 检索。在开发机（i9-13900H + RTX 4060 Laptop 8 GB）对 `llama.cpp` 运行 `bge-base-zh-v1.5-f16.gguf`（768 维，上下文硬上限 510 tok）的实测对照如下：

  | 运行模式 | 关键启动参数 | 显存增量 (VRAM) | 进程内存 (RAM 空闲/峰值) | 启动耗时 | 单条查询 (40 tok) p50 / p95 | 16 条批量入库 (1392 tok) p50 | 适用说明 |
  | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
  | **GPU (CUDA)** | 默认 (`-ngl 99`) | `+275 / +347 MiB` | `534 / 702 MiB` | `1.24 s` | `26.5 ms / 34.9 ms` | `78.8 ms` (16k–24k tok/s) | 延迟极低，未开画图或显存充裕时适用 |
  | **仅 `-ngl 0`（注意避坑）** | `-ngl 0`（未禁设备） | `+103 / +201 MiB` | `491 / 700 MiB` | `0.61 s` | `56.4 ms / 74.8 ms` | `161.3 ms` | CUDA 上下文/部分缓冲仍占显存，并非零显存 |
  | **纯 CPU 零显存（推荐与 `sdcpp` 共存）** | `--device none -ngl 0`（默认全核） | **`0 MiB`** | **`390 / 415 MiB`** | `0.61 s` | **`234.5 ms / 252.6 ms`** | **`8,074 ms`** (~172 tok/s) | 零显存冲突、RAM 更省；满足 3.5s 冷启动召回预算，需配 `timeout_seconds: 15.0` |
  | **纯 CPU 限线程** | `--device none -ngl 0 -t 6 --parallel 2` | `0 MiB` | `388 / 398 MiB` | `0.83 s` | `473.0 ms / 861.4 ms` | `16,640 ms` (~83 tok/s) | 吞吐减半，不推荐限制线程数 |

* **本地 AI 服务按需托管（[src/kairos/runtime/local_service.py](../../src/kairos/runtime/local_service.py)）**：
  * `ManagedLocalService` 统一托管本地 `llama-server.exe (bge-base-zh-v1.5)` 与 `scripts/start_moss_server.sh (sd-server.exe)`，**拒绝常驻空耗显存/内存**。
  * **状态机与并发安全**：使用 `asyncio.Condition` 串行化启停并让并发调用共享同一启动过程；调用前先经 `trust_env=False` 探活本机 `health_url`，若已有外部手动拉起的服务则直接复用且永不误杀；进入 `use()` 上下文时维护活跃引用计数，闲置定时器仅在计数归零且无在途请求达 `idle_shutdown_seconds`（默认 `1800.0s` = 30 分钟）后触发。
  * **进程树回收与容错**：启动时设 `start_new_session=True` 独立进程组，停机先发 `SIGTERM`（允许 `scripts/start_moss_server.sh` 触发 trap 杀掉 WSL 桥接 `sd-server.exe` 并清理 `/tmp/kairos-moss.*`），超时 `shutdown_grace_seconds` 后发 `SIGKILL` 兜底；`MultiBotManager` 在热重载或退出时统一调用 `aclose()`。
  * **调用侧协同**：`OpenAICompatibleEmbeddingClient` 在 LRU 缓存命中时**直接返回、不唤醒 `llama-server`**，未命中时按需拉起并在启动失败时 fail-open 退回 BM25F；`DrawSubAgent` 在冷启动 `sd-server` 期间给予独立 `startup_timeout_seconds`（默认 `120.0s`）并在就绪后 `deadline.reschedule` 重置出图截止时间。

---

## 二、 配置契约与预设收敛（`src/kairos/config.py`）

`config/global.yaml`（模板见 [config/global.example.yaml](../../config/global.example.yaml)）是全部运行参数的单一真值源，记忆系统 v2 新增与调整的核心配置如下：

| 配置路径 | 默认值 | 语义与约束 |
| :--- | :--- | :--- |
| `m0.ring_buffer_size` | `40` | 单群实时对话缓冲容量（消息块数）。 |
| `m1.max_items` / `max_staged_items` / `note_max_chars` | `null` / `500` / `80` | `max_items: null` 自动解析为 **`2 * m0.ring_buffer_size`（默认 80）**，仅约束热工作台注入与瞬态缓存；`max_staged_items: 500` 独立保护未固化 `l4a_fact`/纠错项直至 Dreaming 消费；`note_max_chars: 80` 为短期目标便签留足空间，须满足 `m1.max_notes <= m1_max_items`。 |
| `m1.snapshot_max_tokens` | `2400` | `Zone D-1` 工作台渲染预算（同时受 `token_budget // 10` 上界保护）；不再触发对未固化 `l4a_fact` 的物理删库。 |
| `m2.warm_trigger_messages` | `0` | 非负整数；**`0` 关闭基于消息条数的周期预热**，避免“冷问漏召回”。 |
| `m2.on_demand_recall_enabled` | `true` | 开启后在每次触发构建共享上下文前执行按需检索。 |
| `m2.on_demand_timeout_seconds` | `3.5`（默认 `2.0`） | 超时涵盖按需拉起托管 bge、等待工作台锁及检索。超时或异常时沿用热缓存，群聊继续处理。 |
| `m2.deep_recall_mode` | `"action"` | `"action"`（`<\|tool:recall:...\|>` 同步阻塞深挖并重调 L2，向下兼容 `<\|act:recall:...\|>`，推荐用于 `anya`）、`"tool"`（常驻 Function Calling `deep_recall_memory`，适用于 `strict`）、`"off"`（关闭深挖）。 |
| `m2.embedding.*` | 推荐本地 `bge-base-zh-v1.5` + 托管 | `provider: openai_compatible`、`base_url: http://127.0.0.1:18081/v1`（loopback 自动 `trust_env=False`）、`api_key: ""`、`model: bge-base-zh-v1.5`、`dimensions: null`（自动适配 768d）、`query_prefix: "为这个句子生成表示以用于检索相关文章："`（仅拼在查询前）、`max_input_chars: 450`（严防触发 bge 510 tok 整批 HTTP 400 报错）、`min_similarity: 0.58`、`timeout_seconds: 15.0`；配 `managed_service`（`--device none -ngl 0`、`health_url: http://127.0.0.1:18081/health`、`idle_shutdown_seconds: 1800.0`）实现按需启停。 |
| `llm_models.<slot>.reasoning_model` / `provider: opencode_go` | `false` / `opencode_go` 订阅端点 | `provider: opencode_go` 省略 `base_url` 自动走订阅端点 **`https://opencode.ai/inference/go/openai/v1`**（非按量计费 `/zen/v1`）并附带 `x-opencode-session` 头；配置 `reasoning_model: true`（如 `deepseek-v4.1-flash`、`max_tokens: 8192`）后，`formats.py` 将槽位 `max_tokens` 视作单次请求的**最低预算下限**，避免调用方传入小预算（如 `600`）被思维链耗尽导致 JSON/正文截断。 |
| `subagents.web.model` / `subagents.draw.model` / `server_model` / `managed_service` | `reasoning` / `chat` / `sd-cpp-local` | 拆解 SubAgent 模型槽：`web.model` 可单独指派 `reasoning`（如 `deepseek-v4.1-flash`，`timeout_seconds: 120.0`），`draw.model` 保持视觉模型 `chat` 做自审，`draw.server_model` 指定出图服务模型 ID `sd-cpp-local`（向下兼容旧配置写法）；`draw.managed_service` 托管 `bash scripts/start_moss_server.sh`（`health_url: http://127.0.0.1:17860/v1/models`、`startup_timeout_seconds: 120.0`、`idle_shutdown_seconds: 1800.0`）。 |
| `l4a` / `l4b` / `l4c` / `l4d.model` | `reasoning` / `reasoning` / `gate` / `reasoning` | 后台重脑（Epoch 压缩、中立事件抽取、效用归因、Dreaming 入库压缩）统一使用高智力低价 `reasoning` 槽（`deepseek-v4.1-flash`），交互向 `l1b` / `l1c` / `l4c` 保持低延迟 `gate` 槽。 |
| `l4a.idle_extract_seconds` / `idle_extract_min_messages` | `1800.0` / `6` | 群静默达阈值且未抽取消息数达标时触发空闲 `L4-a` 提取（`0` 关闭），正向分页消费避免漏消息。 |
| `l4d.mode` / `l4d.hour_local` | `"active"` / `4`（模板默认 `dry_run`） | 新群初次试跑可用 `dry_run` 审看计划，验证后切 `active` 落实全天 M0 → M1 → M2 闭环。 |

---

## 三、 升级后的群消息流水线与 KV 前缀复用

### 3.1 完整流水线拓扑

主消息处理完整流水线图已迁至 Draw.io 源文件维护，避免 Mermaid 在 Markdown 渲染器中的复杂分支排版问题：

* **主流程图源文件**：[assets/kairos-flowchart.drawio](./assets/kairos-flowchart.drawio)
* **覆盖主链路**：`OneBot 入站 → L0 规范化与写入 M0/PG → DynamicCoalescer 动态窗口 → L1-a 确定性路由 → 常驻 On-Demand Recall（全库向量缓存 & BM25F）→ 共享 ContextSnapshot（Zone A+B+C+D-1 相关性裁剪 M1）→ L1-b 声明式门控 / L1-c 贴表情 → L2 主模型（普通回复 / <|tool:recall:...> 同步深挖 / <|tool:web|draw:...> 异步 SubAgent 与 <tool_callback> 回流 / <|act:think:...> 后台多跳 / <|act:note:...> 便签 / <|act:silent|react|image|sticker|>）→ L3 过期校验派发 → L4-b 归因`，以及旁路 `L4-a 中立事件追加 M1 暂存池`、`04:00 正向分页补扫 + L4-d Dreaming 分片入库 M2` 和 `LocalServiceManager (bge/sdcpp 30m 闲置回收) + 云端模型分工`。

### 3.2 动态窗口、门控、表情语义与 5 段式 KV 复用规格

* **动态合并窗口**：快车道 `0.5s / 1.5s`；普通消息三档 Calm（`<8/m`: `2s/5s/4`）、Active（`8~25/m`: `4s/12s/8`）、Burst（`>=25/m`: `8s/25s/15`），升档即时、降档滞回 60s；纯表情（含 `[QQ表情:...]` / `[表情包:...]` / `[图片:...]`）、3 条内复读、极短语气词折叠不重置计时；Provider RPM 达 70% 自动抬档、90% 暂缓普通门控。
* **L1-b 参与度平衡与 L1-c 富语义表情治理（[gate.py](../../src/kairos/harness/gate.py)、[emoji_catalog.py](../../src/kairos/harness/emoji_catalog.py)、[normalizer.py](../../src/kairos/harness/normalizer.py)）**：
  * L1-b 沉默仅写 PG `decision_audit_logs`（`GATE_SILENT`）、`PipelineTraceStore` 与 `LogRingBuffer`，**绝不写入 `M0`**；`_gate_tail` 与 `l1b.reminder` 明确 `speak=false` 立即结束本轮、应发言时优先 `speak=true` 且通常留空 `react_intents=[]`。
  * `EmojiCatalogEntry` 新增 `caption` 字段，内置 41 QQ 系统表情 + 12 Unicode 表情（按情绪分桶优先排序，保证 `inject_limit=20` 时核心表情全覆盖），`observe()` 对 Unicode 反应自动通过 `chr()`/`unicodedata.name()` 解码，L1-c 匹配时同时读取 `name / mood / caption`；`MessageNormalizer` 将群友发来的 `face` 还原为 `[QQ表情:名称]`、保留 `mface`/`image` 摘要并附带图片供 VLM 直接识别。
* **5 段式上下文、统一前标防模仿与 `tool` / `act` 协作（[context_builder.py](../../src/kairos/harness/context_builder.py)、[postprocess.py](../../src/kairos/harness/postprocess.py)）**：
  * `Zone A`（系统头 + 固定顺序工具 Schema）、`Zone B`（Epoch 摘要）、`Zone C`（`user` 与 `assistant` 统一使用前置 `<#编号 [HH:MM]>` 头的只追加 `M0`，兼顾 Bot 时间感知与 `<回复 #编号>` 自引用）、`Zone D-1`（统一 `M1` 工作台 + 去重后的活跃说话人树印象）构成同轮的共享快照。首次 `L1-b → L2` 使用同一模型槽且有效的静态系统头、工具和历史一致时，模型服务可以逐字节复用此前缀。表情回执追加历史以及深挖重调可以更新快照。
  * **元信息防模仿三层防线**：① `system_rules` 明示历史开头的 `<#编号 [时间]>` 与 `<回复 #编号：原文>` 均由系统标注、严禁输出或模仿；② `postprocess.py` 全量剥离前/尾标 `<#59 [12-05 18:16]>`、裸 `<#40>`、贴表情回执与 `<回复 #34：原文>`（`companion`/`strict` 均生效，保护 JSON/代码块）并标记 `stripped_metadata`；③ 一旦发生剥离，`GroupSession.recent_metadata_echo` 仅在下一轮 `Zone D-2` 注入一次瞬态纠错提醒（不破坏 `Zone A/B/C` KV 前缀），干净回复后自动清除。
  * **`tool` vs `act` 协议解析**：`_MEMORY_ACTION` 同时支持 `<|tool:recall:...>`（主协议，同步阻塞）与 `<|act:recall:...>`（向下兼容），以及回复末尾附带的 `<|act:think:...>`（异步多跳）和 `<|act:note:...>`（短期目标便签）。在 `deep_recall_mode == "action"` 首轮，`Zone D-2` 引导缺事实时单独输出 `<|tool:recall:检索词|>`；`recall_deep` 完成后重建 `Zone D-1` 并在 `Zone D-2` 附加检索结果及禁止再次深挖的尾注，保证最多重调 1 轮。树检索无命中或仅命中主题时，优先由 `l4c.model`（可回退至 `l4a.model`）参考主题目录改写最多三个查询词。
  * 在 `deep_recall_mode == "tool"` 下，`_configured_tools` 常驻挂载 `deep_recall_memory` 至 `Zone A`（移除旧 `_DEEP_REQUEST` 正则，同时保证 `Zone A` 工具 Schema 跨轮稳定）。

---

## 四、 `M0 / M1 / M2` 记忆引擎与 `L4` 慢脑工程规格

### 4.1 PostgreSQL 表结构与索引复用（`0004_m4_adaptive_memory_and_emojis.py`）

记忆 v2 复用现有 `0004` 迁移表与索引，无需破坏性 Schema 变更：
* **`memory_tree_nodes`**：既有 `idx_memory_tree_group`、`idx_memory_tree_user`、`idx_memory_tree_cue_terms`（GIN）、`idx_memory_tree_summary_trgm`（`gin_trgm_ops`）与 `embedding_json JSONB` 全部投入真实运行。
* **`memory_tree_edges`**：维护 `hierarchy` 与 `shortcut` 边及 `edge_cost`（`[0.4, 20.0]`）。
* **`memory_scratchpad`（`M1` 存算解耦）**：未固化事件（`consolidated_at IS NULL AND (origin = 'l4a_fact' OR corrected)`）独立受 `m1_max_staged_items`（默认 `500`，优先保留纠错）保护，不再被 `memory_snapshot_max_tokens`（`2400`）或 `replace_scratchpad` 物理删除；`l2_note` 受 `m1_max_notes` 与 `note_ttl_hours` 约束；`m2_recalled` / `l4c_assoc` 及已固化条目受 `m1_max_items` 与 `2400 tok` 预算控制（优先淘汰已固化条目与最早访问缓存）。注入 `Zone D-1` 时由 `render_scratchpad()` 按 `l2_note > corrected > 30s 内刚召回切片 > 词项/实体相关性+新近度排序的 l4a_fact > 较早召回切片` 在预算内裁剪渲染。
* **`user_global_profiles`**：收敛为零模型改名账本（`known_aliases JSONB`），人物整体印象统一收口到 `memory_tree_nodes`（`scope_type='user', node_type='root'`）的 `summary_text`。
* **`memory_attribution_log`**（`L4-b`）、**`memory_dreaming_logs`**（`L4-d`）、**`memory_extraction_watermarks`**（`L4-a` 差量水位）、**`reaction_emoji_catalog`**（`QFace` 目录）。

### 4.2 Embedding 客户端与 Collapsed Hybrid 混合检索

1. **可插拔 Embedding 客户端（[src/kairos/memory/embedding.py](../../src/kairos/memory/embedding.py)）**：
   * `OpenAICompatibleEmbeddingClient` 自动补齐 `/embeddings` 路径，对 loopback 主机（`127.0.0.1` / `localhost` / `::1`）自动设置 `trust_env=False` 避免系统代理干扰，支持 `dimensions`（`null` 自动适配本地固定维度服务如 `bge-base-zh-v1.5` 768d）、`query_prefix`（仅拼接在查询文本前、文档入库不拼接）、`max_input_chars` 自动截断（bge 推荐 `450` 严防 510 tok 整批报错）、按 `batch_size` 分批、`OrderedDict` 512 条内存 LRU 缓存、指数退避重试与 fail-open 返回 `None`。
   * `MultiBotManager` 按 Bot 装配客户端并在 `reload()` / `shutdown()` 统一关闭连接池。
2. **全库轻量向量缓存 + PG 候选预筛（[src/kairos/memory/pg_store.py](../../src/kairos/memory/pg_store.py)、[src/kairos/memory/provider.py](../../src/kairos/memory/provider.py)）**：
   * 为彻底消除大树（`> 128` 叶子）下旧节点无法进入向量候选集的盲区，且不引入 `pgvector` 外部扩展，新增 `load_memory_tree_vector_signature`（`SELECT count(*), max(updated_at)`）与 `load_memory_tree_vectors`（仅拉 `(id, embedding_json)` 轻量列）。
   * `PgMemoryProvider._vector_seeds` 按 `(bot_id, scope_type, scope_id, deep_recall)` 维护带内存字节上限的 `OrderedDict` 缓存（使用 `array('f')` 存归一化 float32 向量，每条 768d 仅约 3 KB），用 Python 3.12 `math.sumprod` 全库精确计算余弦相似度，选出高于 `min_similarity * 0.85` 的 Top-48 `vector_seed_ids` 直接并入 `load_memory_tree_candidates(..., vector_seed_ids=...)` 的 SQL `seeds` CTE 并补齐祖先路径与边。无向量或 stub store 无缝回退旧逻辑。
3. **词项引擎与 Collapsed Hybrid 打分（[src/kairos/memory/lexical.py](../../src/kairos/memory/lexical.py)、[src/kairos/memory/provider.py](../../src/kairos/memory/provider.py)）**：
   * **触发消息加权词项提取**：保留数字型号与字母数字代号（如 `5080`、`47q9`、`苔鲸-47q9`、`3d`），过滤中英文口语填充词与动宾动词前缀（如 `吃火锅 → 火锅`），按 `完整词/代号 > 边界词 > 跨界 2-gram` 分层加权，并对 `trigger_message` 给予 3× 权重。
   * **候选树语料级 BM25F + 领域词典**：每次召回在内存对候选节点构建轻量 `LexicalIndex`——自动汇总节点 `cue_terms`/`title` 作为群内领域词典（精准切出未登录群梗/专名），按字段加权（`title/cue_terms` `1.5×` > `summary_text` `1.0×` > 父 `topic` `0.40×` > 模糊 2-gram `0.35×`），计算群内真实 IDF、BM25 词频饱和与文档长度归一化（`k1=1.2, b=0.6`），并对纯字母英文短词做词边界防护（避免 `ai` 误匹配 `wait`）。
   * **叶子 + 父级 Topic 共同参与**：在 `memory_path_costs(..., budget)` 可达节点中，同时对 `leaf` 与带 `summary_text` 的 `topic` 计算：
     * 词项相关度 `lexical`（语料级 BM25F + IDF 覆盖率/最高稀缺词加权 + 实体匹配 `+0.08`，归一化至 `[0, 1]`）；
     * 语义相关度 `dense`：`cosine_similarity(query_emb, node.embedding_json)`，低于 `config.embedding.min_similarity`（默认 `0.56`）归零，防止模型各向异性基线引入无关噪声；
     * 融合相关度：`relevance = 0.7 * max(lexical, dense) + 0.3 * (0.6 * dense + 0.4 * lexical)`（无向量时退回 `lexical`；`topic` 节点再乘 `0.85` 特异性系数）；
     * 连续重排分：`score = relevance - 0.03 * path_cost + min(0.15, max(0.0, utility_score) * 0.02)`。
   * 去重规则：若某 `topic` 已有子叶排在前面，跳过该 `topic` 避免同义重复占槽。
   * 人物印象零延迟渲染：`_recall_adaptive` 读取活跃发言人 `user` 树 `root.summary_text`（锚定本群当前显示名），`context_builder.py` 渲染 `Zone D-1` 时对已在 `m2_recalled` 出现的同句印象去重。

### 4.3 `L4` 慢脑层四阶段实现细节（[src/kairos/memory/async_worker.py](../../src/kairos/memory/async_worker.py)）

1. **`L4-a` 中立高召回事件提取与正向分页补齐**：
   * 除 Epoch 压缩、手动重置、04:00 全量补扫外，保留每群防抖空闲计时器（`idle_extract_seconds` / `idle_extract_min_messages`），均使用正向 `ORDER BY m.id ASC` 读取未提取消息；`prepare_extraction` 在检测到前期失败留下的水位空洞时也会先按正向 `LIMIT 60` 补齐前缀再推进 `watermark`，杜绝跳号丢消息。
   * 提示词转为中立群聊记录员口径：记录所有有信息量的事件、经历、动态、观点、实体提及、约定、偏好与纠正（含一次性已发生事件，不按 Bot 兴趣或相关性过滤）；`_dialogue` 补齐本地时间 `time`（`MM-DD HH:MM`）并将 L4-a 单条截断放宽至 `500` 字；上下文只传近期最多 20 条 `l4a_fact` + 20 条其他项防输入膨胀；结果改为 `append_scratchpad(..., watermark=watermark)` 只增不删原子写入。
2. **`L4-b` 延迟效用归因 & `L4-c` 多跳联想 / `recall_deep` 自适应深挖**：
   * `L4-b` 维持延迟批评估与 `contradicted` 即时清缓存（同步将 `utility_score` 归零），正向/忽略结果在 `L4-d` 真正写回 `memory_tree_nodes.utility_score`。
   * 同步阻塞 `<|tool:recall:检索词|>`（向下兼容 `<|act:recall:...>`）调用 `recall_deep`：先跑 `B_deep=30` 全库混合检索（覆盖 `folded_archive` 冷档保留的原始事件细节）；无命中或仅命中粗粒度 `topic` 时，调轻量 `L4-c` 改写并复查（自适应 2 跳）；仍无树命中时自动降级检索 `group_messages` 历史原话归档兜底（Tier-3），结果写回 `M1` 后仅重调一次 `L2`。
   * 异步附带 `<|act:think:线索|>`（仅可附在正常回复末尾，零延迟）触发后台 `L4-c` 自主多跳推理循环（`max_hops=3`，每跳携带 `found_so_far` 直至 `done=true`），串联出的隐式线索写入 `M1` 供下一轮使用。
3. **`L4-d` Dreaming 全量补扫、分片入库与冷档细节保留**：
   * **正向分页全量补扫 + 按群重试隔离**：`_sweep_dreaming_messages` 按 `page_size = min(60, max(20, epoch_trigger_messages))` 最多 20 页正向循环拉取全部未提取 M0 并推进水位，仅跳过最后不足满页且 `30s` 内仍在活跃发言的尾巴；单群模型抖动自动退避重试不拖垮全盘。
   * **每 16 条分片规划 + 放宽 `drop_ids`**：`_plan_promotions` 按 `_DREAMING_PROMOTION_BATCH_SIZE = 16` 分片送入 `_plan_promotion_batch`，批次间传递已拟建的 `existing_topics` 与叶子摘要防止同日跨批重复；单条入库 `summary_text` 上限放宽至 `280` 字；明确保留一次性已发生事件写入群树，`drop_ids` 仅用于无增量完全重复项与误抽水词；`active` 提交后自动对变更群触发一次 `append_scratchpad(..., [])` 清理超额已固化热缓存。
   * **单 Topic 60 叶大容量与冷档保留**：`MAX_ACTIVE_LEAVES_PER_TOPIC = 60`、`MIN_RETAINED_LEAVES_PER_TOPIC = 45`、`COMPACT_BATCH_MIN = 8`（单批最多压缩 48 条），生成阶段概括叶后将原细粒度叶子设为 **`folded_archive`（`edge_cost=12.0`、`superseded_by=NULL`）** 而非 `superseded` 销毁，且清热缓存时 `superseded=False` 允许日后 `deep_recall` 重新捞回。
   * **批量 Embedding、个人树 `Root` 印象与放慢老化**：仅在 `active` 模式批量算 Embedding；`_age_memory_tree` 真正写回 `utility_score`（`used_positive +1.0` 上限 `10.0`、连续 `ignored -0.2` 下限 `0.0`），老化宽限期放宽至 `idle_days >= 14`、`+0.2`/日、`cost >= 9.5 and (idle_days >= 30 or status == 'folded_archive')` 进冷档。

---

## 五、 Admin「记忆观测台」与「消息流水线」工程规格

> **Web 演进原则**：管理台始终**仅展示已上线运行的真实数据与能力**，不暴露任何模型密钥或原始浮点向量数组。

### 5.1 记忆观测台（[server.py](../../src/kairos/admin/server.py)、[MemoryView.tsx](../../web/admin/src/views/MemoryView.tsx)、[MemoryTreeGraph.tsx](../../web/admin/src/components/MemoryTreeGraph.tsx)）
* **后端只读接口**：
  * **`GET /api/bots/{bot_id}/memory/overview`**：返回单 Bot + 选定群的全链路快照——`config`（不含密钥的策略与模型槽位，含 `m1_max_staged_items`）、`m0`（实时缓冲/摘要/抽取水位）、`m1`（总条数、`staged_count` 待固化事件数、Token 用量/四源分布/纠错数）、`m2`（主题与叶子状态分布/Embedding 覆盖率/已知用户数）、`l4`（L4-b 归因统计、最新 Dreaming 动作拆解、近期记忆相关 `PipelineTrace` 事件）。
  * **`GET /api/bots/{bot_id}/memory/tree`**：节点附加 `has_embedding` / `embedding_dim`（严禁下发原始向量数组）；指定 `node_id` 时同步返回真实 `evidence_messages`（原始群聊消息）并匹配 `superseded_node_id` / `compacted_leaf_ids` / `new_leaf_id` / `topic_id` 相关 Dreaming 记录。
  * **`GET /api/bots/{bot_id}/memory/users`**：返回已知成员列表，附加每人的 `user` 树 `root_impression` 与 `user_leaf_count`，免去手工盲填 QQ。
  * 保留 `/memory/search`、`/memory/scratchpad`、`/memory/dreaming/logs` 全量兼容。
* **前端四工作区**：顶部 5 环节概览带 + 统一搜索栏；下方联动**记忆树图谱**（可折叠层级树 + 原始证据抽屉）、**M1 工作台**、**跨群用户**、**L4 慢脑与 Dreaming 审计**。

### 5.2 消息决策流水线观测台（[bot_instance.py](../../src/kairos/runtime/bot_instance.py)、[TracesView.tsx](../../web/admin/src/views/TracesView.tsx)、[StageTimings.tsx](../../web/admin/src/components/StageTimings.tsx)、[StageDetailPanel.tsx](../../web/admin/src/components/StageDetailPanel.tsx)）
* **后端 Trace 埋点增强**：
  * `onebot_event` 记录 `qq_sent_at`、`received_at`、`delivery_lag_ms`（发出到到达差值）、`event_type`、`sender_qq`、`content`、`image_count`；
  * `hot_memory_and_tools` 记录实际读到的 `scratchpad_items`、`impressions`、`summary_previews`、`inspiration_previews`、`workspace_files`，以及 `PgMemoryProvider.last_recall_trace()` 暴露的完整**分词与检索明细**（`extracted_terms`、`priority_terms`、`lexicon_hits`、`semantic_query`、`embedding_used/dim`、`candidate_count`、各命中节点的 `lexical/dense/path_cost/score`）；
  * `L1b_model_gate` / `L1c_reaction` / `main_llm` / `postprocess` 补齐 `raw_output`、`caption`、`recall_query`、`stripped_metadata`。
* **前端交互与布局重构**：
  * `StageTimings` 与 `OperationTimingDetails` 合并为单一可折叠面板（默认折叠），宽屏下二级菜单模式与专注模式统一使用左右并排的流程图 + 固定阶段详情栏，且底层 HTTP/Prompt JSON 默认收起；
  * `StageDetailPanel` 在两种视图下完全一致地优先展示本阶段决策摘要卡与**模型原始输出 vs 解析后结果**对照。

---

## 六、 隔离验证与实测基准

* **自动化回归**：独立临时 PostgreSQL 16 + `alembic upgrade head`，`ruff check` / `ruff format --check` / `mypy src` 零报错，全量单元与 PG 集成测试 **876 项全通过**（覆盖 M1 存算解耦、Dreaming 正向分页与 16 条分片、主题 60 叶冷档深挖、`utility_score` 写回、超过 128 叶子全库向量召回、loopback 代理绕过、`ManagedLocalService` 真实子进程并发复用/闲置停机/重载回收、OpenCode Go 订阅端流式/非流式 JSON 与工具调用、`reasoning_model` 下限保护，以及 `subagents.web`/`draw` 独立模型与兼容迁移）。
* **真实环境端到端实测验收（2026-12-06）**：
  * **全库向量召回（纯 CPU 零显存 `bge-base-zh-v1.5`）**：临时 PostgreSQL 16 灌入 **145 条 768d 叶子**（突破旧版 128 叶子盲区），对第 1 条最老记忆发起**完全零字面重叠**的口语改写查询（`lexical = 0.0`），全库轻量向量缓存以 `dense = 0.599` **Top-1 精准命中**（冷缓存含 CPU query embedding 耗时 `301.1 ms`，热缓存仅 `16.8 ms`）；
  * **按需托管真实子进程验证（`ManagedLocalService` + `llama-server.exe`）**：零显存模式按需冷启动 + 首次 768d `embed_queries` 总耗时 **`864.0 ms`**；闲置超时后自动回收子进程，随后同查询命中 LRU 缓存不触发唤醒，Windows `tasklist.exe` 核验残留进程为 `0`；
  * **OpenCode Go 订阅推理槽真实请求验证**：使用 `.env` 中 `OPENCODEGO_API_KEY` 实测 `https://opencode.ai/inference/go/openai/v1/chat/completions` 调用 `deepseek-v4.1-flash`（响应体确认 `"cost": 0, "billing_source": "go"` 走订阅额度），故意传入小预算 `max_tokens=64` 被 `reasoning_model: true` 下限保护至槽位预算，流式 `3668 ms` 返回完整合法 JSON 且零思维链泄漏；
  * **历史隔离联调基线**：覆盖跨群隐私隔离与改名后个人树 `Root` 印象、隔天事实更新 `superseded` 覆盖、`<|tool:recall:...>` vs `deep_recall_memory` 双模式 A/B 对照、`L1-b` 参与度与 `L1-c` 富语义 `caption` 表情精准匹配。
