# 02｜Kairos Stage 1：技术栈与 2C4G 工程实现规划（2026-12-05 记忆 v2 修订版）

> **文档聚焦**：本文是 [01 总览与架构愿景](./01_Kairos_总览与架构愿景.md) 的配套工程落地蓝图，完整记录当前已落地并验证的 **M4 + 记忆系统 v2 工程规格**：涵盖双预设收敛、动态合并窗口、5 段式 KV 复用、**常驻 On-Demand 召回、M1 容量自适应（`2×M0`）、`<|act:recall:...>` 与 `deep_recall_memory` 双模式深挖、Collapsed Hybrid + 可插拔 Embedding 混合检索、PG 候选预筛、防膨胀 `L4` 慢脑（空闲抽取、价值门控、Topic 复用与有损压缩、树形跨群人物印象）** 及 **Admin「记忆观测台」API 与前端规格**。Phase 3（外部沙箱）继续延后至 M5。

---

## 一、 运行时基线与硬件边界

核心进程沿用轻量化栈：Python 3.12 + `uvloop` + `asyncpg` + 共享 `httpx` 连接池 + 原生 PostgreSQL 16（核心运行时 2C4G 稳态 RSS 约 **74 MB `< 180 MB`**）。

* **Embedding 部署解耦原则**：核心进程内仍严禁直接加载重型本地深度学习权重；Embedding 通过标准 HTTP OpenAI-compatible `/embeddings` 客户端（[src/kairos/memory/embedding.py](../../src/kairos/memory/embedding.py)）外部调用——测试期可接智谱 `embedding-3`，生产期可接独立部署的本地轻量 Embedding 服务（如 Ollama / vLLM / `llama-server` 运行 `Qwen3-Embedding-0.6B`，不计入核心进程 2C4G 红线），未启用或服务离线时自动 fail-open 退回纯词项检索。

---

## 二、 配置契约与预设收敛（`src/kairos/config.py`）

`config/global.yaml`（模板见 [config/global.example.yaml](../../config/global.example.yaml)）是全部运行参数的单一真值源，记忆系统 v2 新增与调整的核心配置如下：

| 配置路径 | 默认值 | 语义与约束 |
| :--- | :--- | :--- |
| `m0.ring_buffer_size` | `40` | 单群实时对话缓冲容量（消息块数）。 |
| `m1.max_items` | `null` | `null` 时由 `load_bot_profile()` 自动解析为 **`2 * m0.ring_buffer_size`（默认 80）**；支持显式正整数覆写，须满足 `m1.max_notes <= m1_max_items`。 |
| `m1.snapshot_max_tokens` | `2400` | `Zone D-1` 工作台渲染预算（同时受 `token_budget // 10` 上界保护）。 |
| `m2.warm_trigger_messages` | `0` | 非负整数；**`0` 关闭基于消息条数的周期预热**，避免“冷问漏召回”。 |
| `m2.on_demand_recall_enabled` | `true` | 开启后在每次触发构建共享上下文前执行按需检索。 |
| `m2.on_demand_timeout_seconds` | `2.0` | 按需检索超时秒数；超时或异常 fail-open 回退热缓存，不阻塞群聊。 |
| `m2.deep_recall_mode` | `"action"` | `"action"`（`<\|act:recall:...\|>` 强制重调 L2，推荐用于 `anya`）、`"tool"`（常驻 `deep_recall_memory` 工具，移除旧正则门控，适用于 `strict`）、`"off"`（关闭深挖）。 |
| `m2.embedding.*` | `enabled: false` | `provider`（`openai_compatible \| zhipu`）、`base_url`、`api_key`（空串不发认证头，适配本地无鉴权服务）、`model`（`embedding-3`）、`dimensions`（`512`）、`min_similarity`（**`0.56`**，按智谱 `embedding-3` 实测标定）、`timeout_seconds`、`max_retries`、`batch_size`。 |
| `l4a.idle_extract_seconds` / `idle_extract_min_messages` | `1800.0` / `6` | 群静默达阈值且未抽取消息数达标时触发空闲 `L4-a` 提取（`0` 关闭），缩短低频群事实进入 `M1` 的延迟。 |
| `l4d.mode` / `l4d.hour_local` | `"dry_run"` / `4` | 生产新群建议先跑 `dry_run` 审看计划，确认后切 `active`。 |

---

## 三、 升级后的群消息流水线与 KV 前缀复用

### 3.1 完整流水线拓扑

```mermaid
flowchart TB
    In["OneBot 群消息到达"] --> L0["L0 规范化与写入\n1. 短ID映射 + 零模型刷新 user_global_profiles.known_aliases\n2. 写入共享 M0 缓冲 (绝对时间 [HH:MM]) + 存 PG"]
    L0 --> Window["DynamicCoalescer 动态合并窗口\n(Calm/Active/Burst + 噪声折叠 + RPM 安全阀)"]

    Window --> L1a{"L1-a 确定性路由 (<1ms)"}
    L1a -->|"FSM 休眠或同群Bot互刷上限"| DropA["跳过本轮"]
    L1a -->|"直达 / 引用 / 普通批次"| OnDemand["常驻 On-Demand Recall (≤2s, fail-open)\n触发消息加权 + 混合检索 M2 → 去重尾追加 M1"]

    OnDemand --> Shared["组装共享 ContextSnapshot\nZone A + Zone B + Zone C + Zone D-1(统一 M1)"]
    Shared -->|"非直达且启用门控"| L1b["L1-b 单次声明式门控\n(共用 A+B+C+D1 + D2 gate 尾注)"]
    Shared -->|"直达 / 门控关闭"| L2["L2 主模型\n(复用 A+B+C+D1 + D2 main 尾注)"]

    L1b -->|"speak=false 且无表情"| EndS["写 PG 审计/Trace/Log (不写 M0)"]
    L1b -->|"react_intents 非空"| L1c["L1-c 1 次批量贴表情\n(QFace + 被动发现池)"]
    L1c -->|"speak=false"| EndR["仅贴表情结束"]
    L1c -->|"speak=true (回执直传)"| L2
    L1b -->|"speak=true 且无表情"| L2

    L2 -->|"<|act:recall:词|> (action模式, 最多1轮)"| DeepAct["worker.recall_deep (B_deep=30 + 主题改写)\n刷新 M1 + D2 完结尾注 → 重调 L2"]
    DeepAct --> L2
    L2 -->|"普通回复"| L3["L3 过期校验 + 分气泡派发"]
    L2 -->|"<|act:silent|>"| EndV["记录主脑 Veto"]
    L2 -->|"<|act:think:线索|>"| L4c["L4-c 异步联想 → M1 (不重调 L2)"]
    L2 -->|"<|act:note:便签|>"| NoteM1["写入 M1 短期便签 (origin=l2_note)"]

    L3 -->|"延迟批评估"| L4b["L4-b 事后效用归因"]
    Epoch["Epoch 压缩 / 空闲静默 / 重置 / 04:00 差量扫尾"] --> L4a["L4-a 价值门控清洗更新 M1"]
    Dream["每日凌晨 04:00 (按群重试隔离)"] --> L4d["L4-d Dreaming 合并/压缩/遗忘/树印象"]
```

### 3.2 动态窗口、门控与 5 段式 KV 复用规格

* **动态合并窗口**：快车道 `0.5s / 1.5s`；普通消息三档 Calm（`<8/m`: `2s/5s/4`）、Active（`8~25/m`: `4s/12s/8`）、Burst（`>=25/m`: `8s/25s/15`），升档即时、降档滞回 60s；纯表情、3 条内复读、极短语气词折叠不重置计时；Provider RPM 达 70% 自动抬档、90% 暂缓普通门控。
* **L1-b 沉默记录位置**：仅写 PG `decision_audit_logs`（`GATE_SILENT`）、`PipelineTraceStore` 与 `LogRingBuffer`，**绝不写入 `M0`**。
* **5 段式上下文与深挖尾注协作（[src/kairos/harness/context_builder.py](../../src/kairos/harness/context_builder.py)）**：
  * `Zone A`（系统头 + 固定顺序工具 Schema）、`Zone B`（Epoch 摘要）、`Zone C`（不可变 `[HH:MM]` 只追加 `M0`）、`Zone D-1`（统一 `M1` 工作台 + 去重后的活跃说话人树印象）在同轮 `L1-b → L2` 间逐字节一致。
  * 在 `deep_recall_mode == "action"` 首轮，`Zone D-2` 显式协调 `force_reply` 与深挖指令（信息足够直接正文答复；若 `<working_memory>` 为空或条目与当前问题无关，先单独输出 `<|act:recall:检索词|>`，勿直接猜或答「不知道」）。拦截触发 `recall_deep` 后重建 `Zone D-1` 并在 `Zone D-2` 附加完成尾注禁止再次输出 `<|act:recall:...>`，保证最多重调 1 轮。
  * 在 `deep_recall_mode == "tool"` 下，`_configured_tools` 常驻挂载 `deep_recall_memory` 至 `Zone A`（移除旧 `_DEEP_REQUEST` 正则，同时保证 `Zone A` 工具 Schema 跨轮稳定）。

---

## 四、 `M0 / M1 / M2` 记忆引擎与 `L4` 慢脑工程规格

### 4.1 PostgreSQL 表结构与索引复用（`0004_m4_adaptive_memory_and_emojis.py`）

记忆 v2 复用现有 `0004` 迁移表与索引，无需破坏性 Schema 变更：
* **`memory_tree_nodes`**：既有 `idx_memory_tree_group`、`idx_memory_tree_user`、`idx_memory_tree_cue_terms`（GIN）、`idx_memory_tree_summary_trgm`（`gin_trgm_ops`）与 `embedding_json JSONB` 全部投入真实运行。
* **`memory_tree_edges`**：维护 `hierarchy` 与 `shortcut` 边及 `edge_cost`（`[0.4, 20.0]`）。
* **`memory_scratchpad`（`M1`）**：受动态 `m1_max_items`（默认 `2×M0=80`）与 `memory_snapshot_max_tokens`（`2400`）双约束，LRU 优先淘汰最早 `m2_recalled`/`l4c_assoc`。
* **`user_global_profiles`**：收敛为零模型改名账本（`known_aliases JSONB`），人物整体印象统一收口到 `memory_tree_nodes`（`scope_type='user', node_type='root'`）的 `summary_text`。
* **`memory_attribution_log`**（`L4-b`）、**`memory_dreaming_logs`**（`L4-d`）、**`memory_extraction_watermarks`**（`L4-a` 差量水位）、**`reaction_emoji_catalog`**（`QFace` 目录）。

### 4.2 Embedding 客户端与 Collapsed Hybrid 混合检索

1. **可插拔 Embedding 客户端（[src/kairos/memory/embedding.py](../../src/kairos/memory/embedding.py)）**：
   * `OpenAICompatibleEmbeddingClient` 自动补齐 `/embeddings` 路径，支持 `dimensions`（可为 `null` 以兼容本地固定维度服务如 `llama.cpp`）、`query_prefix`（仅拼接在查询文本前、文档入库不拼接）、`max_input_chars` 自动截断（防止超长输入导致本地服务整批报错）、按 `batch_size` 分批、`OrderedDict` 512 条内存 LRU 缓存、指数退避重试与 fail-open 返回 `None`。
   * `MultiBotManager` 按 Bot 装配客户端并在 `reload()` / `shutdown()` 统一关闭连接池。
2. **PG 候选预筛（[src/kairos/memory/pg_store.py](../../src/kairos/memory/pg_store.py)）**：
   * 新增 `load_memory_tree_candidates(...)`：SQL 侧先过滤 `status <> 'superseded'`（非深挖再过滤 `folded_archive`）；小树全量精确返回，大树（`> max_leaves=128`）通过 `cue_terms && $terms`、`entity_qqs && $users`、`summary_text % $query`（`pg_trgm`）并联合高效用/近期含向量叶子做有界并集，再补齐祖先 `topic`/`root` 与连通边，避免长期运行后全树拉取撑爆内存。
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

1. **`L4-a` 淘汰块与空闲提取**：
   * 除 Epoch 压缩、手动重置、04:00 扫尾外，新增每群防抖空闲计时器（`idle_extract_seconds` / `idle_extract_min_messages`），在 `reset_group` / `_invalidate_group` / `shutdown` 时安全取消。
   * 提示词明确写入价值门控（只留持久事实/规则、明确约定/承诺、稳定个人偏好与纠错，无干货返回空）与同义/上位 `cue_terms` 生成；`retain_ids` 与输出上限适配动态 `m1_max_items`。
2. **`L4-b` 延迟效用归因 & `L4-c` 多跳联想 / `recall_deep` 自适应深挖**：
   * `L4-b` 维持延迟批评估与 `contradicted` 即时清缓存。
   * 同步阻塞 `<|tool:recall:检索词|>`（向下兼容 `<|act:recall:...>`）调用 `recall_deep`：先跑 `B_deep=30` 混合检索；无命中或仅命中粗粒度 `topic` 时，调轻量 `L4-c` 改写并复查（自适应 2 跳）；仍无树命中时自动降级检索 `group_messages` 历史原话归档兜底（Tier-3），结果写回 `M1` 后仅重调一次 `L2`。
   * 异步附带 `<|act:think:线索|>`（仅可附在正常回复末尾，零延迟）触发后台 `L4-c` 自主多跳推理循环（`max_hops=3`，每跳携带 `found_so_far` 直至 `done=true`），串联出的隐式线索写入 `M1` 供下一轮使用。
3. **`L4-d` Dreaming 防膨胀治理与零实体人物印象**：
   * **差量扫尾**：不再按 `watermark.updated_at.date() < day` 粗判跳过，始终用 `load_unextracted_messages` 按 `watermark` 查未抽取尾块（最新消息静默 `>= 90s` 即扫尾）。
   * **按群重试与隔离**：`_retry_dreaming_step` 对单群 `extract_epoch` / `_plan_promotions` / 压缩步骤提供指数退避重试，单群失败记录日志不中断其他群。
   * **Top-24 冲突比对 + `supersede`**：`_rank_conflicts` 结合词项、实体与向量相似度从全群活跃叶中选 Top-24 相关叶供比对；支持 `update_mode="supersede"` 直接将过时旧叶标 `superseded`、`superseded_by=new_leaf.id`、`edge_cost=20`。
   * **`drop_ids` 价值清理 & `existing_topics` 复用**：批量加载原始 `evidence` 随草稿传入 `L4-d`；低价值草稿放入 `drop_ids` 在 `active` 模式标 `consolidated_at=now`；优先沿用 `existing_topics` 标题并更新 `topic.summary_text` 与聚合 `cue_terms`（上限 32）。
   * **单 Topic 老旧叶子有损压缩**：`MAX_ACTIVE_LEAVES_PER_TOPIC = 15`、`COMPACT_BATCH_MIN = 4`，保留至少 10 条最新/高效用叶及全部 `hot_shortcut`，超限溢出叶合并为 1 条历史概括叶（继承去重 `entity_qqs`、`cue_terms` 与最近最多 40 条 `source_msg_ids`），旧叶标 `superseded`。
   * **批量 Embedding 与个人树 `Root` 印象**：仅在 `active` 模式对新晋升/压缩节点与主题摘要批量算 Embedding（`dry_run` 零向量开销）；对本轮收到 `user` 晋升的成员（通过 `_is_personal_preference` 校验本人第一人称、承接分句、非他人转述与隐私黑名单），蒸馏 1~2 句整体印象写入其 `user` 树 `Root.summary_text`（`_WorkerLLM` 使用首冒号前缀切分 `bot_id`，支持任意子任务 `session_id`）。

---

## 五、 Admin「记忆观测台」后端接口与前端规格

> **Web 演进原则**：管理台始终**仅展示已上线运行的真实数据与能力**，不暴露任何模型密钥或原始浮点向量数组。

* **后端只读接口（[src/kairos/admin/server.py](../../src/kairos/admin/server.py)）**：
  * **`GET /api/bots/{bot_id}/memory/overview`（新增）**：返回单 Bot + 选定群的全链路快照——`config`（不含密钥的策略与模型槽位）、`m0`（实时缓冲/摘要/抽取水位）、`m1`（条数与 Token 用量/四源分布/纠错数）、`m2`（主题与叶子状态分布/Embedding 覆盖率/已知用户数）、`l4`（L4-b 归因统计、最新 Dreaming 动作拆解、近期记忆相关 `PipelineTrace` 事件）。
  * **`GET /api/bots/{bot_id}/memory/tree`（增强）**：节点附加 `has_embedding` / `embedding_dim`（严禁下发原始向量数组）；指定 `node_id` 时同步返回真实 `evidence_messages`（原始群聊消息）并匹配 `superseded_node_id` / `compacted_leaf_ids` / `new_leaf_id` / `topic_id` 相关 Dreaming 记录。
  * **`GET /api/bots/{bot_id}/memory/users`（增强）**：返回已知成员列表，附加每人的 `user` 树 `root_impression` 与 `user_leaf_count`，免去手工盲填 QQ。
  * 保留 `/memory/search`、`/memory/scratchpad`、`/memory/dreaming/logs` 全量兼容。
* **前端「记忆观测台」（[MemoryView.tsx](../../web/admin/src/views/MemoryView.tsx) + [MemoryTreeGraph.tsx](../../web/admin/src/components/MemoryTreeGraph.tsx)）**：
  * 顶部精简控制与统一搜索栏 + **5 环节全链路概览带（M0 → M1 → M2/向量 → L4-a/b/c → L4-d）**，可展开查看完整运行策略与模型槽位。
  * 下方 4 个联动工作区：**记忆树图谱**（可折叠层级树、Topic 摘要预览、成本条、向量徽标、右侧抽屉展开原始群聊证据/归因/Dreaming 审计/原始 JSON）、**M1 工作台**（容量与 Token 条 + 展开原始字段）、**跨群用户**（树形人物印象卡片 + 改名时间线 + 一键进个人树）、**L4 慢脑与 Dreaming**（记忆流水线事件 + 全量 v2 中文动作标签与原始 JSON 展开）。

---

## 六、 隔离验证与实测基准

* **自动化回归**：独立临时 PostgreSQL 16 + `alembic upgrade head`，`ruff check` / `ruff format --check` / `mypy src` 零报错，全量单元与 PG 集成测试 **738+ 项全通过**。
* **真实模型隔离验证（Gemini 3.5 Flash-Lite + 智谱 `embedding-3` 512 维）**：
  * 覆盖 Dreaming 写入与防废话门控、零预热 On-Demand 冷问、零字面重叠纯向量召回（余弦 `0.6168` 首轮直中）、跨群隐私隔离与改名后个人树 `Root` 印象、隔天事实更新 `superseded` 覆盖，以及折叠归档节点下 `<|act:recall:...>` vs `deep_recall_memory` 双模式在 `anya`/`strict` 预设上的 A/B 对照。
