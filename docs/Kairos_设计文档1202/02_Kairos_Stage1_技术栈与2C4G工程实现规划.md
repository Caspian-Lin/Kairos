# 02｜Kairos Stage 1：技术栈与 2C4G 工程实现规划（2026-12-05 记忆 v2 修订版）

> **文档聚焦**：本文是 [01 总览与架构愿景](./01_Kairos_总览与架构愿景.md) 的配套工程落地蓝图，完整记录当前已落地并验证的 **M4 + 记忆系统 v2 工程规格**：涵盖双预设收敛、动态合并窗口、5 段式 KV 复用与历史统一前标防模仿机制、**常驻 On-Demand 召回、M1 容量自适应（`2×M0`、`note_max_chars: 80`）、`<|tool:recall:...>` 同步阻塞深挖 vs `<|act:think:...>` 后台自主多跳联想、语料级 BM25F + 本地 `llama.cpp` Embedding 混合检索、PG 候选预筛与原话归档兜底、L1-b/L1-c 参与度与富语义 `caption` 表情治理、防膨胀 `L4` 慢脑** 及 **Admin「记忆观测台」与「消息流水线」全链路规格**。Phase 3（外部沙箱）继续延后至 M5。

---

## 一、 运行时基线与硬件边界

核心进程沿用轻量化栈：Python 3.12 + `uvloop` + `asyncpg` + 共享 `httpx` 连接池 + 原生 PostgreSQL 16（核心运行时 2C4G 稳态 RSS 约 **74 MB `< 180 MB`**）。

* **Embedding 部署解耦原则**：核心进程内仍严禁直接加载重型本地深度学习权重；Embedding 通过标准 HTTP OpenAI-compatible `/embeddings` 客户端（[src/kairos/memory/embedding.py](../../src/kairos/memory/embedding.py)）外部调用——测试期可接智谱 `embedding-3`，生产期推荐通过本地轻量 `llama-server`（`llama.cpp`）外部挂载 **`bge-base-zh-v1.5`**（768d / ~350 MB 显存 / 3–4 ms，适合与 `sdcpp` 共存常驻）或 **`Qwen3-Embedding-0.6B`**（1024d / ~2.7 GB 显存 / 15–17 ms，中英混排与口语改写更强），未启用或服务离线时自动 fail-open 退回纯语料级 BM25F 检索。

---

## 二、 配置契约与预设收敛（`src/kairos/config.py`）

`config/global.yaml`（模板见 [config/global.example.yaml](../../config/global.example.yaml)）是全部运行参数的单一真值源，记忆系统 v2 新增与调整的核心配置如下：

| 配置路径 | 默认值 | 语义与约束 |
| :--- | :--- | :--- |
| `m0.ring_buffer_size` | `40` | 单群实时对话缓冲容量（消息块数）。 |
| `m1.max_items` / `note_max_chars` | `null` / `80` | `max_items: null` 自动解析为 **`2 * m0.ring_buffer_size`（默认 80）**；`note_max_chars: 80` 为短期目标/进度便签留足表达空间，须满足 `m1.max_notes <= m1_max_items`。 |
| `m1.snapshot_max_tokens` | `2400` | `Zone D-1` 工作台渲染预算（同时受 `token_budget // 10` 上界保护）。 |
| `m2.warm_trigger_messages` | `0` | 非负整数；**`0` 关闭基于消息条数的周期预热**，避免“冷问漏召回”。 |
| `m2.on_demand_recall_enabled` | `true` | 开启后在每次触发构建共享上下文前执行按需检索。 |
| `m2.on_demand_timeout_seconds` | `2.0` | 超时涵盖等待工作台锁及检索。超时或异常时沿用热缓存，群聊继续处理。 |
| `m2.deep_recall_mode` | `"action"` | `"action"`（`<\|tool:recall:...\|>` 同步阻塞深挖并重调 L2，向下兼容 `<\|act:recall:...\|>`，推荐用于 `anya`）、`"tool"`（常驻 Function Calling `deep_recall_memory`，适用于 `strict`）、`"off"`（关闭深挖）。 |
| `m2.embedding.*` | `enabled: false` | `provider`（`openai_compatible \| zhipu`）、`base_url`、`api_key`（空串不发认证头）、`model`、`dimensions`（`512` 或 `null` 自动适配本地固定维度服务）、`query_prefix`（仅拼在查询文本前，文档入库不拼）、`max_input_chars`（默认 `1200`，防本地 `llama.cpp` 超长整批报错）、`min_similarity`（默认 `0.56`，`bge` 建议标定至 `0.62` 左右）、`timeout_seconds`、`max_retries`、`batch_size`。 |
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

    L2 -->|"<|tool:recall:词|> (同步阻塞, 最多重调1轮)"| DeepAct["worker.recall_deep (B_deep=30 + 自适应2跳 + 原话归档兜底)\n刷新 M1 + D2 完结尾注 → 重调 L2"]
    DeepAct --> L2
    L2 -->|"普通回复"| L3["L3 过期校验 + 分气泡派发"]
    L2 -->|"<|act:silent|>"| EndV["记录主脑 Veto"]
    L2 -->|"回复末尾附 <|act:think:线索|> (异步零延迟)"| L4c["L4-c 自主多跳联想 (max_hops=3) → M1"]
    L2 -->|"回复末尾附 <|act:note:便签|>"| NoteM1["写入 M1 短期目标便签 (origin=l2_note, ≤80字)"]

    L3 -->|"延迟批评估"| L4b["L4-b 事后效用归因"]
    Epoch["Epoch 压缩 / 空闲静默 / 重置 / 04:00 差量扫尾"] --> L4a["L4-a 价值门控清洗更新 M1"]
    Dream["每日凌晨 04:00 (按群重试隔离)"] --> L4d["L4-d Dreaming 合并/压缩/遗忘/树印象"]
```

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

## 五、 Admin「记忆观测台」与「消息流水线」工程规格

> **Web 演进原则**：管理台始终**仅展示已上线运行的真实数据与能力**，不暴露任何模型密钥或原始浮点向量数组。

### 5.1 记忆观测台（[server.py](../../src/kairos/admin/server.py)、[MemoryView.tsx](../../web/admin/src/views/MemoryView.tsx)、[MemoryTreeGraph.tsx](../../web/admin/src/components/MemoryTreeGraph.tsx)）
* **后端只读接口**：
  * **`GET /api/bots/{bot_id}/memory/overview`**：返回单 Bot + 选定群的全链路快照——`config`（不含密钥的策略与模型槽位）、`m0`（实时缓冲/摘要/抽取水位）、`m1`（条数与 Token 用量/四源分布/纠错数）、`m2`（主题与叶子状态分布/Embedding 覆盖率/已知用户数）、`l4`（L4-b 归因统计、最新 Dreaming 动作拆解、近期记忆相关 `PipelineTrace` 事件）。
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

* **自动化回归**：独立临时 PostgreSQL 16 + `alembic upgrade head`，`ruff check` / `ruff format --check` / `mypy src` / `make admin-build` 零报错，全量单元与 PG 集成测试 **750+ 项全通过**。
* **真实模型隔离验证与历史会话模拟（Gemini 3.5 Flash-Lite + 智谱 `embedding-3` / 本地 `llama.cpp` 适配）**：
  * 记忆 v2 闭环：Dreaming 防废话门控、零预热 On-Demand 冷问、零字面重叠纯向量召回（余弦 `0.6168` 首轮直中）、跨群隐私隔离与改名后个人树 `Root` 印象、隔天事实更新 `superseded` 覆盖，以及 `<|tool:recall:...>` vs `deep_recall_memory` 双模式 A/B 对照；
  * 真实群 `1050660050` 历史会话本地模拟：验证 `<|act:note:...>` 短期目标主动记录与跨轮生效、`L1-b` 4/4 发言与克制沉默精准平衡、`L1-c` 借 `caption` 精准匹配 `271 吃瓜` 与 `76 赞`/`318 崇拜`（不再误用死鱼眼微笑），以及 `<|tool:recall:...>` 同步阻塞零混淆触发。
