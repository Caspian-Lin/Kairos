# 02｜Kairos Stage 1：技术栈与 2C4G 工程实现规划（2026-12-02 修订版）

> **文档聚焦**：本文是 [01 总览与架构愿景](./01_Kairos_总览与架构愿景.md) 的配套工程落地蓝图，面向当前 **M4 交付（Phase 0 + Phase 1 + Phase 2 + Admin 记忆可视化；Phase 3 外部沙箱暂缓至 M5）**，详述 **预设收敛清理、动态合并窗口与统一上下文的声明式门控、`QFace` 表情动态探测、KV 前缀不变 5 段式布局（`L1-b → L2` 共用前缀）与 Epoch 压缩、`M0/M1/M2` 记忆树 + 跨群 `user_qq` 实体识别、`L4` 慢脑闭环（Epoch 压缩触发 `L4-a`、`L2 <|act:think:...>` 触发 `L4-c`、每日 `04:00` `L4-d` Dreaming）** 以及 **Admin 记忆查找与树形可视化**。

---

## 一、 运行时基线与 2C4G 约束（简述）

基础设施与硬件红线沿用初版验证结论：Python 3.12 + `uvloop` + `asyncpg` + 共享 `httpx` HTTP/2 连接池（M2.1 2C4G cgroup 压测稳态 RSS **74.02 MB** `< 180 MB`）；严禁部署本地 Embedding 模型或无头浏览器，所有持久化、热盘与树形记忆收口于原生 PostgreSQL 16。

---

## 二、 阶段 0：预设收敛与历史分支清理

| 模块文件 | 待清理的历史分叉与冗余逻辑 | 收敛后的统一机制 |
| :--- | :--- | :--- |
| [src/kairos/config.py](../../src/kairos/config.py) | 删除 `GateConfig.energy_*` 与 `load_bot_profile()` 中硬编码将 `memory`/`activity`/`image_gen` 强置 `False` 和 `enabled_tools=[]` 的覆写 | 仅保留 `anya` 与 `strict`；新增 `CoalesceConfig`、`EmojiCatalogConfig`、`gate.pass_reason_to_main`、`CompactionConfig.epoch_*` 与 `MemoryConfig`（含 `dreaming_hour_local=4`、`associative_auto_enabled=False`、`memory_snapshot_max_tokens`） |
| [src/kairos/main.py](../../src/kairos/main.py) | 删除 `if profile.preset is None` 分支过滤 | 统一按预设自身开关装配 `AsyncMemoryWorker`、`PgMemoryProvider` 与 `EmojiCatalogManager` |
| [src/kairos/runtime/group_session.py](../../src/kairos/runtime/group_session.py) | 删除 `energy`、`_recover_energy()`、`consume_energy()`、`m2_enabled` 对 `preset is None` 判断 | 引入 `DynamicCoalescer`；`L1-a` 仅保留确定性规则（FSM 休眠、白名单、Bot 互刷、直达路由） |
| [src/kairos/runtime/bot_instance.py](../../src/kairos/runtime/bot_instance.py) | 删除 `_run_legacy_gate()`、全部 `forced_reply is None` 分叉以及 `energy_after`/`energy_cost` | 统一为单条流水线：`L1-a` → `L1-b` → `L1-c` → `L2` → `L3` → `L4` |
| [src/kairos/harness/context_builder.py](../../src/kairos/harness/context_builder.py) | 移除动态头部 `<memory>`/`<runtime_context>` 与每秒跳变的 `[-Xs]`，去掉 `preset is None` 分叉 | 重构为 **`Zone A + B + C + D-1(统一 M1/M2) + D-2(阶段尾注)`**，保证跨轮及 `L1-b → L2` 同轮前缀缓存最大复用 |

---

## 三、 升级后的群消息流水线与 KV 前缀复用架构

### 3.1 完整流水线拓扑（含 `M0` 共享底库、`L1-b → L2` 共用前缀与 `L4`）

```mermaid
flowchart TB
    In["OneBot 群消息到达"] --> L0["L0 规范化与写入\n1. 短ID映射 + 刷新 user_global_profiles 别名\n2. 写入唯一共享 M0 缓冲 (绝对时间 [HH:MM]) + 存 PG"]
    L0 --> Window["DynamicCoalescer 动态合并窗口\n(替代精力值: quiet_wait + max_wait + 噪声折叠)"]

    Window --> L1a{"L1-a 确定性路由 (<1ms)"}
    L1a -->|"FSM 休眠或同群Bot互刷上限"| DropA["跳过本轮"]
    L1a -->|"at Bot 或命中 trigger_names"| L2Fast["直达 L2 (强制回复)"]
    L1a -->|"引用 Bot 回复 (is_reply_to_bot)"| QuoteGate["短防抖后进 L1-b\n(携带引用标记)"]
    L1a -->|"普通群消息批次"| L1b["L1-b 单次声明式门控\nCtx(L1-b) = A+B+C+D1(统一M1)+D2(gate)"]
    QuoteGate --> L1b

    HotCache[("内存热缓存 (零DB阻塞)\n统一 M1 工作台 (含M2追加切片与L2便签)")] -.->|"完全相同的 Zone D-1"| L1b
    HotCache -.->|"完全相同的 Zone D-1"| L2

    L1b -->|"speak=false 且无表情"| EndS["写 PG审计/Trace/Log (不写 M0)"]
    L1b -->|"react_intents 非空 (0..2条)"| L1c["L1-c 批量表情映射与执行\n(1次调用 + QFace/被动发现池)"]
    L1c -->|"speak=false"| EndR["仅贴表情结束"]
    L1c -->|"speak=true"| L2["L2 主模型\nCtx(L2) = 复用 A+B+C+D1(M1) + D2(回执/动作)"]
    L1b -->|"speak=true 且无表情"| L2
    L2Fast --> L2

    L2 -->|"普通回复"| L3["L3 过期校验 + 分气泡派发"]
    L2 -->|"<|act:silent|>"| EndV["记录主脑 Veto"]
    L2 -->|"<|act:think:线索|>"| L4c["L4-c 并发 2-Hop 联想\nM2 结果追加进 M1"]
    L2 -->|"<|act:note:≤40字便签|>"| NoteM1["写入 M1 短期便签 (origin=l2_note)"]
    L3 -->|"延迟批评估"| L4b["L4-b 事后效用归因"]
    Epoch["M0 触发 Epoch 压缩 / 重置 / 04:00 扫尾"] -->|"Ctx(L4-a) = 完整M1(含调入M2) + 淘汰M0旧块"| L4a["L4-a 清洗更新 M1"]
    Dream["每日凌晨 04:00"] --> L4d["L4-d Dreaming 合并/调权/自然遗忘"]
    L4a & L4c & L4d & NoteM1 -.-> HotCache
```

### 3.2 L0 动态合并窗口详细方案（替代精力值）

* **时间边界语义**：**`quiet_wait`** 自**最新一条有意义未读消息到达时刻 `now`** 起算（滑动顺延）；**`max_wait`** 自**本批第一条（最老）未读消息 `first_at`** 起算（兜底上限）。调度公式 `deadline = min(now + quiet_wait, first_at + max_wait)`，或达到 `max_batch_meaningful` 立即出窗。
* **快车道（`0.5s / 1.5s`）**：沿用原防抖 `mention_seconds=0.5s`，合并群友“先发 `@Anya` 再发正文/图片”的拆条消息，抢占普通长窗口。
* **三档速率参数与滞回切换**（升档即时，降档需连续 60s 低于下限）：
  * **Calm**（`R < 8` 条/分）：`quiet_wait=2.0s` / `max_wait=5.0s` / `max_batch=4`
  * **Active**（`8 <= R < 25` 条/分）：`quiet_wait=4.0s` / `max_wait=12.0s` / `max_batch=8`（`<= 5` 次/分）
  * **Burst**（`R >= 25` 条/分）：`quiet_wait=8.0s` / `max_wait=25.0s` / `max_batch=15`（`<= 2.4` 次/分）
* **噪声折叠与 RPM 安全阀**：单表情包、3 条内完全复读/`+1`、长度 `<= 4` 纯语气水群照常存 `M0`/PG，但**不刷新 `quiet_wait` 不计入批上限**；Provider RPM 达 `70%` 自动将 `Active` 群抬升一档保底预留 `30%` 给快车道，达 `90%` 静默暂缓非直达门控。

### 3.3 L1-a 路由、L1-b 沉默记录位置与 L1-c `QFace` 动态探测

1. **L1-a 与 L1-b**：仅 `@Bot` 与 `trigger_names` 直达 L2；**`is_reply_to_bot` 走 `0.5s / 1.5s` 短防抖进 L1-b**（显式传 `"is_reply_to_bot": true`）。L1-b 读独立 `gate.persona_card`（温度 `0.3`）与统一 `Zone D-1` 记忆快照，**1 次**输出 `{speak, react_intents[0..2], reason}`；L1-c **1 次**批量映射执行后直接进 L2（若 `speak=true`），绝不回环询问 L1-b。
2. **L1-b 判断为沉默时写到哪里？**
   * **PG `decision_audit_logs`**：`action_type='silent'`、`stale_action='GATE_SILENT'`、完整 JSONB `gate_output`（含 `reason`、`latency_ms`、`error_type`）。
   * **内存 `PipelineTraceStore`**（默认 100 条环形）：对应 Trace 的 `L1b_model_gate` 节点标记 `status='filtered'`，在 Admin「消息流水线」可见。
   * **`structlog` + `LogRingBuffer`**（默认 500 条环形）：输出 `pipeline_decision` 事件，在 Admin「实时日志」可见。
   * **绝不写入 `M0`（`group_messages` / `session.buffer`）**，也不向 QQ 发送任何内容。
3. **L1-c `QFace` 表情动态探测**：以 **[koishijs/QFace](https://github.com/koishijs/QFace)** `_index.v2.json`（过滤 `removed: true`）+ 常用 Unicode 码点作冷启动底座，提供 `scripts/sync_qq_emojis.py` 复刻拉取逻辑从本机 NapCat 提取兜底；运行期监听 `group_msg_emoji_like` notice 事件自动标记 `verified=true`（零风控），连续失败 2 次冷却 7 天，每 6 小时精选 15~25 个注入 L1-c。

### 3.4 统一 5 段式 KV 前缀不变上下文布局（解决跨轮与 `L1-b → L2` 复用）

废除两套割裂的记忆注入格式，令 **`Ctx(L1-b)` 与 `Ctx(L2)` 共享完全一致的 `Zone A + B + C + D-1`**，仅末尾极短的 `Zone D-2` 不同：

| 区段 | 包含内容 | `L1-b` 与 `L2` 是否相同 | KV Cache 复用效果 |
| :--- | :--- | :--- | :--- |
| **`Zone A`（静态系统头）** | 固定 `<system_rules>` + `<persona>` + 固定顺序工具 Schema | **完全相同** | 跨轮跨群 **100% 命中** |
| **`Zone B`（Epoch 纪元摘要）** | `M0` 最近一次整块压缩生成的 `<context_summary>` | **完全相同** | 同一 Epoch 内 **100% 命中** |
| **`Zone C`（只追加 `M0` 历史）** | `Strict Role-Split` 对话消息；使用**不可变本地时间 `[HH:MM]`**（跨天 `[MM-DD HH:MM]`）+ 不可变静默线 | **完全相同**（共享同一份 `M0` 缓冲，仅由 L2 预算触发整块压缩） | 已有全部历史 turn **100% 命中**；到 65 条时一次性压缩最老 ~35 条进 Zone B，废除逐条左移与 `[-Xs]` |
| **`Zone D-1`（统一 `M1` 工作台）** | 仅挂在末尾 `user` turn，**不进 `M0` 历史**：`<working_memory>`（`M1` 唯一列表：老 `M1` + 按 `source_node_id` 去重追加进尾部的 `M2` 召回切片 + `L4-c` 联想 + `L2` 短期便签，以及活跃发言人跨群/本群印象） | **完全相同**（同一格式化函数产出，零差异） | **跨轮次**随时增删过期 `M1` 不破坏 `A+B+C`，新调入 `M2` 只追加尾部也利好 `D-1` 稳定；**同轮内 `L1-b → L2` 共用模型时，`L2` 直接白嫖 `L1-b` 刚缓存的 `A+B+C+D-1` 整段 KV！** |
| **`Zone D-2`（阶段专属尾注）** | **L1-b**：门控判定指令与 JSON 格式要求；**L2**：当前时刻 `HH:MM`、L1-c 贴表情回执、可选 `L1-b gate_reason`（开关 `pass_reason_to_main` 控制，Admin 预览独立标注）与 L2 动作/回复指令 | 按阶段区分（~100 tokens） | 位于全序列最后，只重算这极短一截 |

> **统一 `L2` 输出动作空间（`<|act:...|>`）**：① **`<|act:silent|>`**（主脑沉默否决）；② **`<|act:think:联想线索|>`**（M4 新增，由 `postprocess.py` 解析剥离：可附在正常回复后实现零延迟发出+后台联想，也可单独输出实现静默单想后追加进 `M1`）；③ **`<|act:note:≤40字便签|>`**（M4 新增，严格可选、默认不写，仅用于记录“等U1发图帮看构图”等短期待跟进约定，剥离后写入 `M1` 并最多保留 3 条/TTL 4h）；④ **`<|act:sandbox:...>`**（预留至 M5）；⑤ 已有 `<|act:image:...>` / `<|act:sticker:...>`。

---

## 四、 `M0 / M1 / M2` 记忆系统与 `L4` 慢脑层工程落地

### 4.1 PostgreSQL 表结构演进（`0004_m4_adaptive_memory_and_emojis.py`）

保留 `group_messages`、`context_summaries`、`user_impressions`，新增/升级核心表：
* **`user_global_profiles`**：PK `(bot_id, user_qq)`，`primary_alias`、`known_aliases JSONB`（`[{group_id, alias, first_seen_at, last_seen_at}]`，L0 入站纯规则更新）、`global_traits_summary`、`affinity_score`、`evidence_count`、`version`。
* **`user_impressions`**：PK `(bot_id, group_id, user_qq)`，增加 `evidence_count`、`version`、`last_consolidated_at`。
* **`memory_scratchpad`（`M1` 唯一工作台）**：`id, bot_id, scope_group_id, owner_user_qq, origin ('l4a_fact' | 'm2_recalled' | 'l4c_assoc' | 'l2_note'), source_node_id BIGINT NULL, source_msg_ids TEXT[], entity_qqs BIGINT[], summary_text, cue_terms TEXT[], expires_at, consolidated_at`（同群按 `source_node_id` 唯一去重追加，受上限 12 条 / 600 tokens 与最多 3 条 `l2_note` 保护）。
* **`memory_tree_nodes`（`M2` 记忆树）**：`id, bot_id, scope_type ('group' | 'user'), scope_group_id, owner_user_qq, node_type ('root' | 'topic' | 'leaf'), status ('active' | 'hot_shortcut' | 'folded_archive' | 'superseded'), title, summary_text, cue_terms TEXT[], entity_qqs BIGINT[], utility_score, embedding_json JSONB NULL, superseded_by, last_used_at, updated_at`。
* **`memory_tree_edges`**：`parent_id, child_id, bot_id, edge_cost REAL DEFAULT 2.0, edge_kind ('hierarchy' | 'shortcut'), updated_at`。
* **`memory_attribution_log`**（`L4-b` 归因）、**`memory_dreaming_logs`**（`L4-d` 审计）、**`memory_extraction_watermarks`**（`L4-a` 持久化水位）、**`reaction_emoji_catalog`**（`QFace` + 被动探测目录）。

### 4.2 双作用域 `Budgeted Best-First` 检索与 `M2 → M1` 追加机制

同时检索当前群树（`scope_type='group', scope_group_id=group_id`）与活跃发言人个人树（`scope_type='user', owner_user_qq IN active_qqs`），注入时把跨群个人记忆**统一锚定为本群当前显示名**，严禁跨群泄露他群名片或他群群事件。日常预算 `B_normal = 10.0` 自动剪枝淘汰冷门分支；明确追问旧事触发 `deep_recall_memory` 将预算放宽至 `B_deep = 30.0` 并支持再巩固。**只读检索绝不修改 `last_used_at` 或 `edge_cost`**（彻底修复旧版 `_RECALL_NOTES` 查询刷新 Bug）。

**`M2 → M1` 尾追加规则**：每次 `M2` 检索命中后，新命中的叶子按 `source_node_id` 去重**追加到 `M1` 工作台尾部**（`origin='m2_recalled'`，已有条目保持顺序不动）；当 `M1` 达到 12 条上限时，优先按 LRU 淘汰最早调入的 `m2_recalled` 切片。因此 `Zone D-1` 只需要渲染唯一的 `M1` 列表。

### 4.3 `L4` 慢脑层四个子阶段工程规格

1. **`L4-a` 淘汰块草稿增量更新（调 `worker_model`，大幅降频）**
   * **触发时机（仅 3 处）**：① **`M0` 触发 Epoch 压缩**（`Ctx(L4-a) = 完整 M1(含本纪元调入的 m2_recalled 与 l2_note) + 本次被压缩淘汰出 M0 的旧块` → 产出清洗更新后的 `M1`）；② **Admin 手动重置上下文前**；③ **每日 `04:00` `L4-d` Dreaming 前对当日未触发过压缩的静默群做一次尾部抽取**。
   * **收益**：既因为只处理离开 `M0` 的旧块而与活跃 `M0` 天然零重叠，又能结合本纪元 `L2` 实际看过的 `M2` 切片更新事实、顺手清理过时的 `m2_recalled` 与已兑现的 `l2_note`，并保留 `is_bot` 发言以捕获 Bot 承诺与纠错证据。
2. **`L4-b` 事后效用归因（调 `worker_model` 批量裁决）**
   * L3 发射后记录 `memory_attribution_log(pending)`（关联当前 `M1` 中带 `source_node_id` 的切片），等群内推进 `1~3` 条人类消息或 `90s` 后，由 `worker_model` 裁决为 `used_positive` / `ignored` / `contradicted`。
3. **`L4-c` 并发 2-Hop 后台思绪联想循环（L2 `<|act:think:...>` 主动触发为主）**
   * **主触发**：`postprocess.py` 从 L2 输出剥离 `<|act:think:线索|>` 后异步拉起（`associative_auto_enabled` 默认 `False` 省额度；6s 超时、硬上限 2 跳）。
   * **流程**：Hop 1 调 `worker_model` 结合该线索、近期对话与顶层 `M2` 枝目录（~300 tokens）生成 1~3 个隐藏 query；Hop 2 在 PG 展开 `M2`（最多跨枝 1 跳），把结果按 `source_node_id` 去重追加进 `M1` 尾部（`origin='l4c_assoc'`，TTL 15m）供后续 `L1-b` 与 `L2` 消费。
4. **`L4-d` Dreaming 离线整理与自然遗忘（每日凌晨 `04:00` 执行一次）**
   * 按配置 `memory.dreaming_hour_local: int = 4`（Asia/Shanghai，加小幅随机抖动，支持 Admin/测试手工触发）每日跑批（支持 `dry_run` / `active`）：
   * **防回声室护栏**：合并当日 `M1` 晋升入 `M2` 时，**跳过未发生纠错的 `origin='m2_recalled'` 条目**（防止从 `M2` 调入 `M1` 的老记忆自我复制写回 `M2`）。
   * **确定性数学调权**：`used_positive` (`*0.78`, 下限 `0.4`)；**连续 `>=2` 次 `ignored`** (`+0.6`, 上限 `18.0`)；7 天未碰 (`+0.4`)；`edge_cost >= 9.5` 且 14 天未用折叠为 `folded_archive`；30 天 `>=3` 次正向使用且无反证建 Root `shortcut`（`0.8`）；`contradicted` 立即标 `superseded`（`20.0`）。
   * **模型语义合并**：将合法 `l4a_fact` / `l2_note` 合并进 `M2` 叶子并严格分类 `scope_type`（`group` vs `user`），增量融合 `user_global_profiles` 与 `user_impressions`，扩充 `cue_terms`。

---

## 五、 Admin 记忆查找、树形结构可视化与 Web 演进标准

> **Web 演进唯一原则**：Admin Web（`web/admin/`）**仅展示已实现并上线运行的真实能力**，不做规划态占位（Phase 3 延后至 M5，故 M4 不含沙箱面板）。

* **后端 5 个只读接口**（[src/kairos/admin/server.py](../../src/kairos/admin/server.py)）：`/memory/tree`（支持 `scope_type=group|user` 与 `budget=10|30`）、`/memory/search`（支持关键词、`cue_terms`、`user_qq`、**历史昵称匹配 `known_aliases`**）、`/memory/scratchpad`（展示 `M1` 四类 `origin` 徽标与关联 `source_node_id`）、`/memory/users`、`/memory/dreaming/logs`；并升级 `/context` 返回 `Zone A / B / C / D-1(统一M1) / D-2` 与独立 `gate_reason`。
* **前端新增「记忆图谱（`MemoryView.tsx` + `MemoryTreeGraph.tsx`）」**：多维搜索（含跨群改名轨迹）、互动树形可视化（`edge_cost`、`path_cost`、虚线捷径边）、`B_normal (10.0)` vs `B_deep (30.0)` 视野切换高亮剪枝节点、节点详情抽屉（`source_msg_ids` / `L4-b` 归因 / `L4-d` 审计）及 `M1` 来源标签（`l4a_fact` / `m2_recalled` / `l4c_assoc` / `l2_note`）。
* **既有页面升级**：`ContextPreviewView.tsx` 分段渲染 `Zone A~D-2` 并独立高亮 `L1-b gate_reason`；`PipelineFlowchart.tsx` / `TracesView.tsx` / `ControlView.tsx` 移除 `energy`，展示单次门控、批量表情、`think_hint`/`note_text` 动作与动态合并窗口档位。

---

## 六、 M4 分波次实施与验收（概览）

详细 GitHub 工单（[#54](https://github.com/Caspian-Lin/Kairos/issues/54)~[#60](https://github.com/Caspian-Lin/Kairos/issues/60)）与互斥 `Owned Files` 见 [M4_WORK_ORDERS.md](../M4_WORK_ORDERS.md)：**Wave 0 (#54)** → **Wave 1 并行 (#55, #56, #57)** → **Wave 2 (#58, #59)** → **Wave 3 (#60)**。
