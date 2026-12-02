# 01｜Kairos（知时）架构演进与核心设计（2026-12-02 修订版）

> **文档定位**：本目录（`Kairos_设计文档1202`）基于 Stage 1（M1~M3）线上联调与压测基线演进，聚焦当前最核心的工作：**门控参与度与自然节奏治理**、**自适应检索成本的 `M0/M1/M2` 树形记忆与 `L4` 慢脑演进体系（含跨群 `user_qq` 实体识别）**、**Admin 记忆查找与树形可视化**，并确立**跨轮次且同轮 `L1-b → L2` 共用前缀的 KV Cache 友好上下文架构**。
> - **排期边界**：**Phase 3（外部沙箱与社媒查帖）暂缓至 M5**，当前 M4 工单集中交付 Phase 0~2 与 Admin 记忆可视化。
> - **历史对照**：初版设计（[01 总览](../Kairos_设计文档/01_Kairos_总览与架构愿景.md)、[02 Stage 1 规划](../Kairos_设计文档/02_Kairos_Stage1_技术栈与2C4G工程实现规划.md)）完整保留作归档；Stage 2（30B MoE 微调与蒸馏）当前非重点，本轮暂不展开，仅保留数据审计埋点接口。
> - **配套工程文档**：[02_Kairos_Stage1_技术栈与2C4G工程实现规划.md](./02_Kairos_Stage1_技术栈与2C4G工程实现规划.md) · [M4 工单总览](../M4_WORK_ORDERS.md)

---

## 一、 现状基线与产品收敛（非重点背景简述）

Kairos（知时）定位为**“在场群友型（Social Presence）+ 严格可控型”QQ 群聊 Bot 引擎**，目前已在 WSL2 + 原生 PostgreSQL 16 + NapCat（OneBot v11 反向 WebSocket）跑通基础链路（2C4G 同等约束下稳态 RSS 约 74 MB，核心交互、视觉读图、分气泡发送与过期校验均已就绪）。

为消除架构分叉并集中打磨真实群聊体验，本轮对产品形态做一次明确收敛：

1. **全面收敛为双预设运行态（`anya` 与 `strict`）**：彻底移除早期 M2/M3 遗留的 `profile.preset is None` 旧分支、`_run_legacy_gate` 以及硬编码的预设功能冻结锁，所有能力（门控、记忆、后台活动）统一由对应配置开关驱动。
2. **废弃人为“精力值（Energy）”设定**：删除固定数值精力条与每分钟恢复速率，改用**动态合并窗口（Dynamic Coalescing Window）**自然吸收高频刷屏、保护 API 额度。

---

## 二、 核心交互架构升级：灵活参与、自然节奏与极致 KV 复用

### 2.1 动态合并窗口替代精力值

不靠人为扣“体力值”，而是让消息进入 L1-b 的**防抖与合并窗口**随群聊热度和噪声自动伸缩：

* **双计时边界语义**：
  * **`quiet_wait`（静默等待 / 滑动防抖）**：自**最新一条有意义未读消息**起算。在 `Burst` 档位下等 `8s`，期间再来有效消息就顺延 `8s`。
  * **`max_wait`（最长强制等待 / 批首兜底上限）**：自**本批第一条（最老）未读消息**起算（如 `Burst` 档位最多 `25s`），防止连续聊天饿死 Bot。
  * **触发时刻**：`deadline = min(now + quiet_wait, first_at + max_wait)`，或窗口内有意义消息数达到 `max_batch_meaningful` 立即出窗。
* **快车道保留短防抖（`0.5s / 1.5s`）**：沿用原有防抖机制（`mention_seconds = 0.5s`），用于合并群友拆条发的“第一句 `@Anya` + 第二句正文/图片”。
* **普通消息三档动态合并 + 噪声静默折叠**：按单群近 60 秒消息速率在 **Calm（`2.0s / 5.0s`）**、**Active（`4.0s / 12.0s`）** 与 **Burst（`8.0s / 25.0s`）** 间带滞回切换。纯表情包、复读 `+1`、极短水群照常写入 `M0` 与数据库，但**不重置 `quiet_wait`、不计入 `max_batch_meaningful`**，高频群 L1-b 请求可自然压缩 **70%~85%**。

### 2.2 统一上下文视图（`Ctx(L1-b)` / `Ctx(L2)`）、动作空间与 `is_reply_to_bot` 分流

首先明确概念边界：**`M0` 不是某一个模型专属的上下文，而是单群唯一共享的原始对话记录与当前纪元状态**（PG `group_messages` + 内存只追加 `session.buffer` + 纪元 `<context_summary>`）。`L1-b`、`L2`、`L4-a` 均基于 `M0` 构建各自视图，且 **`L1-b` 与 `L2` 接收完全一致的 `M1/M2` 记忆注入块（不再做两套割裂的拼接格式）**！

```mermaid
flowchart LR
    Msg["L0 聚合与动态窗口"] --> L1a{"L1-a 确定性路由"}
    L1a -->|"@Bot / 触发词"| Direct["直达 L2 (要求必答)"]
    L1a -->|"引用 Bot 回复 (is_reply_to_bot)"| QuoteGate["短防抖后进 L1-b\n(携带引用提示)"]
    L1a -->|"普通群消息"| L1b["L1-b 单次动作计划\nCtx(L1-b) = A+B+C+D1(统一M1) + 门控尾注"]
    QuoteGate --> L1b

    L1b -->|"speak=false 且无表情"| EndS["记录沉默至审计/Trace/Log\n(不写入 M0)"]
    L1b -->|"react_intents 非空"| L1c["L1-c 批量表情映射与执行\n(1 次调用 + QFace/被动发现池)"]
    L1c -->|"speak=false"| EndR["仅贴表情结束"]
    L1c -->|"回执直传 (不回环 L1-b)"| L2["L2 主模型\nCtx(L2) = 复用 A+B+C+D1(统一M1) + 回执/动作尾注"]
    L1b -->|"speak=true 且无表情"| L2
    Direct --> L2

    L2 -->|"普通回复正文"| L3["L3 过期校验与发送"]
    L2 -->|"<|act:silent|>"| Veto["主脑沉默否决"]
    L2 -->|"<|act:think:线索|>"| L4c["L4-c 异步 2-Hop 联想\n检索 M2 追加进 M1"]
    L2 -->|"<|act:note:≤40字便签|>"| NoteM1["写入 M1 短期便签 (origin=l2_note)"]
    L0Comp["M0 触发 Epoch 压缩时"] -->|"Ctx(L4-a) = 完整 M1(含调入M2) + 淘汰旧 M0 块"| L4a["L4-a 提炼清洗 M1"]
    L3 -->|"延迟批评估"| L4b["L4-b 事后效用归因"]
    Night["每日凌晨 04:00"] --> L4d["L4-d Dreaming 离线整理与遗忘"]
```

1. **统一 `M1` 工作台注入 + 前缀不变的 KV Cache 极致复用（5 段式上下文布局）**：
   把请求上下文拆分为 5 段，**`M1` 工作台与所有瞬态尾注永远只拼在最后一条 `user` turn 尾部（绝不回写进 `M0` 历史 turn）**：
   * **`Zone A`（静态系统头，跨轮跨群 100% 不变）**：固定 `<system_rules>` + `<persona>` + 固定顺序工具 Schema。
   * **`Zone B`（Epoch 纪元摘要，仅压缩时变）**：`M0` 上一次整块压缩固化的 `<context_summary>`。
   * **`Zone C`（严格只追加的 `M0` 对话历史，Epoch 内 100% 不变）**：`M0` 缓冲使用**不可变绝对本地时间 `[HH:MM]`**（跨天 `[MM-DD HH:MM]`）+ 不可变静默分隔线（彻底废除秒级跳变的 `[-Xs]`），且**只有一条共享 `M0` 缓冲，按 L2 的预算水位做 Epoch 整块压缩**（`L1-b` 不单独触发压缩）。
   * **`Zone D-1`（统一工作记忆台 `M1`，`L1-b` 与 `L2` 完全一致）**：**每次 `M2` 树检索命中（含常规预热与 `L4-c` 联想）后，结果按 `source_node_id` 去重并追加到 `M1` 尾部；`Zone D-1` 只渲染唯一的 `M1` 工作台（含老 `M1`、本次追加的 `M2` 切片、活跃跨群/本群发言人印象以及 `L2` 自记的短期便签）**。好处有三：① 认知模型完全统一（不再割裂拼接 `M1` 和 `M2`）；② 既有 `M1` 条目不动、新调入切片只往尾部追加，`Zone D-1` 自身也更利好 KV 缓存；③ 等到 Epoch 压缩触发 `L4-a` 时，**`L4-a` 能完整看到本纪元内 `L2` 曾从 `M2` 调入过哪些背景切片**，不丢失前后文因果！同轮内 `L1-b → L2` 共用同一模型槽时，**`L2` 直接复用 1 秒前 `L1-b` 刚算完的 `Zone A+B+C+D-1` 全量前缀缓存**，只需重算末尾 `Zone D-2`。
   * **`Zone D-2`（阶段专属极短尾注）**：对 `L1-b` 是门控判定任务说明；对 `L2` 是 L1-c 贴表情回执、当前本地时刻、`gate.pass_reason_to_main` 开关控制的 `L1-b gate_reason`（在 Admin「Context 预览」中独立标出）与本轮动作约束。
2. **`is_reply_to_bot` 交由 L1-b 判断 + 单次声明式动作计划**：
   * 仅 `@Bot` 与 `trigger_names` 强制直达 L2；**`is_reply_to_bot` 走 `0.5s / 1.5s` 短防抖进 L1-b**，判断是否真的需要回复。
   * `L1-b` 一次输出 `{speak, react_intents[0..2], reason}`，若有贴表情意图则 `L1-c` 一次批量执行（基于 **`koishijs/QFace`** `_index.v2.json` + 本机 NapCat 兜底脚本 + `group_msg_emoji_like` 被动探测池），再也不回环询问 `L1-b`。
   * `L1-b` 判沉默时**只写 PG `decision_audit_logs`、内存 `PipelineTrace` 与实时日志**，绝不污染 `M0`。
3. **统一的 `L2` 输出动作空间（`<|act:...|>`）**：
   * **`<|act:silent|>`**：主模型沉默否决。
   * **`<|act:think:联想线索|>`** *(M4 新增)*：L2 主动触发 **`L4-c` 后台思绪联想**（可附在正常回复后剥离发送、零延迟，也可单独输出静默思考），结果追加进 `M1`。
   * **`<|act:note:≤40字便签|>`** *(M4 新增，严格可选)*：极轻量的短期自我便签（默认不输出，仅在有明确待跟进约定/短期念头时附带，如“等U1发新线稿帮看构图”）。发群前由后处理剥离并写入 `M1`（`origin='l2_note'`，每群至多留 3 条、TTL 4 小时），让后续 `L1-b` 一眼看懂群友隔一会丢进来的图或消息是在接刚才的约定，不做重型日程/目标规划器。
   * **`<|act:sandbox:...>` / 沙箱异步查帖工具** *(预留至 M5)*；保留已有的 `<|act:image:...>` / `<|act:sticker:...>` 媒体动作。

---

## 三、 `M0 / M1 / M2` 记忆系统与 `L4` 慢脑演进体系（核心专题）

### 3.1 三层记忆与跨群 `user_qq` 实体绑定

| 记忆层级 | 载体与生命周期 | 回答的核心问题 | 注入位置与关系 |
| :--- | :--- | :--- | :--- |
| **`M0` 原始对话与纪元缓冲** | `group_messages` + `session.buffer` + `context_summaries` | **“本群这一纪元聊了什么？”** | 所有阶段共享底库；经视图渲染为 **Zone B + Zone C** |
| **`M1` 热盘短期记忆（唯一工作台）** | PG `memory_scratchpad`（按 `origin` 分四源：`l4a_fact` / `m2_recalled` / `l4c_assoc` / `l2_note`，硬上限 12 条 / 600 tok） | **“刚离开 M0 的重要事实 + 本纪元从 M2 调入的记忆 + 刚联想出的线索 + 短期自我便签是什么？”** | **统一且唯一地注入 Zone D-1**（`M2` 召回命中后按 `source_node_id` 去重追加进 `M1` 尾部） |
| **`M2` 自进化长期记忆树** | PG `memory_tree_nodes` / `edges` + `user_global_profiles` + `user_impressions` | **“群友是谁（跨群）、群与个人有哪些长期事实？”** | 不单独拼接；检索命中后追加到 **`M1` 尾部**再经 **Zone D-1** 进入上下文 |

* **跨群用户记忆绑定（抗改名 + 隐私隔离）**：
  身份永远锚定不可变的 `(bot_id, user_qq)`。新增 **`user_global_profiles`** 表（入站改名零模型成本自动追加 `known_aliases`）；`M2` 树分为 **`scope_type = 'group'`**（本群共同记忆，严格禁跨群）与 **`scope_type = 'user'`**（仅存个人低敏稳定特征与偏好），注入任意群时始终**锚定该群友在本群的当前显示名**，绝不泄露他群群名片与群隐私。

### 3.2 树形动态 Retrieve 成本：`edge_cost` 统一 Rerank 与自然遗忘

```mermaid
flowchart TB
    Root["群/用户 M2 记忆树根节点\n常规预算 B_normal = 10.0 | 深挖预算 B_deep = 30.0"]

    Root -->|"edge_cost = 1.2 (高频主题)"| T1["主题枝: 群友硬件与装机\ncue_terms: 显卡/5080/装机/笔记本"]
    Root -->|"edge_cost = 2.0 (活跃画师梗)"| T2["主题枝: 插画与约稿日常\ncue_terms: 画师/线稿/约稿/摸鱼"]
    Root -->|"edge_cost = 14.5 (长期冷门, 已折叠)"| T3["主题枝: 去年秋游聚餐 (folded_archive)\ncue_terms: 火锅/团建/高新区"]

    T1 -->|"edge_cost = 0.8 (热捷径)"| L1["叶子: user_qq=1002 上周刚把显卡换成 5080 (已覆盖旧 4070)"]
    T1 -->|"edge_cost = 8.5 (闲置渐冷)"| L2["叶子: user_qq=1004 曾问过显示器支架尺寸"]
    T2 -->|"edge_cost = 1.1 (高实用率)"| L3["叶子: Anya 答应过帮 user_qq=1001 看一张草稿构图"]
    T3 -->|"edge_cost = 4.0 (累计 path_cost 18.5 > B_normal)"| L4["叶子: 去年十月群聚餐吃的是潮汕牛肉火锅"]
```

从根节点执行 **Budgeted Best-First 展开**（`effective_score = relevance - α * path_cost`）：累计 `path_cost > B_normal (10.0)` 自动剪枝实现**结构性自然遗忘**；明确追问旧事触发 Deep Recall 放宽至 `B_deep = 30.0` 捞出并降成本实现**再巩固**。

### 3.3 `L4` 慢脑层：极低频 `L4-a`、主动触发 `L4-c` 与每日凌晨 `L4-d` Dreaming

| `L4` 子阶段 | 触发时机与频率 | 是否调模型与上下文 (`Ctx`) | 核心判断依据与作用 |
| :--- | :--- | :--- | :--- |
| **`L4-a` 淘汰块草稿更新**（`M0 → M1`） | **大幅降频：仅在以下 3 刻触发** ① `M0` 触发 Epoch 压缩淘汰旧块时；② Admin 手动重置上下文前；③ 每日凌晨 `04:00` Dreaming 前兜底扫尾未压缩尾块 | **是（`worker_model` 1 次）**；`Ctx(L4-a) = 完整 M1(含本纪元调入的 m2_recalled 与 l2_note) + 本次退出 M0 的旧块 → 清洗更新后 M1` | **直接结合 `L2` 本纪元真实调入过的 `M2` 背景与旧 `M1` 做增量更新**：保留重要数字/承诺/纠错（含 `is_bot` 发言），清理话题已翻篇的旧 `m2_recalled` 切片与过期 `l2_note` 便签，滤掉 ~90% 水群废话。**因为只处理离开 `M0` 的旧块，更新后的 `M1` 与活跃 `M0` 天然 100% 互斥！** |
| **`L4-b` 事后效用归因** | L3 回复发出后，等群内推进 `1~3` 条人类消息或 `90s` 后异步批评估 | **是（`worker_model` 批处理）** | 输入「Zone D-1 注入的 `M2` 相关条目（含 `m2_recalled` / `l4c_assoc` 的 `source_node_id`）+ Bot 回复 + 群友后续反应」，裁决 `used_positive` / `ignored` / `contradicted`。 |
| **`L4-c` 2-Hop 后台思绪联想循环** | **主要由 L2 输出 `<|act:think:线索|>` 主动触发**（可选低频冷却兜底默认关闭）；总超时 6s、上限 2 跳 | **Hop 1 调 `worker_model`**；Hop 2 跑 PG 展开 | Hop 1 结合 `<|act:think:...>` 线索、近期对话与顶层 `M2` 枝目录推理隐藏 query；Hop 2 展开 `M2` 并将联想结果按 `source_node_id` 去重追加进 **`M1` 尾部**（`origin='l4c_assoc'`），供后续 `L1-b` 与 `L2` 自然接出。 |
| **`L4-d` Dreaming 离线整理与遗忘** | **每天一次，凌晨 `04:00`**（本地低峰时段 + 随机微抖动，支持手工触发用于测试） | **调权/折叠/上提全为确定性规则**；语义合并入 `M2` 与隐私分类调 **`worker_model`** | 先执行一次静默群 `L4-a` 扫尾，再把当日 `M1` 合并晋升为 `M2` 叶子（**护栏：跳过未发生纠错的 `origin='m2_recalled'` 条目，严防回声室自我复制**；严格分 `group`/`user` 树）、增量融合跨群/本群画像并扩充 `cue_terms`；按 `L4-b` 累积账本确定性更新 `edge_cost`、折叠过冷节点（`>=9.5` 且 14 天未用）与上提热捷径（30 天 `>=3` 次正向使用）。 |

---

## 四、 Admin 记忆查找与树形结构可视化（M4 核心能力）

在 Admin Web 新增独立的 **「记忆图谱（Memory Explorer）」** 视图（只展示真实落库运行的 PG 数据）：
1. **多维度精准查找**：支持按 `bot_id`、群号、`user_qq`、历史昵称（检索 `known_aliases`）、关键词/`cue_terms` 与节点状态搜索 `M1` 与 `M2`，并查看跨群改名轨迹。
2. **互动式树形结构可视化**：渲染 `Root → 主题枝 → 叶子` 与虚线 `hot_shortcut` 边，标注 `edge_cost` 与 `path_cost`；一键切换 **`B_normal = 10.0`** 与 **`B_deep = 30.0`** 视野，直观高亮自然遗忘（剪枝）节点与 `L4-b`/`L4-d` 审计日志。

---

## 五、 1202 后 Stage 1 演进路线图（M4 范围 vs M5 延后）

* **M4（当前交付：Phase 0 + Phase 1 + Phase 2 + Admin 记忆可视化）**：Wave 0（[#54](https://github.com/Caspian-Lin/Kairos/issues/54)）→ Wave 1（[#55](https://github.com/Caspian-Lin/Kairos/issues/55), [#56](https://github.com/Caspian-Lin/Kairos/issues/56), [#57](https://github.com/Caspian-Lin/Kairos/issues/57)）→ Wave 2（[#58](https://github.com/Caspian-Lin/Kairos/issues/58), [#59](https://github.com/Caspian-Lin/Kairos/issues/59)）→ Wave 3（[#60](https://github.com/Caspian-Lin/Kairos/issues/60)）。
* **M5（后续迭代：Phase 3 外部沙箱暂缓至此处）**：外部沙箱隔离队列、X/小红书分层查帖、远程图片 SSRF 安全管道与闲时主动分享。
* **Admin Web 演进原则**：管理台始终**仅展示已上线运行的真实能力与数据**（不做规划态占位），`ContextPreviewView` 同步清晰展示 `Zone A~D-2` 分区与 `L1-b gate_reason`。
