# Kairos M4（Stage 1-D）工单总览与 Codex 并行开工指南

更新时间：2026-12-02（北京时间） · 关联 Milestone：[Stage 1-D: Adaptive Rhythm, KV-Stable Context & M0-M2 Memory Tree (M4)](https://github.com/Caspian-Lin/Kairos/milestone/3)

> **本轮范围边界**：M4 聚焦交付 **Phase 0（预设收敛与清理）+ Phase 1（动态合并窗口、统一上下文声明式门控、`QFace` 表情探测、KV 5 段前缀复用与 Epoch 压缩、`L2 <|act:think:...>`）+ Phase 2（`M0/M1/M2` 自进化记忆树、跨群 `user_qq` 实体记忆、`L4` 慢脑闭环与 Admin 记忆图谱可视化）**。**Phase 3（外部沙箱与社媒查帖）已明确暂缓至 M5**，Codex 本轮不得提前引入沙箱队列或异步查帖逻辑。
>
> **设计真值文档**：[01 总览与架构愿景](./Kairos_设计文档1202/01_Kairos_总览与架构愿景.md) · [02 Stage 1 工程实现规划](./Kairos_设计文档1202/02_Kairos_Stage1_技术栈与2C4G工程实现规划.md)

---

## 一、 M4 GitHub 工单与波次依赖（#54 ~ #60）

同一 Wave 内所有工单**文件所有权（Owned Files）严格互斥**，可安全派发多 Codex Agent 并行开发；每张工单必须先对齐 `#54`（Wave 0 契约与迁移）后再开工，最终在 `#60` 收口全链路 E2E 与 2C4G 压测。

| Wave | Issue | 标题 | 依赖 | 文件所有权（Owned Files） | 核心交付 / 对应验证 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Wave 0** | [#54](https://github.com/Caspian-Lin/Kairos/issues/54) | 预设收敛契约、数据模型、记忆树与跨群用户/表情目录 PG 迁移 | 无 | `config.py`、`models.py`、`protocols.py`、`0004_m4_adaptive_memory_and_emojis.py`、`tests/test_config.py` | 清理 `energy_*` 与 `preset is None`；新增动态窗口、`QFace`、`ActionType.THINK`、`note_text`、`M1` `origin` 枚举、跨群 `user_qq` 与 `L4`（`dreaming_hour_local=4`）契约及 PG 表 |
| **Wave 1** | [#55](https://github.com/Caspian-Lin/Kairos/issues/55) | 动态合并窗口、统一上下文单次声明式 L1-b/c 门控与 QFace 表情动态探测 | #54 | `runtime/group_session.py`、`harness/gate.py`、`harness/emoji_catalog.py`、`gateway/onebot_ws.py`、`llm/router.py`、`scripts/sync_qq_emojis.py` 及对应单测 | `DynamicCoalescer`、RPM 安全阀、`is_reply_to_bot` 进 L1-b、L1-b 消费统一 `Zone A+B+C+D-1(M1工作台)`、1+1 批量贴表情、`group_msg_emoji_like` 被动探测 |
| **Wave 1** | [#56](https://github.com/Caspian-Lin/Kairos/issues/56) | KV-Cache 5 段式前缀复用上下文组装器、Epoch 分块压缩与 `<\|act:think/note:...\|>` 解析 | #54 | `harness/context_builder.py`、`harness/compactor.py`、`harness/postprocess.py` 及对应单测 | `Zone A+B+C+D-1(统一M1工作台)+D-2(阶段尾注)`、不可变 `[HH:MM]`、Epoch 整块压缩、解析并剥离 `<\|act:think:线索\|>` 与 `<\|act:note:便签\|>` |
| **Wave 1** | [#57](https://github.com/Caspian-Lin/Kairos/issues/57) | M0/M1/M2 自进化记忆树、跨群 user_qq 实体记忆与 L4 慢脑闭环 | #54 | `memory/pg_store.py`、`memory/provider.py`、`memory/async_worker.py` 及对应单测 | 修复旧记忆 3 大 Bug、`M2→M1` 尾追加（按 `source_node_id` 去重 + LRU）、`L4-a` 含调入 `M2` 更新 `M1`、`L4-d` 防回声室护栏与 04:00 Dreaming |
| **Wave 2** | [#58](https://github.com/Caspian-Lin/Kairos/issues/58) | 运行时单路径收敛：移除旧 preset 分支，编排动态窗口、统一 KV 前缀、L2 动作触发与 L4 记忆演进 | #55, #56, #57 | `runtime/bot_instance.py`、`main.py`、`tests/runtime/test_bot_instance.py` | 清除 `preset is None` 与 `_run_legacy_gate`；`L1-b → L2` 共用 `A+B+C+D-1`；`note_text` 写入 `M1`；`think_hint` 触发 `L4-c`；Epoch 调 `L4-a`；04:00 调 `L4-d` |
| **Wave 2** | [#59](https://github.com/Caspian-Lin/Kairos/issues/59) | Admin 控制台升级：记忆查找与树形结构可视化、5 段式 KV 上下文预览与动态窗口看板 | #55, #56, #57, #58 | `admin/server.py`、`admin/config_editor.py`、`web/admin/src/**`、`src/kairos/admin/static/**`、`tests/admin/*` | 5 个记忆只读 API、`MemoryView` + `MemoryTreeGraph`（含 `B=10/30` 视野切换）、`ContextPreviewView` `Zone A~D-2` 与 `gate_reason` |
| **Wave 3** | [#60](https://github.com/Caspian-Lin/Kairos/issues/60) | M4 端到端测试矩阵、KV 前缀复用验证、跨群用户记忆与群聊实测验收手册 | #58, #59 | `tests/integration/test_m4_e2e.py`、`scripts/bench_memory.py`、`docs/M4_GROUP_TEST_CHECKLIST.md` | 全场景 E2E 回放（含 `L1-b → L2` KV 复用、`L4-a` 压缩触发、`<\|act:think:...\|>`、04:00 Dreaming、沉默不污 `M0`）、RSS `< 180 MB`、群聊验收手册 |

---

## 二、 Codex 分波次开工指令规范

1. **严格按 Wave 顺序合并**：
   * **第 1 步**：单 Agent 落地 `#54`（Wave 0）并合并至 `main`（确保后续所有分支基于统一契约与 PG `0004` 迁移）。
   * **第 2 步**：同时拉起 3 个 Codex Agent 并行执行 **Wave 1（`#55`、`#56`、`#57`）**，各 Agent 严禁修改自己 Owned Files 列表以外的文件，各自 PR 过 CI 后合入 `main`。
   * **第 3 步**：先执行 `#58`（Runtime 收敛），合并后再执行 `#59`（Admin Web + 记忆可视化）。
   * **第 4 步**：执行 `#60`（Wave 3）收口全部自动化矩阵、内存压测与实测手册。
2. **每张 PR 合入前必须执行的本地门禁**：
   ```sh
   uv run ruff check .
   uv run ruff format --check .
   uv run mypy src
   uv run pytest -q -rs
   # 涉及 #57 / #58 / #59 / #60 时额外校验独立 PG 16：
   KAIROS_TEST_PG_DSN="$KAIROS_TEST_PG_DSN" uv run pytest -m pg
   # 涉及 #59 前端修改时必须重建静态包：
   make admin-build
   ```

---

## 三、 M4 核心技术速查（供开发与 Review 对齐）

1. **`M0` 概念与统一 `M1` 工作台（极致 KV Cache 复用）**：
   * **`M0`** 是单群唯一共享的原始对话底库（`group_messages` + `session.buffer` + `context_summaries`），`L1-b` 与 `L2` 共享同一份 `M0` Epoch 缓冲。
   * **每次 `M2` 检索命中后按 `source_node_id` 去重追加到 `M1` 尾部**（`origin='m2_recalled'`，上限 12 条 / 600 tok）；因此 **`Zone D-1` 只渲染唯一的 `M1` 工作台**（含 `l4a_fact` / `m2_recalled` / `l4c_assoc` / `l2_note` 四源与说话人印象），`L1-b` 与 `L2` 共享精确到字节的 `Zone A+B+C+D-1` 前缀缓存！
2. **`L4` 慢脑层分工与可选 `<|act:note:...>`**：
   * **`L4-a`（淘汰块更新 `M1`）**：**仅在 `M0` Epoch 压缩、手动重置、每日 `04:00` Dreaming 前扫尾时触发**；`Ctx(L4-a) = 完整 M1(含本纪元调入过的 m2_recalled 与 l2_note) + 离开 M0 的旧块 → 清洗更新后 M1`，不缺历史 `M2` 背景。
   * **`L4-b`（事后效用归因）**：L3 回复后延迟 `1~3` 条人类消息或 `90s`，`worker_model` 批量判定 `used_positive` / `ignored` / `contradicted`。
   * **`L4-c`（并发 2-Hop 后台思绪联想）**：主要由 **L2 输出 `<|act:think:线索|>`** 主动触发，结果追加进 `M1` (`origin='l4c_assoc'`)。
   * **L2 极轻量便签 `<|act:note:≤40字便签|>`**：严格可选、默认不输出，仅记录明确待跟进约定，剥离后写 `M1`（`origin='l2_note'`，最多 3 条、TTL 4h）。
   * **`L4-d`（Dreaming）**：**每天凌晨 `04:00` 执行一次**，**跳过未发生纠错的 `m2_recalled` 条目防回声室**；`edge_cost` 调权/折叠/上提为确定性规则，语义合并、隐私分级与增量画像融合调 `worker_model`。
3. **`L1-b` 沉默记录位置**：仅写入 **PG `decision_audit_logs`**（`GATE_SILENT`）、**内存 `PipelineTraceStore`** 与 **`LogRingBuffer`**，**绝不写入 `M0`**，也不向 QQ 发消息。
4. **跨群 `user_qq` 抗改名与 Admin 记忆可视化**：
   * 身份只认 `(bot_id, user_qq)`，改名轨迹入 `user_global_profiles.known_aliases`；`scope_type='group'` 严禁跨群，个人低敏 `user` 树跨群锚定本群当前显示名。
   * Admin Web 新增「记忆图谱（`MemoryView`）」支持按 QQ/历史昵称/关键词搜索、渲染记忆树与 `B_normal=10` / `B_deep=30` 视野切换；`ContextPreviewView` 清晰展示 `Zone A~D-2` 与 `L1-b gate_reason`。
