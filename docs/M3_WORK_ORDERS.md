# Kairos M3（Stage 1-C）工单总览与群聊端到端测试手册

更新时间：2026-12-01（北京时间） · 关联 Milestone：[Stage 1-C: Bio-FSM, Slow-Brain Sandbox & Ops Admin (M3)](https://github.com/Caspian-Lin/Kairos/milestone/2)

---

## 一、当前本机已先行落地的能力（可直接测试）

在正式推进 M3 排期前，以下改进已在本机代码库落地并通过单测：

1. **React + Vite Admin 决策流程图台**：支持两阶段 9 节点流程图（`L0 → L1-a → L1-b → HotMemory` 与 `L2 → MainLLM → PostProcess → L3 → Dispatch`）、分流命中高亮、点击节点查看结构化判定依据与耗时瀑布条。
2. **多触发词匹配（`trigger_names`）**：支持 `anya`（大小写不敏感 + 英文词边界保护，不误触 `tanya`/`banyan`）与 `安雅`。
3. **短句分段发送（`reply_split`）与可配置戳一戳（`poke_reply`）**：支持 `||` 或空行自动拆分多气泡、仅首条挂 QQ 引用回复、气泡间拟人停顿；`poke_reply: ""` 关闭固定 `QAQ` 回复。
4. **Anya 精简人设（[1.yaml](../config/bots/1.yaml)）**：去掉易引发小模型“背设定”的静态意象清单，保留慢热随性的数字插画师身份与“说完就停”的节奏。

---

## 二、M3 GitHub 工单与波次依赖（#46 ~ #52）

同一 Wave 内所有工单**文件所有权（Owned Files）严格互斥**，可安全并行开发；每项核心能力均绑定了自动化 E2E 用例（见 #52 `tests/integration/test_m3_e2e.py`）。

| Wave | Issue | 标题 | 依赖 | 覆盖模块 / 核心能力 | 对应 E2E 测试 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Wave 0** | [#46](https://github.com/Caspian-Lin/Kairos/issues/46) | 生物节律 FSM、慢脑沙箱工作区、异步活动与媒体发送配置契约 | 无 | `config.py` / `models.py` / `protocols.py` / `0003_m3_inspiration_queue.py` | 契约校验 & Alembic 迁移 |
| **Wave 1** | [#47](https://github.com/Caspian-Lin/Kairos/issues/47) | 生物节律 FSM、两级门控增强与会话手动上下文原语 | #46 | `runtime/fsm.py`、`runtime/group_session.py`、`harness/gate.py`（休眠拦截、门控统计、重置/压缩原语） | `test_e2e_gate_and_fsm_branches` |
| **Wave 1** | [#48](https://github.com/Caspian-Lin/Kairos/issues/48) | 短生命周期工具沙箱子上下文与 OneBot 沙箱图片发送 | #46 | `harness/tool_sandbox.py`、`gateway/onebot_ws.py`（隔离执行工具防客服腔、沙箱路径校验发图） | `test_e2e_ephemeral_tool_sandbox_loop` |
| **Wave 1** | [#49](https://github.com/Caspian-Lin/Kairos/issues/49) | 慢脑沙箱工作区、社媒浏览、异步生图与表情包管理插件 | #46 | `sandbox/workspace.py`、`activities/{twitter_rss,image_gen,sticker_curator}.py`、`memory/{pg_store,async_worker}.py` | `test_e2e_slow_brain_workspace_rss_image_and_sticker` |
| **Wave 2** | [#50](https://github.com/Caspian-Lin/Kairos/issues/50) | 运行时快慢双脑编排、结构化决策分支日志与手动上下文控制 | #47, #48, #49 | `runtime/bot_instance.py`、`harness/context_builder.py`、`main.py`（快慢隔离、`pipeline_decision` 日志、手动重置/压缩方法） | `test_e2e_fast_slow_isolation_nonblocking` |
| **Wave 2** | [#51](https://github.com/Caspian-Lin/Kairos/issues/51) | Admin 完整控制台：手动开新上下文/手动压缩、日志决策分支联动与全量设置 | #50 | `admin/{server,config_editor}.py`、`web/admin/*`（开新上下文/手动压缩按钮、日志→流程图跳转、全量设置、沙箱画廊） | `test_e2e_admin_manual_compact_reset_and_decision_logs` |
| **Wave 3** | [#52](https://github.com/Caspian-Lin/Kairos/issues/52) | 核心功能端到端测试矩阵、2C4G 内存压测与群聊实测验收手册 | #50, #51 | `tests/integration/test_m3_e2e.py`、`scripts/bench_memory.py`、`docs/M3_GROUP_TEST_CHECKLIST.md` | 6 条端到端回放全通 + RSS `< 180 MB` |

---

## 三、Admin 重点新增设计说明（#50 + #51）

### 1. 开全新上下文（`POST /api/bots/{bot_id}/groups/{group_id}/context/reset`）
- **解决的痛点**：改完人设或对话歪掉时，不再需要手动连 PostgreSQL `DELETE` 或重启进程。
- **执行流程**（在群 `pipeline_lock` 内原子完成）：
  1. 清空该群 `GroupSession.buffer` 与 `summaries`，重置 `ThreadTracker`；
  2. 推进 `context_generation` 并轮换 `llm_session_id`（正在推理中的旧请求返回后会自动作废，不会写回旧内容）；
  3. 立即向 `context_summaries` 写入一条空 `summary_text` 的重置水位线——**即使后续重启 Kairos，也不会把重置前的旧消息重新读回热上下文**；
  4. 可选参数 `clear_hot_memory: true` 可一并清除该群内存热缓存。

### 2. 手动压缩当前群上下文（`POST /api/bots/{bot_id}/groups/{group_id}/context/compact`）
- **解决的痛点**：长对话还没到 64k 自动阈值时，想主动“收拢当前记忆、腾出干净窗口”可直接点按钮触发。
- **执行流程**：
  1. 在 `pipeline_lock` 下对当前 `session.buffer` 立即调用 `DefaultContextCompactor`；
  2. 写入新摘要并按水位线裁剪 `buffer`，同步更新热缓存；
  3. Admin 页面实时回显压缩状态、尝试次数、压缩前后估算 Token 与新摘要正文。

### 3. 实时日志展示决策分支并与流程图联动
- 每次流水线结束（含拦截、沉默、贴表情、Veto、防复读、过期丢弃、多气泡发送），后端统一输出一条 `pipeline_decision` 日志，携带 `trace_id`、`fsm_state`、`outcome`、`decision_branch`（例如 `FSM:CHATTING -> L1a:pass -> L1b:pass -> Tool:1 -> LLM -> L3:d2 -> SEND_WITH_REPLY`）。
- Admin「实时日志」支持**“仅看决策日志”**过滤，每条日志展示彩色决策路径胶囊与**“查看流程图”**按钮，点击直接切到「消息流水线」并定位到对应 `trace_id`。

---

## 四、群聊端到端实测手册（发一条看一步）

### A. 本机当前即可在群里直接验证的项

| 测试项目 | 在测试群怎么做 | 群内预期表现 | 在 Admin（`127.0.0.1:8081`）里看什么 |
| :--- | :--- | :--- | :--- |
| **1. 触发词与词边界** | 依次发 `anya 你好`、`ANYA 在干嘛`、`安雅看看`、`tanya今天真冷` | 前三条触发回复；`tanya...` 不作为喊名触发 | 消息流水线 `L0_ingest` 查看 `mentions_bot_name` 与 `addresses_bot` 布尔徽章 |
| **2. 短句分段气泡** | 问一个可以分两句回答的问题（如 `anya 你平时画什么，顺便吐槽下今天的天气`） | 如模型输出含 `\|\|` 或空行分段，会分 2~3 条气泡间隔发出 | `dispatch` 节点查看 `拆分发送气泡数 (sent_bubbles)` 与 `message_ids` |
| **3. 补引用防插楼** | `@Anya` 提问后，2 秒内用另一个号或自己连发 3 条水群消息把原消息顶上去 | 群里收到带**QQ 引用原提问**的回复；若分多气泡，仅第一条带引用 | `L3_stale_check` 查看 `delta` 落在 `2 ≤ Δ ≤ 5` 区间，分支pill「补引用发送」显示 **命中** |
| **4. 戳一戳静默** | 在群里双击头像戳一戳 Bot | 不再自动回 `QAQ` | 实时日志中无 `poke` 动作发送记录 |

### B. M3 工单合并后逐项验收的群聊剧本（对应 #52 6 条 E2E）

| 验收功能 | 群聊 / Admin 操作步骤 | 预期结果与验收标准 |
| :--- | :--- | :--- |
| **1. FSM 休眠与两级门控** | ① 将 Bot 设为 `SLEEPING` 后在群里闲聊；② 切回 `CHATTING` 并开启 `gate`，发纯表情/水群话术与感兴趣话题 | ① 休眠期零发言、`L1a` 拦截理由为 `fsm_sleeping`；② 水群触发 `GATE_SILENT` / `GATE_REACT` 贴表情，感兴趣话题放行或主脑 Veto；日志与流程图分支一致 |
| **2. 工具沙箱防客服腔** | 开启工具并在群里问需要查工具的问题（如查链接/状态） | 工具在隔离沙箱执行后由主脑转述，群回复保持 Anya 平时口吻，无客服腔、无工具报错堆栈泄露 |
| **3. 慢脑逛社媒 & 异步生图** | 等待/触发一次慢脑 `BROWSING` 周期，在 Admin「沙箱工作区」看到新生成画作或笔记后，在群里提及相关意象或等待静默分享 | 群内自然聊起刚看到的内容或发出 `artworks/` 图片；主动分享不突破日上限与静默窗 |
| **4. 快慢双脑并发不阻塞** | 在慢脑执行生图/RSS 任务同时，在群里 `@Anya` 提问 | 群内秒回，不被慢脑 IO 阻塞；在流水线详情中 `L0 -> dispatch` 延迟保持常规水平 |
| **5. Admin 手动压缩 & 开全新上下文** | ① 群里聊 10+ 轮后，在 Admin 点「手动压缩上下文」；② 接着点「开全新上下文」；③ 再在群里问“我刚才说了啥” | ① 立即生成摘要且 Context 估算 Token 明显下降；② 重置后新提问发送给主模型的 Context 中**不含重置前旧消息**（重启后亦不恢复） |
| **6. 决策日志直达流程图** | 在 Admin「实时日志」打开「仅看决策日志」，任选一条 `pipeline_decision` 点击「查看流程图」 | 直接跳转至对应 `trace_id` 的 9 阶段流程图与各节点裁决详情 |
