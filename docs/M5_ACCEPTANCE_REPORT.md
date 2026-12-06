# Kairos 阶段性验收报告与运维指南（表情重构、媒体隔离、双协议与 Admin 增强）

日期：2026-12-06（北京时间）  
交付范围：阶段性功能交付（**不计为 M5 里程碑已完成**；仅涵盖表情贴回应重构、L2 双动作协议与自主画图归因、统一图片资产中心与严格按群隔离、Web Admin 特殊事件详情与群名展示，以及 `deepseek-v4` 原生视觉适配）  
关联架构与工单：[阶段性架构设计与施工工单](M5_ARCHITECTURE_AND_WORK_ORDERS.md)

---

## 一、交付范围总览

| 模块 | 核心改动 | 关键文件 |
| --- | --- | --- |
| **1. 表情贴回应重构与按群动态学习** | L1-b 默认不再做表情反应（`enable_gate_reactions: false`），L2 统一决策单贴或附贴表情；观测群内所有群友对任意消息的 `group_msg_emoji_like`；按群从 14 个视觉校准基础表情出发动态扩充至最多 18 个候选；Zone C 将贴表情内联至目标消息行，彻底消除 few-shot 自强化；按群执行冷却、去重与 10 分钟窗口配额 | [emoji_catalog.py](../src/kairos/harness/emoji_catalog.py) · [group_session.py](../src/kairos/runtime/group_session.py) · [context_builder.py](../src/kairos/harness/context_builder.py) · [gate.py](../src/kairos/harness/gate.py) · [bot_instance.py](../src/kairos/runtime/bot_instance.py) |
| **2. L2 双动作协议与自主画图归因** | 新增 `l2.action_protocol: "text_tags" \| "native_tools"`（默认 `text_tags`），同时保留 `<\|act:think:...\|>`；`native_tools` 共享同一套冷却/去重/召回/媒体可见性校验，静音/仅贴表情/边说边调单轮完成，仅调用工具且需发言时走单次无工具 Round 2；自主画图持久化 `initiator="bot_autonomous"`，按群默认 1 小时冷却，回调按自主分享组织且不再强制引用原消息 | [config.py](../src/kairos/config.py) · [bot_instance.py](../src/kairos/runtime/bot_instance.py) · [postprocess.py](../src/kairos/harness/postprocess.py) · [draw_agent.py](../src/kairos/subagent/draw_agent.py) · [manager.py](../src/kairos/subagent/manager.py) |
| **3. 统一图片资产中心（Media Asset Registry）** | 统一纳管自绘画作（`artwork`）、冲浪发现（`web_find`）与群聊表情包（`sticker`）；内容寻址存储 `media/{sha[:2]}/{sha}.ext` + PostgreSQL `media_assets` / `media_group_usage`；普通群图片入库走 VLM 隐私/安全审核；混合关键词 + 向量检索按群召回；新增 `<\|act:media:ID\|>` 并对旧 `<\|act:image:path\|>` 实施同等群归属校验 | [media/service.py](../src/kairos/media/service.py) · [workspace.py](../src/kairos/sandbox/workspace.py) · [public_url.py](../src/kairos/public_url.py) · [0007_m5_media_isolation_and_reactions.py](../alembic/versions/0007_m5_media_isolation_and_reactions.py) |
| **4. 严格按群隔离（Option A）** | `memory.isolation_mode` 默认 `strict_group`：禁止跨群 `user` 树召回/晋升与 `user_global_profiles` 读写；群内画作与采集表情包 `visibility="private_group"` 仅归属群可见可发；灵感投递记录按群记账（`inspiration_group_deliveries`）；缺失群归属的历史 `moss-*` 画作不可发送；显式配置 `scoped_shared` 可回退旧行为 | [pg_store.py](../src/kairos/memory/pg_store.py) · [async_worker.py](../src/kairos/memory/async_worker.py) · [provider.py](../src/kairos/memory/provider.py) · [media/service.py](../src/kairos/media/service.py) |
| **5. Web Admin 特殊事件详情与群名展示** | `epoch`、`l4a`–`l4d`、`note`、`reset` 记录结构化 `step.detail` 及完整 LLM `operations`（含 `request_context` 与 `output`）；OneBot 连接后通过 `get_group_list` / `get_group_info` 缓存群名（支持 `bot.group_names` 静态覆盖）；Admin 各页面与群选择器统一展示 `群名 (群号)` | [compactor.py](../src/kairos/harness/compactor.py) · [trace_store.py](../src/kairos/telemetry/trace_store.py) · [onebot_ws.py](../src/kairos/gateway/onebot_ws.py) · [server.py](../src/kairos/admin/server.py) · [web/admin/src/](../web/admin/src/) |
| **6. 验收期实测修复：`deepseek-v4` 原生视觉支持** | 真实 DS 视觉验收中发现 `supports_vision()` 仅白名单放行了 `kimi-k2.5`/`kimi-k2.6`，导致 `deepseek-v4.1-flash` 静默丢弃图片并触发 `media_review_failed (LLMConfigError)`；现已放行 `openai_compatible`/`opencode_go` 下的 `deepseek-v4*` 模型并补齐单测 | [vision.py](../src/kairos/llm/vision.py#L54-L64) · [test_vision.py](../tests/llm/test_vision.py#L31-L43) |

---

## 二、自动化与静态验证结果

| 验证项 | 命令 / 环境 | 结果 |
| --- | --- | --- |
| **Alembic 0007 升降级回路** | 独立临时 PostgreSQL 16：`alembic upgrade head` → `downgrade 0006_async_tool_jobs` → `upgrade head` | 通过（`0007_m5_media_isolation (head)`） |
| **全量测试集（含 PostgreSQL）** | 独立临时 PostgreSQL 16：`KAIROS_TEST_PG_DSN=... uv run pytest -q` | **927 passed, 0 failed, 0 skipped**（85.13s） |
| **Ruff 代码检查与格式** | `uv run ruff check .` & `ruff format --check` | 通过（0 warning / 0 error） |
| **Mypy 静态类型检查** | `uv run mypy src/` | 通过（61 个源文件无错误） |
| **Admin 前端类型检查与构建** | `(cd web/admin && npx tsc --noEmit) && make admin-build` | 通过（已更新 `src/kairos/admin/static/`） |
| **本地配置兼容性校验** | `load_global_config(Path("config/global.yaml"))` | 通过（默认值：`action_protocol=text_tags`, `isolation_mode=strict_group`, `enable_gate_reactions=False`） |
| **Diff 卫生检查** | `git diff --check` | 通过（无尾随空格或冲突标记） |

> 注：本机生产 PostgreSQL 实例仍保留在 `0006_async_tool_jobs`，未被测试脚本修改；上线前执行一次 `uv run --env-file .env alembic upgrade head`（或 `make kairos`）即可自动升级至 `0007_m5_media_isolation`。

---

## 三、真实模型（`deepseek-v4.1-flash`）端到端验收

鉴于验收期间 Gemini 免费额度耗尽，所有真实 LLM 与视觉端到端测试均使用配置中的 `reasoning` 槽（`opencode_go` / `deepseek-v4.1-flash`）执行，4 项实测全部通过：

### 1. 双 L2 协议与按群表情学习实测对比

| 维度 | `text_tags`（默认） | `native_tools`（可选） |
| --- | --- | --- |
| **实测调用路径** | `FSM:CHATTING->L1a:forced_trigger->LLM->L3:d0->SEND_DIRECT`（单轮） | `FSM:CHATTING->L1a:forced_trigger->Tool:1->LLM->L3:d0->SEND_DIRECT`（工具调用 + 无工具 Round 2） |
| **端到端延迟（DS 实测）** | ~2.6–5.5 s（1 次请求） | ~6.3–9.0 s（工具触发时 2 次请求；纯聊天仍 1 次） |
| **实测回复与贴表情** | 温暖安慰回复 + 自动附贴 `咖啡 (60, emoji_type="1")` | 分两气泡温暖安慰 + 自动调用工具贴 `抱抱 (49, emoji_type="1")` |
| **按群学习与隔离** | 群 1001 观测 3 次群友贴 `喵喵 (307)` 后，群 1001 白名单自动扩至 15 个含 `喵喵`，群 2002 保持 14 个不含 `喵喵` | 同左 |
| **Zone C 防自强化** | `[群友贴表情: ...]` 内联在目标消息行内，无独立 assistant 贴表情历史轮次，L1-c 跳过 | 同左 |
| **推荐场景** | 日常高频群聊默认首选（延迟减半、Token 更省、边聊边附带反应/记笔记/自主画图更顺滑） | 希望模型更积极主动调用工具、需要严格 JSON Schema 参数校验或后续切换更偏 native tool 的模型时启用 |

### 2. 自主画图回调（`bot_autonomous`）+ 真实 DS 视觉

- 模拟 `initiator="bot_autonomous"` 的画图任务完成后，模型通过原生视觉真实看到了合成测试画作，并按自主分享语气输出：
  > `试着画了那张雨夜贩卖机顶上的胖橘猫……嗯，画出来好像离脑内的分镜有点远，基本只剩几何图形了，猫看上去像两个橙色的团子叠一起`
- 未出现「你让我画」「按你要求」等错误归因；仅在模型显式写出 `<回复 #1>` 时才携带引用，不会在间隔消息后强制绑定 `origin_msg_id`。

### 3. 真实 DS 视觉 VLM 表情包审核 + 严格跨群媒体隔离

- **可复用梗图输入**：DS 视觉审核通过（`accepted=True`），准确识别出 `caption='黄色圆脸流泪哭泣的表情包，下方配有文字“CRACKED / OOF!”'`、`usage_hint='适合在群聊中表达无语、崩溃、难过或“裂开”的情绪'`。
- **含隐私信息的聊天截图输入**：DS 视觉审核直接拒绝（`accepted=False`），未入库。
- **跨群隔离校验**：群 1001 私有画作在群 1001 召回命中（1 条），在群 2002 召回为 0 条；在群 2002 下无论是 `<|act:media:ID|>` 还是旧路径 `<|act:image:artworks/...|>` 均被运行时拦截。

### 4. Epoch 压缩追踪详情 + Admin 群名 API

- `manual_compact_group_context(1001)` 成功调用真实 DS 生成压缩摘要，`epoch_compact` 步骤记录完整 `summary_preview`，且 `operations` 包含完整的 `kind="llm"` 请求上下文（`request_context`）与模型输出（`output`）。
- Admin HTTP API `/api/status` 与 `/api/bots/1/history/groups` 均正确返回 OneBot 缓存的 `group_names`（`1001 -> 好友闲聊测试群`、`2002 -> 外部公开工作群`）。

---

## 四、运维与配置升级指南

### 1. 数据库迁移

启动新版本前执行迁移（`make kairos` 会自动执行）：

```sh
uv run --env-file .env alembic upgrade head
uv run --env-file .env alembic current
# 预期输出：0007_m5_media_isolation (head)
```

### 2. 切换 L2 动作协议（`text_tags` ↔ `native_tools`）

在 `config/global.yaml` 对应 bot 下配置（默认 `text_tags`）：

```yaml
bot:
  anya:
    l2:
      action_protocol: "text_tags" # 或 "native_tools"
```

### 3. Gemini 额度耗尽时临时全面切至 DeepSeek (`deepseek-v4.1-flash`)

由于已补齐 `deepseek-v4*` 原生视觉支持，如需在 Gemini 不可用期间全面切至 `reasoning` 槽：

```yaml
bot:
  anya:
    chat_model_key: "reasoning"
    gate_model_key: "reasoning"
    worker_model_key: "reasoning"
```

建议配合 `l2.action_protocol: "text_tags"` 控制群聊响应延迟；若想对比风格可随时改回 `"native_tools"` 并通过 Admin 热重载。

### 4. 开启群聊表情包自动采集与 VLM 审核

默认关闭（`sticker_collect_enabled: false`）。开启后普通群图片必须有支持视觉的审核模型槽位：

```yaml
bot:
  anya:
    workspace:
      media:
        sticker_collect_enabled: true
        sticker_review_model_key: "reasoning" # 或其他视觉模型槽
```

### 5. 群名静态兜底与隔离模式说明

- **群名**：连接 NapCat 后会自动拉取并缓存群名；如某些群需要自定义简称，可在 bot 配置下添加 `group_names: {"123456": "自定义群名"}`。
- **按群隔离**：默认启用 `memory.isolation_mode: "strict_group"`。仅当确实需要恢复跨群共享个人记忆时，才显式配置 `memory.isolation_mode: "scoped_shared"`。
