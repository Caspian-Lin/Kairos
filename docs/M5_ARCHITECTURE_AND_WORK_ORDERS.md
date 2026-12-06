# Kairos M5 架构设计与实施工单

更新于 2026-12-06。本文档对应本轮 5 项核心改造需求，明确数据模型、模块边界、兼容性约束与验收标准。

## 背景与目标

本轮聚焦解决真实群聊联调中暴露的 5 类问题：

1. **表情回应链路重构**：将贴表情决策从 L1-b/L1-c 迁移到 L2，观测群内所有人对任意消息的贴表情行为并融入上下文与反馈学习，基于「精编核心种子 + 本群高频表情」动态维护 12–18 个语义白名单表情，通过上下文降噪与代码硬冷却彻底消除 few-shot 自我强化。
2. **L2 动作与工具体验修复**：保留纯文本 `<|act:...>` / `<|tool:...>` 协议、保留 `<|act:think:...>` 的 M2 多跳深挖职责、保持 L2 非 thinking 低延时；修复自主画图被误归因为“用户要求”的问题，完善自主创作配额与回调分流；优化 L2 动作提示结构与极短示例以提升自然调用意愿。
3. **统一图片资源管理（Media Asset Registry）**：以「内容寻址沙箱磁盘 + PostgreSQL 资产表」统一管理自产画作（`artwork`）、社媒/网图浏览（`web_find`）与群聊收集表情包（`sticker`），建立 VLM 去隐私审核入库、向量按需召回与每群独立发送记账闭环。
4. **严格按群隔离（方案 A）**：默认启用 `isolation_mode: strict_group`，记忆树与画像、媒体资产、灵感投递记录、画师笔记全面按群隔离，杜绝跨群串话与跨群发图泄露。
5. **Web Admin 可观测性增强**：补齐 `epoch`、`l4a`、`l4b`、`l4c`、`l4d` 等特殊事件的执行详情与模型完整输入/输出展示；通过 OneBot `get_group_list` / `get_group_info` 缓存群名，在全量管理面板的筛选器和标题中统一展示 `群名 (群号)`。

---

## 阶段一（WO-1）：表情回应迁 L2 + 群表情观测学习 + 自主画图归因修复

### 1.1 群内任意消息表情观测与上下文降噪

- **入站事件扩展**：
  - `OneBotWSGateway` 已对所有 `notice_type == "group_msg_emoji_like"` 事件派发 `EmojiLikeNoticeEvent`（不限于 Bot 自己的消息）。
  - `GroupSession` 新增按消息维度的表情观测表：`message_reactions: dict[str, dict[tuple[str, str], set[int]]]`，记录群内任意消息（含群友消息与 Bot 消息）被哪些 `user_qq` 贴了什么 `(emoji_id, emoji_type)`，支持 `is_add=True` 添加与 `is_add=False` 撤销；有界清理（随 `buffer` 淘汰老消息 ID）。
  - `BotRuntime.handle_emoji_like_notice`：
    1. 更新对应群 `GroupSession` 的 `message_reactions`（如果该群会话存在）。
    2. 更新 `EmojiCatalogManager.observe_group_reaction(group_id, notice, bot_reacted_targets=...)`：
       - 记录群内人类对该表情的使用频次 `human_use_count` 与 `last_used_at`；
       - 若群友对 Bot 刚刚贴过表情的同一条消息贴了**相同表情**，记为正向反馈 `positive_feedback_count += 1`；
       - 若群友撤回（`is_add=False`）仅更新 `message_reactions`，不累加使用次数。
- **Zone C 渲染降噪（根治 Few-shot 自激）**：
  - [context_builder.py](../src/kairos/harness/context_builder.py) 中 `_absolute_dialogue`：
    - **不再**将 Bot 自己的 `event_kind == "reaction"` 记录渲染为独立 `assistant` 对话轮！
    - 改为挂在被贴目标消息的同一行末尾作为轻量状态注记，例如：`[我贴了:👍]`；若目标消息不在当前窗口则省略，避免污染 `assistant` 轮次分布。
    - 对 `session.message_reactions` 中其他群友在当前窗口消息下贴的表情，同样以紧凑后缀标注在同一条消息末尾，例如：`[群友贴表情: 笑哭×2 👍×1]`（使用可读名称，上限每条消息 4 种表情）。

### 1.2 12–18 个按群动态精编白名单表情与反馈学习

- **数据持久化（Alembic `0007_m5_media_isolation_and_reactions`）**：
  - 新增 `group_emoji_stats` 表：
    - 主键 `(bot_id, group_id, emoji_id, emoji_type)`
    - 字段：`human_use_count INT DEFAULT 0`, `bot_use_count INT DEFAULT 0`, `positive_feedback_count INT DEFAULT 0`, `negative_feedback_count INT DEFAULT 0`, `last_used_at TIMESTAMPTZ`
- **视觉校准种子与语义别名（[emoji_catalog.py](../src/kairos/harness/emoji_catalog.py)）**：
  - 为核心安全 QQ 表情（约 14 个）补充结构化语义信息：`alias`（短语义名，如 `抱抱`、`赞`、`笑哭`、`爱心`、`比心`、`鼓掌`、`加油`、`吃瓜`、`问号`、`流泪`、`尴尬`、`咖啡`、`doge`、`庆祝`）、`caption`（视觉外观+适用场景）、`avoid`（禁用反模式，例如 `doge` 忌用于真诚安慰）。
  - 明确把 `14 微笑`、`39 再见` 等高反讽风险表情排除在默认核心白名单外。
- **按群白名单生成 `EmojiCatalogManager.group_whitelist(group_id, limit=16)`**：
  - 总数控制在 `12–18`（配置项 `l1c.catalog.whitelist_limit`，默认 `16`，允许范围 `8–24`）。
  - 组成策略：
    - 核心校准种子占基座（最多 `limit - 4` 个，跳过冷却中或高负反馈条目）；
    - 从该群 `group_emoji_stats` 选取**本群群友高频使用**（`human_use_count >= 2`、有可读名称和有效语义说明、非高风险且未冷却、未在核心种子里）的表情补入，最多 `4–6` 个，并按 `human_use_count + 2 * positive_feedback_count - 3 * negative_feedback_count` 排序；
    - 严禁把无意义兜底名（如 `QQ 表情 123`）塞入 L2 白名单；
    - 提供 `resolve_reaction_token(group_id, token)`：支持按语义 `alias`、展示名 `name` 或数字 `emoji_id` 解析出 `(emoji_id, emoji_type, preview)`。

### 1.3 贴表情迁移到 L2 + 冷却硬闸门 + L1-b 社交温度优化

- **L1-b 门控收口（[gate.py](../src/kairos/harness/gate.py) / [context_builder.py](../src/kairos/harness/context_builder.py)）**：
  - 默认关闭门控层直接贴表情（`GateConfig.enable_gate_reactions: bool = False`，兼容旧配置可显式开启）。
  - `_gate_tail` 更新为纯参与判断 `{"speak":true,"reason":"简短原因"}`（保留 `react_intents: []` 可选兼容解析，但当 `enable_gate_reactions=False` 时提示词不再让 L1-b 输出 `react_intents`，且 `bot_instance.py` 不再从门控执行 L1-c）。
  - 在 `_gate_tail` 与默认配置 `l1b.reminder` 中补入朋友群社交温度指引：群友分享生活近况、遇到烦心事/困难需要安慰、发搞笑内容或讨论喜爱的游戏/角色时，优先 `speak=true` 交给 L2 决定回应方式（发言、安慰、贴表情或保持礼貌沉默）。
- **L2 贴表情协议升级（[postprocess.py](../src/kairos/harness/postprocess.py) / [bot_instance.py](../src/kairos/runtime/bot_instance.py)）**：
  - 语法支持 `<|act:react:#编号:表情名|>` 及兼容 `<|act:react:#编号:数字ID|>`。
  - **解除与正文的互斥**：`process_llm_output` 将 `<|act:react:...>` 与 `note`/`think` 一样从文本中剥离提取到 `BotAction.reactions`（默认每轮最多 1 个），支持：
    - 仅输出 `<|act:react:#12:抱抱|>` → `ActionType.REACT`（不发正文，只贴表情）；
    - 正文 + 标签（如 `摸摸头，今天确实辛苦了 <|act:react:#12:抱抱|>`）→ 发出正文**并**对 `#12` 贴表情！
  - 派发时正确传入 `emoji_type`，调用 `emoji_catalog.record_result(..., success=...)` 与 `record_bot_reaction(group_id, ...)`，并写入 `session.buffer`（作为 `event_kind="reaction"`，但在 Zone C 渲染时内联挂载，不生成独立 `assistant` 轮）。
- **代码硬冷却与配额（[config.py](../src/kairos/config.py) / [group_session.py](../src/kairos/runtime/group_session.py)）**：
  - 新增 `ReactionCooldownConfig`（挂在 `l1c` 或 `l2` 下，提供合理默认值）：
    - `window_seconds: float = 300.0`（5 分钟滑窗）
    - `max_per_window: int = 2`（每群滑窗内最多贴 2 次）
    - `min_human_messages_between: int = 3`（相邻两次贴表情之间至少间隔 3 条人类消息）
    - `same_emoji_cooldown_seconds: float = 600.0`（同一表情 10 分钟冷却，避免复读同表情）
    - `max_per_turn: int = 1`
  - 当冷却未就绪或额度用尽时，`enable_react` 自动为 `False`：L2 尾注直接省略贴表情指令与白名单，且后处理剥离任何意外标签但不派发。
  - 同一 `(msg_id, emoji_id, emoji_type)` 不重复贴。

### 1.4 自主画图归因修复与 L2 Act 提示优化

- **发起方区分**：
  - `AsyncToolRequest`、`ToolJobRecord` 与 DB `tool_jobs` 表新增 `initiator: Literal["user_request", "bot_autonomous"] = "user_request"`。
  - 支持 `<|tool:draw:self:画面想法|>` 解析为 `AsyncToolRequest(name="draw", text="画面想法", initiator="bot_autonomous")`；原有 `<|tool:draw:绘画需求|>`（及 `<|tool:draw:req:绘画需求|>`）为 `initiator="user_request"`。
  - `DrawSubAgentConfig` 新增 `autonomous_cooldown_seconds: float = 3600.0`，`AsyncToolManager` 对同群 `bot_autonomous` 画图执行冷却校验，防止自主画图刷屏。
- **回调与画师上下文分流**：
  - `_callback_block`（[context_builder.py](../src/kairos/harness/context_builder.py)）：
    - `user_request`：维持现有“回应原请求者” + `请求者：...` + `原消息 ...`；
    - `bot_autonomous`：改为 `这是你刚才聊到兴起主动想画并分享到群里的插画，不是群友要求你画的。自然地展示你的画即可，严禁说成“你让我画的”或“按你要求画的”`，省略 `请求者` 字段；
  - `handle_tool_completion`（[bot_instance.py](../src/kairos/runtime/bot_instance.py)）：`bot_autonomous` 回调不强制 quote `origin_msg_id`（仅在 L2 主动写 `<回复 #N>` 时才引用）。
  - `DrawSubAgent.run`（[draw_agent.py](../src/kairos/subagent/draw_agent.py)）：当 `initiator == "bot_autonomous"` 时在 system prompt 中注明这是 Bot 主动创作分享，不虚构用户点单要求。
- **L2 双协议支持（`l2.action_protocol: "text_tags" | "native_tools"`）**：
  - 基于 2026-12-06 在 `deepseek-v4.1-flash` 上的 6 场景 A/B 实测结论：
    - `text_tags`（默认）：单轮一步输出正文 + `<|act:...>` / `<|tool:...>`，输入 ~650 tok，延迟 2.6–4.1s，最低延迟、零额外往返；
    - `native_tools`：原生 Function Calling 主动调用率更高（例如安慰时自动附加 `save_note`、自主画图 `prompt` 更丰富且 `initiator` 严格受 schema 约束）；当第 1 轮返回纯 `tool_calls` 无正文时，若仅调用 `stay_silent` 或 `react_emoji(react_only=true)` 则直接 1 轮结束，否则将已受理动作汇总进无工具的第 2 轮纯文本生成（实测总耗时 ~6.3–7.0s，第 2 轮因不挂工具、专注聊天，人设口语感完全不下降）。
  - 在 `L2Config` / `BotProfile` 新增配置项 `action_protocol: Literal["text_tags", "native_tools"] = "text_tags"`，支持 Gemini 与 DeepSeek 按模型槽自由切换与对比：
    - `text_tags`：走既有 `<|act:...>` / `<|tool:...>` 文本标签协议；
    - `native_tools`：将本轮可用的 L2 动作（`react_emoji`、`save_note`、`think_memory`、`recall_memory`、`send_media`、`web_search`、`draw_artwork`、`stay_silent`）按需注入为原生 `ToolDefinition`，在 `BotRuntime` 统一归一到同一套 `PostProcessResult` / `BotAction` 派发链路（共享相同的冷却、去重、按群可见性校验、自主画图配额与回调流程）；若第 1 轮返回空正文但包含需要伴随发言的动作（`save_note`、`think_memory`、`send_media`、`web_search`、`draw_artwork` 或 `react_emoji(react_only=false)`），自动发起无工具的第 2 轮纯聊天补全拿到自然正文。
- **L2 动作提示收口（保留文本标签 + 保留 `think`）**：
  - 整理 `_main_tail` 与默认 `l2.reminder`，清晰区分各动作职责并附 2–3 条极短内联范例：
    - `react`：轻表态或配合正文（附按群白名单语义名与禁忌）；
    - `note`：记录群友近期计划/烦恼/约定方便后续关心；
    - `think`：后台多跳深挖 M2 树形记忆，处理需要多层推理/跨话题隐式关联的回忆；
    - `recall`：当场同步阻塞检索历史事实；
    - `media`：从本轮按需召回的图片/表情包候选中选取发送；
    - `web` / `draw` / `draw:self`：联网查证、应群友点单画图、或自己手痒创作分享。

---

## 阶段二（WO-2）：统一图片资源管理 + 严格按群隔离（方案 A）

### 2.1 数据库迁移 `0007_m5_media_isolation_and_reactions`

一次性包含本轮所有 DB 结构演进（向上兼容、可降级）：

1. `tool_jobs` 新增列 `initiator TEXT NOT NULL DEFAULT 'user_request'`（`CHECK (initiator IN ('user_request', 'bot_autonomous'))`）。
2. `group_emoji_stats` 表（见 1.2）。
3. `media_assets` 表：
   - `id BIGSERIAL PRIMARY KEY`
   - `bot_id TEXT NOT NULL`
   - `sha256 TEXT NOT NULL`
   - `rel_path TEXT NOT NULL`
   - `mime_type TEXT NOT NULL DEFAULT ''`
   - `size_bytes INTEGER NOT NULL`
   - `width INTEGER`, `height INTEGER`
   - `asset_kind TEXT NOT NULL`（`'artwork' | 'web_find' | 'sticker'`）
   - `origin_source TEXT NOT NULL`（`'draw_subagent' | 'image_gen' | 'twitter_rss' | 'social_browse' | 'group_collect' | 'operator'`）
   - `origin_group_id BIGINT`
   - `origin_user_qq BIGINT`
   - `origin_url TEXT`
   - `visibility TEXT NOT NULL DEFAULT 'private_group'`（`'private_group' | 'bot_public' | 'quarantined'`）
   - `caption TEXT NOT NULL DEFAULT ''`
   - `usage_hint TEXT NOT NULL DEFAULT ''`
   - `tags TEXT[] NOT NULL DEFAULT '{}'`
   - `embedding_json JSONB`
   - `quality_score REAL NOT NULL DEFAULT 0.0`
   - `created_at TIMESTAMPTZ NOT NULL DEFAULT now()`
   - `expires_at TIMESTAMPTZ`
   - 唯一索引：`uq_media_assets_bot_sha_group` ON `(bot_id, sha256, COALESCE(origin_group_id, 0))`
   - 查询索引：`idx_media_assets_group_kind` ON `(bot_id, visibility, origin_group_id, asset_kind, created_at DESC)`
4. `media_group_usage` 表：
   - `(bot_id, group_id, asset_id)` 复合主键，`share_count INT NOT NULL DEFAULT 0`，`last_shared_at TIMESTAMPTZ NOT NULL DEFAULT now()`。
5. `inspiration_queue` 新增可空列 `media_asset_id BIGINT REFERENCES media_assets(id) ON DELETE SET NULL`。
6. `inspiration_group_deliveries` 表：
   - `(bot_id, group_id, inspiration_id)` 复合主键，`status TEXT NOT NULL CHECK (status IN ('shared', 'mentioned'))`，`delivered_at TIMESTAMPTZ NOT NULL DEFAULT now()`。

### 2.2 统一媒体服务（`src/kairos/media/`）

- **沙箱存储扩展（[sandbox/workspace.py](../src/kairos/sandbox/workspace.py)）**：
  - 允许分类扩展为 `("artworks", "stickers", "notes", "media")`，保留全部无 symlink、`O_NOFOLLOW`、单文件与总容量配额校验。
  - 提供内容寻址写入辅助 `write_content_addressed(data, ext, ...)` → `media/{sha256[:2]}/{sha256}{ext}`，同 sha256 文件已存在时直接复用路径不重复占盘。
- **`MediaIntakeService`（`src/kairos/media/service.py`）**：
  - `ingest_artwork(...)`：`DrawSubAgent.finalize_artwork()` 与 `AsyncImageGenActivity` 写图后立即注册入 `media_assets` 并生成向量；群内任务固定 `origin_group_id=group_id, visibility='private_group'`，独立慢脑创作标 `visibility='bot_public'`。
  - `ingest_web_image(...)`：供 `TwitterRssActivity` / 后续社媒浏览接入，校验图片格式与大小后落盘，VLM 结合帖子摘要生成 `caption + tags`，设 `asset_kind='web_find', visibility='bot_public'` 与 TTL。
  - `collect_group_sticker(...)`：群消息图片/表情包采集通道（可配置开关，默认可开启并受低频冷却保护）：
    - 规则初筛：仅面向 `mface` 或 `image`（动画表情/体积与尺寸符合表情包特征的方形/小图），跳过超长截图或已收录同 sha256；
    - 后台异步 VLM 审核：输出严格 JSON `{is_meme_sticker, contains_personal_photo_or_screenshot, safe, caption, usage_hint, tags}`；包含真人照片、聊天截图、二维码、隐私信息的直接拒收（不入可用池）；通过后落盘 + embedding + 写 `media_assets(asset_kind='sticker', origin_group_id=group_id, visibility='private_group')`。
  - `sync_operator_files(...)`：将工作区 `stickers/` / `artworks/` 下由运营手动放置的文件同步进 `media_assets`（`origin_source='operator', visibility='bot_public'`）。
  - `recall_for_group(bot_id, group_id, query_text, keywords, limit=4)`：
    - SQL 硬过滤：`bot_id = $1 AND visibility <> 'quarantined' AND (visibility = 'bot_public' OR origin_group_id = $2) AND (expires_at IS NULL OR expires_at > now())`；
    - 词法 + 向量余弦混合排序，并对本群近 10 分钟在 `media_group_usage` 中刚发过的图片降权。
- **L2 统一媒体动作**：
  - 在 `hot_memory_and_tools` 阶段按需召回本群可见媒体 Top 4，注入 L2 尾注（展示 `media:{id}`、类型、画面描述、适用语境 `usage_hint`、本群已发次数）。
  - 支持 `<|act:media:{asset_id}|>` 解析并发送（校验该 `asset_id` 对当前 `group_id` 可见！），同时保留旧 `<|act:image:artworks/...|>` 和 `<|act:sticker:stickers/...|>` 兼容（同样受按群可见性校验）。
  - 发送成功后更新 `media_group_usage`。

### 2.3 严格按群隔离（方案 A）

- `MemoryConfig` / `M2Config` 新增 `isolation_mode: Literal["strict_group", "scoped_shared"] = "strict_group"`。
- 当 `isolation_mode == "strict_group"`：
  1. **M2 召回（[provider.py](../src/kairos/memory/provider.py)）**：
     - `recall_memory_tree` 仅加载 `("group", group_id)` 记忆树，不查询 `("user", qq)` 树；
     - `_recall_adaptive` 仅加载本群 `user_impressions(bot_id, group_id, users)` 与本群 `scratchpad`，不加载 `user_global_profiles` 或跨群 `user` root 印象。
  2. **M1 读取（[pg_store.py](../src/kairos/memory/pg_store.py)）**：
     - `load_scratchpad(..., strict_group=True)` 仅返回 `source_node_id IS NULL` 或 `n.scope_type = 'group' AND n.scope_group_id = $2` 的条目，物理拦截历史遗留的 `user` 节点进入热上下文。
  3. **L4-d Dreaming（[async_worker.py](../src/kairos/memory/async_worker.py)）**：
     - 严格隔离模式下不向 `scope_type='user'` 提升节点，也不执行 `_plan_user_root_impressions`，所有事实和个人偏好均保存在所属群的 `scope_type='group'` 记忆树中。
  4. **灵感分享与工作区回退**：
     - 灵感主动分享和提及记录改按 `inspiration_group_deliveries(bot_id, group_id, inspiration_id)` 追踪，不再用单一全局状态互相阻塞；
     - 旧 `_workspace_files` 缓存回退键改为 `(bot_id, group_id)`，不再把群内作品暴露给其他群。
  5. **画师笔记约束（[draw_agent.py](../src/kairos/subagent/draw_agent.py)）**：
     - 在 system prompt 与 `update_drawing_note` 工具描述中明确禁止写入任何群名、群友昵称、特定用户 OC 或群内私密设定，只允许沉淀通用绘画技巧。

---

## 阶段三（WO-3）：Web Admin 增强（特殊事件详情与输入输出 + 全量面板显示群名）

### 3.1 特殊事件（`epoch` / `l4a` / `l4b` / `l4c` / `l4d`）完整执行详情与请求输入输出

- **后端追踪补齐**：
  - [bot_instance.py](../src/kairos/runtime/bot_instance.py)（手动 & 自动 Epoch 压缩）：
    - `epoch_compact` 步骤记录 `summary_preview`（完整摘要前 4000 字）、`evicted_count`、`evicted_preview`（被压缩消息摘录）、`summary_tokens`、`model_slot`、`reason`。
    - `epoch_commit` 步骤记录 `evicted`、`summary_preview`、`remaining_messages`。
  - [async_worker.py](../src/kairos/memory/async_worker.py)：
    - `l4a`：`memory_load` 记录 `messages_preview`、`working_items`；`memory_model` 记录 `model_slot`、`extracted_facts`（每条含 `summary_text / cue_terms / entity_qqs / corrected`）；`memory_commit` 记录 `committed_count`、`watermark_msg_id`。
    - `l4b`：`memory_load` 记录 `cases_preview`；`memory_model` 记录 `model_slot`、`verdicts` 列表；`memory_commit` 记录各裁决计数。
    - `l4c`：`memory_load` 记录 `hint`、`topics_count`；`memory_model` 记录 `model_slot`、`hops_run`、`queries`；`memory_search` 记录 `hits`、`recalled_nodes`（含 `node_id / title / summary_text`）。
    - `l4d`：`dreaming_plan` 记录 `model_slot`、`group_ids`、`promotions_count`、`drops_count`、`compactions_count`、`promotions_preview`；`dreaming_commit` 记录 `changes_preview`。
  - [trace_store.py](../src/kairos/telemetry/trace_store.py)：将单 trace `step_data` 脱敏预算从 `32 KiB` 提升至 `96 KiB`，保证特殊事件结构化详情与 `operations` 里的 LLM 请求/响应不被过早截断。
- **前端展示升级（`web/admin/src/`）**：
  - `TracesView.tsx`：优化 `pickDefaultStepKey`，对特殊事件优先选中**核心模型执行阶段**（`epoch_compact`、`memory_model`、`dreaming_plan` 或首个关联 `kind === "llm"` operation 的阶段），不再默认停在没有模型 I/O 的末尾 `*_commit` 节点。
  - `OperationDetails.tsx`：对特殊事件模型阶段（`epoch_compact`、`memory_model`、`dreaming_plan`）及单 LLM operation 阶段默认展开（`open={true}`），并直接呈现 `ContextInspector`（完整请求输入）与 `模型原始输出`（含 token 统计与原始 JSON 切换）。
  - `StageDetailPanel.tsx`：为 `epoch_compact` / `epoch_commit` / `memory_load` / `memory_model` / `memory_search` / `memory_commit` / `dreaming_scan` / `dreaming_plan` / `dreaming_commit` 增加专用结构化视图（展示摘要正文、提取事实卡片、归因判定表、联想词与命中节点、做梦变更明细）。

### 3.2 全量面板显示「群名 (群号)」

- **OneBot 群名拉取与缓存**：
  - [gateway/onebot_ws.py](../src/kairos/gateway/onebot_ws.py) 新增 `get_group_list(self_id)` 与 `get_group_info(self_id, group_id)`；
  - `BotRuntime` 维护 `group_names: dict[int, str]`：上线时异步拉取 `get_group_list` 填充缓存；遇到未知群号时按冷却（如每群 5 分钟最多一次）惰性调用 `get_group_info` 补齐；同时支持 YAML 可选 `group_names` 静态兜底（在线拉取成功时优先使用最新群名，离线时展示静态配置或历史缓存）。
- **Admin API 扩展（[admin/server.py](../src/kairos/admin/server.py)）**：
  - `/api/status` 中每个 bot 返回 `group_names: Record<string, string>`，并在 `groups[]` 每项附加 `group_name?: string`；
  - `/api/bots/{bot_id}/history/groups` 返回 `group_ids`（保持兼容）与 `groups: [{group_id, group_name}]`。
- **Web Admin 全面板统一展示**：
  - 在 `web/admin/src/utils.ts` 封装 `formatGroupLabel(groupId, groupNames)`（有群名时显示 `群名 (群号)`，无群名时显示 `群号`）。
  - 统一接入 `TracesView`（群筛选下拉框 + 列表元信息 + 详情头）、`HistoryView`、`ContextPreviewView`、`MemoryView`、`ControlView`、`WorkspaceView`（支持按群筛选/查看资产归属）。

---

## 验收计划（由主协调者亲自执行）

1. **自动化测试**：
   - `uv run pytest -q` 全量通过（涵盖全部既有 843+ 用例与本轮新增单测/集成测试）；
   - 在真实本机 PostgreSQL 上执行 `alembic upgrade head`（升级到 `0007`）并验证 `downgrade` / `upgrade` 往返；
   - `make admin-build` 前端 TypeScript 编译与 Vite 打包零报错，产物同步到 `src/kairos/admin/static`。
2. **真实模型联调验证（使用 `reasoning` / DeepSeek `deepseek-v4.1-flash`，含视觉能力）**：
   - 验证 L2 语义白名单贴表情（纯贴表情 + 正文附贴表情 + 冷却抑制不连贴）；
   - 验证自主画图 `initiator="bot_autonomous"` 回调文案不把自主分享说成“用户要求”；
   - 验证 VLM 对测试图片（梗图 vs 隐私截图）的审核分流与按群媒体召回隔离；
   - 验证 `epoch` 压缩与 `l4a` 提取生成的 `PipelineTrace` 在 Admin API 中包含完整 `operations`（输入消息、原始输出、token）与结构化 `step.detail`。
3. **跨群隔离回归验证**：
   - 群 1 写入的记忆、群 1 画出的作品、群 1 收集的表情包，在群 2 召回与发送路径下均严格不可见、不可发。

---

## 九、本批次实施与验收记录（2026-12-06，阶段性交付）

> **状态说明**：本批次仅完成下述 WO-1 / WO-2 / WO-3 功能交付与验收，**不标记 M5 里程碑为已完成**，后续仍有群聊长周期观察与其他演进项。

- **施工完成情况**：WO-1、WO-2、WO-3 全部实施完毕，完整 Alembic 迁移文件为 [0007_m5_media_isolation_and_reactions.py](../alembic/versions/0007_m5_media_isolation_and_reactions.py)（revision `0007_m5_media_isolation`，适配 Alembic `VARCHAR(32)` 版本列长度限制）。
- **验收期实测修复**：真实 `deepseek-v4.1-flash` 视觉验收中定位并修复了 [vision.py](../src/kairos/llm/vision.py) 未放行 `deepseek-v4*` 原生视觉输入的问题，并补充回归测试 [test_vision.py](../tests/llm/test_vision.py)。
- **详细验收数据与运维指南**：见 [阶段性验收报告与运维指南](M5_ACCEPTANCE_REPORT.md)（独立 PostgreSQL 16 全量 927 项测试通过、`0007` 升降级回路通过、`ruff` / `mypy` / `tsc` / `admin-build` 全绿、真实 DS 4 项端到端场景全通过）。
