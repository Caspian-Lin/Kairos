# Kairos 当前进度与交接

更新于 2026-12-02（北京时间）。当前优先处理 Anya 对普通群聊参与偏少的问题。联调目录为 `~/Lab/Kairos`，运行基线为 `main@1135f43`。 [外部沙箱与记忆接入交接](SANDBOX_MEMORY_HANDOFF.md) · [当前群消息流水线](../README.md#群消息处理流水线) · [M3 QQ 群聊验收](M3_GROUP_TEST_CHECKLIST.md) · [Stage 1 实现规划](Kairos_设计文档/02_Kairos_Stage1_技术栈与2C4G工程实现规划.md)

## 待处理的门控参与度问题

联调反馈是 Anya 较少主动接普通群聊的话。截图中的斗图样例由 L1-b 的 `gate` 槽在 1.31 秒内判定为 `filtered`，第一轮选择 `silent`。模型把群友互发表情包判断为与自己无关、提不起兴趣。该轮还剩 3 次反馈机会，成功反馈为 0，流水线结束于 L1-b，表情选择和 L2 上下文组装均跳过。这是一条正常的模型沉默记录，普通讨论的整体参与度仍需用多组消息检验。截图暂缺 `trace_id`，下次采样时一并记录。

本机使用 `anya` 预设，门控槽为 `gate`，模型为 `gemini-3.5-flash-lite`，单次时限为 6 秒。`bot.anya.gate.persona_card` 当前为空，L1-b 和 L1-c 会取 `persona_prompt` 的前 150 个字符作为人设。其中已有“有点懒散”“对无聊寒暄提不起劲就直接简短带过或沉默”。`bot.anya.gate.decision_prompt` 又把放行条件写成“感兴趣或对方明确回应我”。门控可能因此把有接话空间的普通话题也判成无关。截图里的斗图样例本身可以合理沉默，需要对照轻松寒暄、有梗的表情和有具体话题的普通闲聊。 [门控提示构造](../src/kairos/harness/gate.py#L88) · [门控轮次和结果](../src/kairos/runtime/bot_instance.py#L1186)

## 当前联调基线

- `config/global.yaml` 是唯一 YAML 配置。实际 @ 或命中触发词走 L1-a 并直达 L2，白名单里的其他消息走 L1-b。`react` 进入 L1-c，执行结果回流到 L1-b，一轮最多尝试三次反馈。L1-b 放行后，主模型仍可决定沉默。
- `gate.fail_open: false` 在门控请求失败时沉默。超时、请求失败和 JSON 校验错误会显示为 `error`。调参与验收时查看 `action`、`error_type` 和主模型的决策，分别定位模型判断、异常兜底和主模型否决。
- NapCat 反向连接建立后会查询 QQ 账号是否在线。账号离线时跳过上线问候，日志显示 `onebot_qq_offline`，发送失败会记录可用的 QQ 内核错误。重新登录后已观测到上线消息的成功回执。
- 视觉模型可读取压缩后的 QQ 图片。门控可以看触发消息的最后一张图，主模型最多看上下文里最近四张。当前图像最长边为 768 像素，GIF 走首帧 JPEG。Gemini 带图门控已用合成图验证，真实群里的读图效果待采样。 [图片处理](../src/kairos/llm/vision.py)
- 作息、后台记忆与活动、自动摘要和技能调用当前暂停运行。最近一次完整验证通过 485 项测试，Admin 前端构建通过。 [测试说明](../README.md#测试和内存压测)

## Stage 1-C 实现记录

| 范围 | 当时实现的行为 |
| --- | --- |
| 运行方式 | 一个 QQ 账号通过 OneBot v11 反向 WebSocket 接入 Kairos。NapCat 独立运行，并可同时接入其他应用。 |
| Bot 配置 | 在 `config/global.yaml` 写 `bot.preset: anya` 或 `bot.preset: strict`。账号和群白名单共享，历史记录仍按原 Bot ID `1` 和 `2` 分开。 |
| 模型 | 各预设绑定共享的 `llm_models` 槽。模型槽含 `provider`、`api_format`、模型和密钥引用，支持 OpenAI Responses、Chat Completions、Anthropic Messages、OpenCode Go 和 Google AI Studio。 |
| 触发 | 白名单群里直接 `@`、引用 Bot 聊天回复、文字中出现 Bot 名字均可触发。`trigger_mode: all_with_veto` 允许普通群聊参与门控。精力值与冷却按群维护，直接 `@` 或引用可通过精力限制和模型初筛。 |
| 动作 | 轻量模型可放行、沉默或贴表情。主模型保留 Veto，也能直接输出 `<\|act:react:m123:76\|>`。NapCat 通过 `set_msg_emoji_like` 回执，目标和表情 ID 进入决策审计。正文经过防复读、过期校验和分段后发送，各气泡按独立回执留档。 |
| 调试 | 调试群里主模型选择沉默时，引用触发消息发送「这条触发成功但是模型选择沉默」。处理失败时，白名单群会收到错误类型和可用的 HTTP 状态码。 |
| 记忆 | PostgreSQL 按 Bot 和群保存滚动摘要、群友画像和事件笔记。`pg_trgm` 与关键词用于召回，后台工作协程提炼并预热，主聊天从有界热缓存取值。 |
| 在线状态 | NapCat 反向连接建立后，清醒的 Bot 按北京时间向白名单首群发问候。戳一戳回复由 `poke_reply` 配置，默认 `QAQ`，空字符串关闭。 |
| 作息与慢脑 | FSM 按 Bot 的时区执行 `CHATTING`、`BROWSING`、`SLEEPING`。RSS 和生图走后台，主模型从热缓存读取可用见闻与图片索引。主动分享受休眠、静默窗、日上限和间隔约束。 |
| 工具与图片 | 已注册工具在独立子上下文返回短事实。媒体动作仅从该 Bot 工作区选择已校验的画作或表情包。 |

上下文默认保留 40 个消息块，同一群友间隔不超过 10 秒的相邻连发可合并，数据库逐条保留原始消息。首次会话加载持久化重置水位线与摘要，并按水位线续接原文。系统提示包含摘要、活跃线程板和可用的热记忆。预算裁剪后，历史中的 Bot 发言仍使用原生 `assistant` 角色，第一条对话轮次为 `user`。 [群会话](../src/kairos/runtime/group_session.py) · [上下文构建](../src/kairos/harness/context_builder.py)

M2.1 压缩默认在 65,536 Token 或窗口淘汰前触发，以 16,384 Token 为摘要上限，最多三次尝试。全败时记录重置水位线，后续构建只继承新对话和仍适用的长期记忆。门控只看已注册工具的简短目录，主模型请求按需携带选中的 Schema。

Admin 绑定 `127.0.0.1`，默认关闭。设置 `admin_ui.enabled` 并配置访问令牌后，可以通过日志和流水线查阅模型请求，在管理台编辑同一份 YAML 并校验后热重载。页面触发全进程重启时，Kairos 先关闭 Admin、网关和后台资源，再执行重启钩子。 [Admin 启用说明](../README.md#本地-admin-管理台)

Admin 可手动压缩活动群上下文，或写入持久化重置水位线开启全新上下文。「实时日志」里的 `pipeline_decision` 可直达同次流程图，「沙箱工作区」展示有界文件索引和预览。运行 M3 前用 `alembic upgrade head` 迁移至 `0003_m3_inspiration_queue`。 [M3 工单](M3_WORK_ORDERS.md) · [数据库迁移](../alembic/versions/0003_m3_inspiration_queue.py)

## WSL 联调环境

- 上次真实群联调使用 WSL 原生 PostgreSQL 16，Kairos 通过 `/var/run/postgresql` 连接，当时数据库位于 `0001_m1_core_tables`。部署 M2 时用 `make kairos` 迁移到 `0002_m2_memory_and_summaries`。本次数据库验收使用独立 PostgreSQL 16 测试库。 [M2 迁移](../alembic/versions/0002_m2_memory_and_summaries.py)
- 上次联调启用了 Bot `1` 和 `gemini-3.5-flash-lite`。实际群号和 QQ 号写入 `config/global.yaml`，数据库、OneBot 和模型密钥从本机 `.env` 读取。 [环境变量模板](../.env.sample) · [配置和启动](../README.md#配置和启动)
- 上次联调通过 Xvfb 启动 NapCat。WebUI 端口为 `6099`，正向 WebSocket 使用 `3001`，Kairos 反向连接使用 `ws://127.0.0.1:8080/onebot/v11/ws`。
- 本机 NapCat 的运行入口在 `~/Napcat/opt/QQ/qq`。源码检出在 `~/Lab/NapCatQQ` 的 `upstream-only` 分支，交接时为 `72912f29`。网站文档镜像在 `~/Lab/NapCatDocs/site`。

## 启动与停止

在 WSL 中进入仓库根目录。首次准备依赖、数据库和配置副本时参照 [本地运行说明](../README.md#在-wsl2-本地运行)。已有数据库可用下面两条命令核对服务和迁移状态。

```sh
pg_isready -h /var/run/postgresql
uv run --env-file .env alembic current
```

| 命令 | 用途 |
| --- | --- |
| `make kairos` | 使用 `.env` 启动 Kairos，先对原生 PostgreSQL 执行 `alembic upgrade head`。已有 NapCat 时用这一条。 |
| `make dev` | 启动 Kairos，复用同路径已运行的 NapCat，或在 OneBot 监听就绪后启动 NapCat。Ctrl+C 会停止该命令启动的进程。 |
| `make napcat` | 在终端前台单独运行 NapCat。 |
| `make napcat-start` | 用 WSL 的 systemd 用户服务启动一次 NapCat，在后台等待登录。NapCat 退出后由操作者手动重开。 |
| `journalctl --user -u kairos-napcat.service -f` | 查看后台 NapCat 日志。 |
| `make napcat-stop` | 停止 `make napcat-start` 管理的后台实例。 |

NapCat 通过 [本机 WebUI](http://127.0.0.1:6099/webui/) 登录。接入 Kairos 时在 NapCat 新建 **WebSocket 客户端**，填写上述反向地址和 `.env` 中的 `KAIROS_ONEBOT_ACCESS_TOKEN`。改端口时同步修改 `config/global.yaml` 的 `onebot_ws.port` 和 NapCat 客户端 URL。需要重新登录 QQ 或向真实测试群发消息时，先与账号操作者对齐时间。测试结束后停止本次启动的临时实例。

## 验证记录

- 独立 PostgreSQL 16 测试库通过 350 项测试，无跳过。新增覆盖包括压缩重置、热重载、优雅重启、脱敏日志与追踪、配置编辑、Admin API 和 SSE。Chromium 验证了登录、实时日志、草稿 Context 预览和流水线详情。 [测试说明](../README.md#测试和内存压测)
- 本地协议回放使用真实 WebSocket 和本地模型 HTTP 接口，覆盖 M1 交互及 M2 初筛沉默、两条贴表情路径、主脑 Veto、摘要重启恢复、热记忆和精力值限流。 [回放测试](../tests/integration/test_e2e_pipeline.py)
- M2.1 内存压测回放 3 个 Bot、30 个会话和 5,000 条消息。普通本地运行的稳态 RSS 为 73.88 MB，绑定两颗逻辑 CPU 且 cgroup 内存限制为 4 GiB 时为 74.02 MB，两次均低于 180 MB。保留 500 条日志和 100 条流水线追踪。 [压测脚本](../scripts/bench_memory.py)
- M3 六项协议回放覆盖 OneBot、模拟模型与慢脑 HTTP 服务、Admin、持久化重置后冷启动。配置测试 DSN 后，回放还会在独立 PostgreSQL 上检查灵感入库与恢复。 [M3 回放](../tests/integration/test_m3_e2e.py)
- 上次真实群联调已确认反向连接、上线问候和 `QAQ`。M3 的真实 QQ 群验收待在约定白名单内逐项执行。 [群聊验收清单](M3_GROUP_TEST_CHECKLIST.md)

## 接续工作

1. 采集一组固定的脱敏输入，覆盖有接话点的普通闲聊、对 Anya 上一句的回应、轻松表情互动、重复刷屏和命中触发词。真实群样例记下 `trace_id`、门控动作、理由和耗时。
2. 先在 `bot.anya.gate.persona_card` 填独立的短人设做对照。保留随性、简短的风格，明确在能补充观察、回应群友的话或自然接梗时可以参与。用同一批输入和同一模型复跑，观察 `pass`、`react`、`silent` 的变化。
3. 如果人设调整后仍偏保守，再单独调整 `bot.anya.gate.decision_prompt`。有内容可接的普通讨论可以放行，适合轻量回应的互动可以贴表情，重复刷屏和确实无关的话题允许沉默。
4. 在 Admin 按 `trace_id` 核对 L1-b 判定、L1-c 反馈和 L2 否决或发出回复的结果。验收时确认有接话空间的讨论更易获得反馈，直接触发仍能直达 L2，刷屏和无关消息仍能自然结束。 [群聊验收清单](M3_GROUP_TEST_CHECKLIST.md)
