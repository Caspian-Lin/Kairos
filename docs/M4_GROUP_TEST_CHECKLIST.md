# Kairos M4 群聊实测验收

用两个已授权的 QQ 测试群 A、B，以及同一名测试群友。先在独立测试库执行 `alembic upgrade head`，再用测试预设启动 Kairos。Admin 从本机访问，NapCat 反向 WebSocket 接入测试 Bot。

- 配置 `bot.allowed_groups` 为 A、B 的群号，为当前预设配置 `chat_model_key`、`gate_model_key`、`reaction_model_key`、`worker_model_key`。使用相同模型槽验证 L1-b 与 L2 共用前缀。设置 `memory.enabled`、`compaction.enabled`，并先用 `memory.dreaming_mode: dry_run` 检查计划。
- 将 API 凭证留在环境变量，记录测试中使用的群号、消息 ID、Trace ID、模型槽及通过时间。模型回复可能有波动，精确字节和耗时边界以自动回放断言为准。
- 可先用 `uv run python scripts/sync_qq_emojis.py` 更新 QFace 索引。使用本机 QQNT 定义时，运行 `uv run python scripts/sync_qq_emojis.py --help` 查看本地输入参数。

| 场景 | 操作 | 核对 |
| --- | --- | --- |
| 动态窗口 | 在一分钟内发至少 25 条群消息。批次中交错插入复读、短语气词、图片和表情。 | 「运行控制」显示 Burst 和入站速率。默认 Burst 安静等待 8 秒，批首最长等待 25 秒，15 条有意义消息可提前出窗。噪声留在上下文历史，已有批次的时限保持稳定。 |
| 引用与反馈 | 引用一次 Bot 已发消息，讨论适合回应和贴表情的话题。另发一条真正的 @ 测试直达。 | 「消息流水线」显示引用进入 Fast 窗口及 L1-b，一轮只有一次 L1-b，表情意图由一次 L1-c 批量映射。L2 得到表情回执。@ 经 L1-a 直达。 |
| 沉默 | 发一条无须接话的消息，选取对应的沉默 Trace。 | Trace 和实时日志显示 `GATE_SILENT`，数据库 `decision_audit_logs` 有判定。M0 留有群友原消息，QQ 无 Bot 派发，上下文无沉默动作行。 |
| 表情目录 | 群友在测试消息上手工贴一个未被 Bot 使用过的表情。冷却通过回放让 OneBot 连续返回两次失败。 | 新表情在 `reaction_emoji_catalog` 有验证记录。失败条目记录冷却截止时间，默认 7 天，期间候选池剔除该表情。 |
| KV 和 Epoch | 在同一纪元追加普通消息，再达到纪元条数或令牌阈值。 | 「Context 预览」展示 A、B、C、D-1、D-2；旧历史行使用固定本地时间。Trace 的同轮 L1-b 与 L2 共享至 D-1 的前缀。整块压缩后，摘要进入 B，淘汰块进入 L4-a。 |
| 记忆演进 | 让 Bot 使用一个可定位的历史事实，随后明确纠正它。核对凌晨 04:00 后的 Dreaming 日志。 | 「记忆图谱」可见 M2 调入的 M1 条目、L4-b 归因及旧事实状态。切换 10 和 30 的预算视野，高成本归档可在深挖预算中出现。Dreaming 日志记录未纠错召回条目的跳过与计划或实际变更。 |
| 联想与便签 | 约定让 Bot 等待测试图片再点评，稍后只发图片。通过测试模型分别返回正文加 think、单独 think、正文加 note。 | QQ 收到正常正文，Trace 有剥离后的动作信息，M1 显示 `l4c_assoc` 或 `l2_note`。单独 think 只触发后台任务。默认便签保留 4 小时，每群最多 3 条。 |
| 跨群改名 | 同一 QQ 在 A 改名后到 B 发言。A 留下群内私有事实，另准备一个归类为低敏个人偏好的用户节点。 | 「记忆图谱」按历史昵称找到同一 QQ。B 中的个人记忆锚定 B 的当前显示名，B 的上下文只有其可访问的群树和个人树内容。 |
| Admin 可视化 | 打开「记忆图谱」搜索旧昵称，切换群树和个人树，点选节点及来源。打开「Context 预览」和「运行控制」。 | 树上显示路径与边权、归因和 Dreaming 记录、M1 来源及 TTL。预览独立标出 `gate_reason`，运行控制显示档位、速率与缓冲用量。 |

## 自动验收

```sh
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest -q -rs
KAIROS_PG_DSN="$KAIROS_TEST_PG_DSN" uv run alembic upgrade head
KAIROS_TEST_PG_DSN="$KAIROS_TEST_PG_DSN" uv run pytest -m pg
KAIROS_TEST_PG_DSN="$KAIROS_TEST_PG_DSN" uv run pytest tests/integration/test_m4_e2e.py -q
make admin-build
systemd-run --user --wait --pipe -p CPUQuota=200% -p MemoryMax=4G \
  --working-directory="$PWD" uv run python scripts/bench_memory.py
```

将 `KAIROS_TEST_PG_DSN` 指向已迁移的独立 PostgreSQL 16 测试库。检查 3 个 Bot、30 群和至少 5,000 条消息回放后的 Kairos Core 稳态 RSS，门限为 180 MB。 [M4 回放](../tests/integration/test_m4_e2e.py) · [内存压测](../scripts/bench_memory.py)
