# Kairos（知时）

Kairos 通过 OneBot v11 WebSocket 接入一个 QQ Bot，提供 Anya 和严格测试 Bot 两种预设。它使用 PostgreSQL 保存群消息和决策审计。Stage 1-B（M2）支持双级门控、贴表情、滚动摘要和免 Embedding 群聊记忆。Stage 1-C（M3）加入作息状态机、隔离工具调用、异步 RSS 和生图、Bot 工作区，以及 Admin 上下文运维。 [当前进度与交接](docs/HANDOFF.md) · [Stage 1 实现规划](docs/Kairos_设计文档/02_Kairos_Stage1_技术栈与2C4G工程实现规划.md)

## 在 WSL2 本地运行

在 WSL2 的 Linux 文件系统中检出仓库，例如 `~/Lab/Kairos`。**请勿放在 `/mnt/c` 等 Windows 挂载目录下。** 准备 Python 3.12 或更高版本、`uv`、原生 PostgreSQL 16 或更高版本、`xvfb` 和 `xauth`。首次启动时，在仓库根目录准备环境和配置目录。

```sh
uv sync --dev
test -e .env || cp .env.sample .env
chmod 600 .env
mkdir -p config
```

### PostgreSQL

用 `pg_lsclusters` 查看 WSL 中的原生集群，用 `pg_isready -h /var/run/postgresql` 检查 Unix socket。首次初始化开发数据库时，用原生 PostgreSQL 的管理账号创建应用用户和数据库。第一条命令会提示设置数据库密码。

```sh
sudo -u postgres createuser --login --pwprompt kairos
sudo -u postgres createdb --owner=kairos kairos
```

在 2C4G 机器上将 [postgres_2c4g.conf](deploy/postgres_2c4g.conf) 纳入当前集群的 `postgresql.conf`。Ubuntu PostgreSQL 16 的默认集群可将该文件放入 `/etc/postgresql/16/main/conf.d/`。先用 `sudo -u postgres psql -Atc 'SHOW config_file'` 确认实际路径及 `include_dir`，安装后重启该集群以加载内存和连接数参数。

数据库迁移 `0001_m1_core_tables` 创建 `group_messages` 和 `decision_audit_logs`。`0002_m2_memory_and_summaries` 启用 `pg_trgm`，创建 `context_summaries`、`user_impressions` 和 `memory_notes`，并给审计表增加 `action_type`、`target_msg_id`、`emoji_id`。用应用数据库的所有者执行迁移。已有 M1 库通过 `alembic upgrade head` 升级，群消息和既有审计记录会保留。 [M2 迁移脚本](alembic/versions/0002_m2_memory_and_summaries.py)

```sh
uv run --env-file .env alembic upgrade head
uv run --env-file .env alembic current
```

### 配置和启动

在 `.env` 中设置 PostgreSQL 连接串、NapCat OneBot 令牌和模型 API 密钥。数据库密码中的 URL 保留字符需要编码。`.env` 由 Git 忽略。 [.env 模板](.env.sample)

首次启动时，复制注释模板并填写 `bot.self_id` 和 `bot.allowed_groups`。空的 `allowed_groups` 列表允许接入所有群。 [global.example.yaml](config/global.example.yaml)

```sh
cp config/global.example.yaml config/global.yaml
```

Kairos 从 `config/global.yaml` 读取配置。`bot.preset` 只接受 `anya` 和 `strict`，分别沿用 Bot ID `1` 和 `2`。两套预设共享账号、白名单和模型槽定义，历史消息、记忆和工作区按 Bot ID 隔离。

在 `bot.<预设>` 下按阶段修改 `l0`、`l1a` 至 `l4d`、`m0` 至 `m2`。各阶段的 `model` 填写 `llm_models` 中对应的槽名。模板中的 YAML 别名表示两套预设明确共用该阶段配置。各设置行下方的注释列出含义和允许的值。

从旧配置升级时，保留顶层数据库、OneBot、日志、Admin 和模型定义。按模板重整 `bot.anya` 和 `bot.strict`，把原来的合并窗口、门控、表情目录、过期校验与记忆设置分别填入 `l0`、`l1b`、`l1c.catalog`、`l3`、`m1` 和 `m2`。

`l1b.reminder`、`l1c.reminder` 和 `l2.reminder` 分别设置门控、表情和主模型的补充提示。省略或填 `""` 时该阶段的附加提示为空。多行正文用 `|-` 开始，并继续缩进。便签用 `<|act:note:便签正文|>`，由 `m1.enabled` 控制记忆写入，单条字符数、存留条数和有效期均在 `m1` 设置。

在 `bot.<预设>` 下，各自用 `l1b.system_rules`、`l1c.system_rules`、`l2.system_rules` 和 `l4a.system_rules` 至 `l4d.system_rules` 配置对应场景的规则正文。省略或填 `""` 时省略该阶段的 `<system_rules>` 区块。`reminder` 仍用于对应阶段的补充提示。

修改 `bot` 或 `llm_models` 后，可在管理台保存并热重载。连接、日志、Admin 监听设置和 `.env` 在启动时加载。

M0 用 `<#1 [时间] [U1:昵称]>` 标记消息，用 `<回复 #1：原文>` 显示引用。普通回复输出正文。L2 可在开头用 `<回复 #1>` 指定引用目标，该目标优先于 L3 自动引用。L3 的整条回复过期检查仍然生效。

管理台 YAML 编辑器支持全屏、搜索高亮和跳转到行。点击行号旁的箭头可逐级折叠配置块、多行文本和单行配置下方的注释。编辑器内可用 Ctrl+F 或 Cmd+F 搜索，Esc 可退出搜索或全屏。

`provider` 选择默认地址和认证方式，`api_format` 选择请求和响应格式。OpenCode Go 可按同一个 API Key 选择不同格式，`model` 填 Go API 的模型 ID。

每个模型可配置 `max_tokens`、`max_concurrency`、`max_retries`、`timeout_connect` 和 `timeout_read`。请求采样温度统一由 `llm_models.<槽名>.temperature` 控制。兼容代理的 `base_url` 写到 API 版本，例如 `https://your-provider.example/v1`。不同阶段可显式引用同一个槽。

```sh
make dev
```

`make dev` 从 `.env` 和 `config/global.yaml` 读取配置，连接已运行的原生 PostgreSQL，执行 `alembic upgrade head` 并启动 Kairos。使用反向 WebSocket 时，OneBot 端口就绪后，`make dev` 复用已运行的 NapCat，或用 Xvfb 启动 `~/Napcat/opt/QQ/qq`。安装路径不同可用 `NAPCAT_QQ=/path/to/qq make dev`。按 Ctrl+C 会停止这次由 `make dev` 启动的进程。

使用 `make launcher` 打开 WSLg 桌面启动管理器。窗口可分别启动或停止两个服务，并显示运行日志。关闭窗口会停止由它启动的进程。桌面入口使用系统 Python、`python3-gi` 和 `gir1.2-gtk-3.0`。终端里可用 `make kairos` 或 `make napcat` 单独启动服务。

### 独立后台运行 NapCat

启用 systemd 的 WSL 可以用 `make napcat-start` 启动独立的用户服务。NapCat 读取自身安装目录的配置，在后台等待 QQ 登录。已有前台 NapCat 时，先正常退出该实例，再执行后台启动命令。安装路径不同可用 `NAPCAT_QQ=/path/to/qq make napcat-start`。

```sh
make napcat-start
journalctl --user -u kairos-napcat.service -f
```

启动后在 NapCat WebUI 登录 QQ，默认地址是 [http://127.0.0.1:6099/webui/](http://127.0.0.1:6099/webui/)。登录后可以用 `make kairos` 启动 Kairos。NapCat 若退出，先查看日志，再手动执行 `make napcat-start`。

按 Ctrl+C 退出日志查看。用 `make napcat-stop` 停止后台 NapCat。若需要退出所有登录会话，可用 `loginctl enable-linger "$USER"` 让 systemd 用户管理器继续运行。WSL 实例关闭时后台服务会一起停止。 [systemd 用户会话文档](https://www.freedesktop.org/software/systemd/man/latest/loginctl.html) · [WSL systemd 文档](https://devblogs.microsoft.com/commandline/systemd-support-is-now-available-in-wsl/)

### 直连远程 NapCat

在远程 NapCat 启用 OneBot v11 WebSocket 服务端，并通过可校验证书的 WSS 地址发布。在本地 `.env` 中将 `KAIROS_ONEBOT_ACCESS_TOKEN` 设为远程 OneBot 令牌。在 `config/global.yaml` 中填写远程地址，并将 `bot.self_id` 设为远程 NapCat 所登录的 QQ 号。

```yaml
onebot_ws:
  remote_url: wss://napcat.example.com:28881/
  access_token: "${KAIROS_ONEBOT_ACCESS_TOKEN}"
```

运行 `make kairos`。Kairos 验证证书与登录账号，连接成功时记录 `onebot_forward_connected`，断线后会自动重连。修改远程地址、令牌引用或 QQ 号后重启 Kairos。将 `remote_url` 设为 `null` 可使用反向 WebSocket 接入。

### NapCat 反向 WebSocket

Kairos 的反向监听端口写在 `config/global.yaml` 的 `onebot_ws.port`，默认是 `8080`。改端口后重启 Kairos，并更新 NapCat WebSocket 客户端 URL 中的端口。

1. 在安装目录的 `resources/app/app_launcher/napcat/config/webui.json` 核对 WebUI 端口和登录令牌。本机联调可先将该文件的 `host` 设为 `127.0.0.1`。
2. 先运行 `make napcat`，再打开 NapCat WebUI，默认地址是 [http://127.0.0.1:6099/webui/](http://127.0.0.1:6099/webui/)。也可在 `~/Napcat/opt/QQ` 下运行 `xvfb-run -a ./qq --no-sandbox`。
3. 由账号操作者在 NapCat 登录测试 QQ，再新增一条 **WebSocket 客户端**。下列字段对应 NapCat 的反向连接配置。 [NapCat 接入文档](https://napcat.napneko.icu/use/integration.html) · [客户端配置字段](https://napcat.napneko.icu/config/basic.html)

```json
{
  "name": "Kairos test",
  "enable": false,
  "url": "ws://127.0.0.1:8080/onebot/v11/ws",
  "token": "replace-with-onebot-token",
  "messagePostFormat": "array",
  "reportSelfMessage": false,
  "debug": false
}
```

这条 WebSocket 连接的令牌取 `KAIROS_ONEBOT_ACCESS_TOKEN` 的值。在 `config/global.yaml` 中填好 `bot.self_id` 和 `bot.allowed_groups`，再运行 `make kairos`。启用连接后，在白名单群内 `@` Bot 验证收发。联调结束后停用新增连接，再按 Ctrl+C 清理本次启动的进程。

NapCat 连接 Kairos 后，Kairos 会查询 QQ 账号的在线状态。已设置 `schedule.online_greetings` 时，Bot 向 `allowed_groups` 中的第一个群发送对应时段的上线问候。出现 `onebot_qq_offline` 时，在 NapCat WebUI 重启 NapCat 并重新登录 QQ。群友在白名单群内戳到这个 Bot 时，Bot 会按 `l1a.poke_reply` 在原群回复。 [本机 NapCat WebUI](http://127.0.0.1:6099/webui/)

### 群消息处理流水线

允许接入的群消息先经过 L0 规范化、去重和合并窗口。每群近期上下文容量由 `m0.ring_buffer_size` 管理，逐条收发消息进入 PostgreSQL。管理台的「消息流水线」可按群查看每次执行。

1. **L1-a 规则门控**。真正的 QQ @ 或匹配 `l1a.trigger_names` 直接进入 L2。英文触发词忽略大小写，并按词边界匹配。仅引用 Bot 的消息进入 L1-b，供模型判断是否在回应。
2. **L1-b 模型门控**。模型依据近期群消息和 `l1b.reminder` 输出发言决定与表情意图。超时后本轮沉默，等待期间收到的新消息由下一轮处理。`l1b.fail_open` 控制其他请求失败或 JSON 无效时的行为。
3. **L1-c 表情反馈**。全量门控意图一次交给表情模型。模型从近期消息和支持的 QQ 表情中选择目标与表情，Kairos 记录并派发表情反馈。
4. **L2 主模型**。上下文带上本轮成功的表情反馈。L1-b 放行后允许输出 `<|act:silent|>`。L1-a 直达须给出正文，模型返回沉默或空文本时重试一次，仍无正文时用 `l2.empty_reply_fallback`。
5. **L3 和派发**。校验过期与回复引用。文本按 `l2.max_reply_bubbles` 限制气泡数，代码块和 JSON 保持完整。每条气泡都记录独立的 OneBot 回执。

`l1b.timeout_seconds` 设置每次等待 HTTP 响应头的时限。`l1b.response_headers_retries` 设置响应头超时后额外重试次数，`0` 表示不重试。`l1b.first_text_timeout_seconds` 设置单次请求等待首段模型文本的时限。`l1c.timeout_seconds` 设置表情反馈模型的单次请求总时限。整包响应按读完响应体计时。管理台可查看各次尝试、超时阶段和脱敏后的原始错误。

支持视觉输入的模型可以读取 QQ 图片和表情包。门控读取触发消息的最后一张图，主模型最多读取上下文里最近四张图。图片保持比例缩到最长边 768 像素以内，以 JPEG 附在模型请求中。GIF 等动态图片取第一帧。纯文本模型继续收到 `[图片]` 或 `[表情]` 标记。图片引用保留在运行中的会话缓冲。 [Gemini 图片格式](https://ai.google.dev/gemini-api/docs/image-understanding#supported-formats)

作息、后台记忆、活动和自动压缩分别由 YAML 对应阶段控制。也可通过管理台手动压缩或重置上下文。已持久化摘要可用于恢复旧会话。 [本地 Admin 管理台](#本地-admin-管理台)

### 本地 Admin 管理台

Admin 默认关闭。启用时，在 `config/global.yaml` 中填写以下配置，并在本机 `.env` 中设置 `KAIROS_ADMIN_ACCESS_TOKEN`。

```yaml
admin_ui:  # 本机管理台设置。
  enabled: true  # true 启用，false 关闭。
  host: 127.0.0.1  # 管理台只监听本机。
  port: 8081  # 浏览器访问端口。
  access_token: "${KAIROS_ADMIN_ACCESS_TOKEN}"  # 从 .env 读取访问令牌。
  log_buffer_size: 500  # 内存中保留的日志条数。
  trace_buffer_size: 100  # 内存中保留的流水线记录数。
```

在本地终端运行 `make kairos` 后，打开输出中的 Admin 登录链接即可进入管理台。一次性链接在两分钟内有效，原标签页刷新后继续使用本次会话。普通 URL 可以手动输入配置的访问令牌。日志和追踪缓冲按容量淘汰，流水线详情显示实际请求的分区 Context。 [本机 Admin 管理台](http://127.0.0.1:8081/)

「运行控制」和「Context 预览」按群显示缓冲和估算 Token，并提供「手动压缩上下文」和「开全新上下文」。「实时日志」可筛选决策日志，再点「查看流程图」定位到同一次流水线。「沙箱工作区」展示按 Bot 隔离的画作、表情包、笔记和占用。修改 React 前端后，先运行 `npm --prefix web/admin ci`，再运行 `make admin-build` 生成内嵌静态资源。

认证后可在「Bot 配置」直接编辑 `config/global.yaml` 原文。保存前会校验 YAML 和配置字段，语法错误会标出行列。保存成功后热重载 Bot 和模型，沿用当前 NapCat 连接。Context 预览使用已经生效的配置。全进程重启会排空并释放服务资源，再用当前进程参数和环境重新启动。更改 `.env` 后通过原启动入口重新启动 Kairos，以加载新环境。

## 测试和内存压测

```sh
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest -q -rs
uv run pytest tests/integration/test_e2e_pipeline.py
uv run pytest tests/integration/test_m3_e2e.py
uv run python scripts/bench_memory.py
```

端到端回放用本地 WebSocket 模拟 NapCat，用本地 HTTP 模拟模型接口。M1 场景覆盖独立模型配置、角色分离、过期回复和双 Bot 防互刷。M2 场景覆盖初筛沉默、Gate 与主模型贴表情及回执、主模型 Veto、摘要重启恢复、慢查询期间使用热记忆、精力耗尽后直接 `@` 回复。

M3 的六项回放通过真实 WebSocket 和本地 HTTP 覆盖作息门控、工具闭环、RSS 和生图、快慢并行、Admin 上下文操作与决策日志、触发词和多气泡等。设置 `KAIROS_TEST_PG_DSN` 时，这些测试使用已迁移的独立数据库。 [M3 回放](tests/integration/test_m3_e2e.py) · [QQ 群聊验收清单](docs/M3_GROUP_TEST_CHECKLIST.md)

内存压测在 3 个 Bot、30 个活跃群上回放超过 5,000 条消息，覆盖作息、工作区索引、工具调用、热记忆、滚动摘要以及决策日志与追踪缓冲。脚本检查各项容量，并要求 Kairos Core 的稳态 RSS 小于 180 MB。

M2.1 验收覆盖 19 项本地协议回放，以及 Admin 鉴权、日志与追踪 SSE、安全配置写入、草稿 Context 预览和运行控制。绑定两颗逻辑 CPU、cgroup 内存上限设为 4 GiB 时，压测稳态 RSS 为 **74.02 MB**，保留 500 条日志和 100 条带上下文的流水线追踪。 [Admin 服务测试](tests/admin/test_admin_server.py) · [内存压测](scripts/bench_memory.py)

可选 PostgreSQL 用例使用独立测试库。先设置 `KAIROS_TEST_PG_DSN`，再迁移并测试该数据库。

```sh
KAIROS_PG_DSN="$KAIROS_TEST_PG_DSN" uv run alembic upgrade head
KAIROS_TEST_PG_DSN="$KAIROS_TEST_PG_DSN" uv run pytest -m pg
KAIROS_TEST_PG_DSN="$KAIROS_TEST_PG_DSN" uv run pytest tests/integration/test_m3_e2e.py
```

## 2C4G 部署检查清单

- 在 `/opt/kairos` 检出代码并准备系统用户 `kairos`。由该用户在部署目录运行 `uv sync --no-dev`，生成 unit 使用的 `.venv`。
- 在 `/opt/kairos` 准备 `config/global.yaml` 和权限为 `0600` 的 `.env`，确保系统用户可读取这两个文件。启用服务前，以该用户在 `/opt/kairos` 加载 `.env` 并运行 `.venv/bin/alembic upgrade head`。
- 给 PostgreSQL 加载内存配置片段，在部署机运行上述回放和 RSS 压测。将 OneBot 监听保留在同机回环接口，并核对 `bot.allowed_groups` 群白名单。
- [kairos.service](deploy/kairos.service) 以 `kairos` 用户运行，将 Kairos Core 的 cgroup 内存上限设为 `256M`。安装 unit 后查看服务日志。

```sh
sudo install -m 0644 deploy/kairos.service /etc/systemd/system/kairos.service
sudo systemctl daemon-reload
sudo systemctl enable --now kairos.service
sudo journalctl -u kairos.service -f
```
