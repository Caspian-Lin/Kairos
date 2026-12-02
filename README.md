# Kairos（知时）

Kairos 通过 OneBot v11 反向 WebSocket 接入一个 QQ Bot，提供 Anya 和严格测试 Bot 两种预设。它使用 PostgreSQL 保存群消息和决策审计。Stage 1-B（M2）支持双级门控、贴表情、滚动摘要和免 Embedding 群聊记忆。Stage 1-C（M3）加入作息状态机、隔离工具调用、异步 RSS 和生图、Bot 工作区，以及 Admin 上下文运维。 [当前进度与交接](docs/HANDOFF.md) · [Stage 1 实现规划](docs/Kairos_设计文档/02_Kairos_Stage1_技术栈与2C4G工程实现规划.md)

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

在 `.env` 中设置 PostgreSQL 连接串、NapCat 反向 WebSocket 令牌和模型 API 密钥。数据库密码中的 URL 保留字符需要编码。`.env` 由 Git 忽略。 [.env 模板](.env.sample)

首次启动时，将下面的内容保存为 `config/global.yaml`，填入 NapCat 登录的实际 QQ 号和测试群号。空的 `allowed_groups` 列表允许接入所有群。`bot.preset` 选择 `anya` 或 `strict`，分别沿用 Bot ID `1` 和 `2`。两种预设共享账号和模型配置，历史消息、记忆和工作区按 Bot ID 隔离。

完整的字段、合法值、大小写、范围和默认配置见注释版 [global.example.yaml](config/global.example.yaml)。

```yaml
postgres:  # 群消息和决策日志的数据库设置。
  dsn: "${KAIROS_PG_DSN}"  # PostgreSQL 连接串。
onebot_ws:  # NapCat 反向 WebSocket 设置。
  access_token: "${KAIROS_ONEBOT_ACCESS_TOKEN}"  # 与 NapCat 客户端的令牌一致。
llm_models:  # 以名称定义模型槽，供不同阶段引用。
  chat:  # L2 主模型槽。
    provider: google_ai_studio  # 从 Google AI Studio 获取模型服务。
    api_format: gemini_generate_content  # 使用 Gemini GenerateContent 协议。
    model: gemini-3.5-flash-lite  # 服务商的模型标识。
    api_key: "${GEMINI_API_KEY}"  # 从 .env 读取 API 密钥。
    thinking_level: minimal  # 可选 minimal、low、medium、high，须由模型支持。
  gate:  # L1-b 门控模型槽，L1-c 默认复用。
    provider: google_ai_studio  # 门控可选择独立的模型服务商。
    api_format: gemini_generate_content  # 须与服务商匹配。
    model: gemini-3.5-flash-lite  # 门控模型标识。
    api_key: "${GEMINI_API_KEY}"  # 从 .env 读取 API 密钥。
    thinking_level: minimal  # 门控优先使用低延迟的思考级别。
bot:  # 账号、群白名单和当前预设。
  preset: anya  # anya 运行群聊伙伴，strict 运行严格测试 Bot。
  self_id: 10000000000000001  # 替换为 NapCat 登录的实际 QQ 号。
  allowed_groups: [123456789]  # 替换为实际测试群号。
  anya:  # Anya 的行为覆盖项。
    trigger_names: [Anya, 安雅]  # 触发词命中后直达 L2，英文忽略大小写。
    gate_model_key: gate  # 引用 llm_models 下的模型槽名称。
    system_reminders:  # 各阶段的提示正文，支持 YAML 多行字符串。
      l1b: |-
        有明确问题或对方在继续讨论时再发言。
      l1c: |-
        优先选与情绪贴合的表情。
      l2: |-
        先回答对方问的事，群聊回复保持简短。
    gate:  # 普通群消息的门控设置。
      timeout_seconds: 6.0  # 每次等待 HTTP 响应头的时限，也是表情模型的单次请求时限。
      response_headers_retries: 2  # 未收到 HTTP 响应头时额外重试的次数。
      fail_open: false  # 其他门控错误发生时，false 沉默，true 放行。
      decision_prompt: 话题无关时沉默。适合简短反馈时贴表情。感兴趣或对方明确回应我时放行。  # 门控判定标准。
```

`bot.anya` 和 `bot.strict` 可分别覆盖对应预设的行为字段。更改 `bot` 或 `llm_models` 后，可在管理台保存并热重载。连接、日志、Admin 监听设置和 `.env` 在启动时加载。

`system_reminders.l1b` 优先于 `gate.decision_prompt`，`l1c` 配置表情模型尾注，`l2` 配置主模型尾注。省略字段或设为 `null` 使用默认提示，设为 `""` 省略该阶段的 `<system-reminder>` 块。自定义块使用 YAML 中的正文，运行信息和协议说明单独提供。尾注独立于 `memory.enabled`。便签使用 `<|act:note:便签正文|>`，写入 M1 需要启用记忆。

M0 用 `<#1 [时间] [U1:昵称]>` 标记消息，用 `<回复 #1：原文>` 显示引用。普通回复输出正文。L2 可在开头用 `<回复 #1>` 指定引用目标，该目标优先于 L3 自动引用。L3 的整条回复过期检查仍然生效。

管理台 YAML 编辑器支持全屏、搜索高亮和跳转到行。点击行号旁的箭头可逐级折叠配置块和多行文本。编辑器内可用 Ctrl+F 或 Cmd+F 搜索，Esc 可退出搜索或全屏。

`provider` 选择默认地址和认证方式，`api_format` 选择请求和响应格式。OpenCode Go 可按同一个 API Key 选择不同格式，`model` 填 Go API 的模型 ID。

每个模型可配置 `max_tokens`、`max_concurrency`、`max_retries`、`timeout_connect` 和 `timeout_read`。兼容代理的 `base_url` 写到 API 版本，例如 `https://your-provider.example/v1`。`chat_model_key` 默认为 `chat`，不同用途可引用同一个槽。

```sh
make dev
```

`make dev` 从 `.env` 和 `config/global.yaml` 读取配置，连接已运行的原生 PostgreSQL，执行 `alembic upgrade head` 并启动 Kairos。OneBot 端口就绪后，`make dev` 复用已运行的 NapCat，或用 Xvfb 启动 `~/Napcat/opt/QQ/qq`。安装路径不同可用 `NAPCAT_QQ=/path/to/qq make dev`。按 Ctrl+C 会停止这次由 `make dev` 启动的进程。

使用 `make launcher` 打开 WSLg 桌面启动管理器。窗口可分别启动或停止两个服务，并显示运行日志。关闭窗口会停止由它启动的进程。桌面入口使用系统 Python、`python3-gi` 和 `gir1.2-gtk-3.0`。终端里可用 `make kairos` 或 `make napcat` 单独启动服务。

### 独立后台运行 NapCat

启用 systemd 的 WSL 可以用 `make napcat-start` 启动独立的用户服务。NapCat 读取自身安装目录的配置，在后台等待 QQ 登录。已有前台 NapCat 时，先正常退出该实例，再执行后台启动命令。安装路径不同可用 `NAPCAT_QQ=/path/to/qq make napcat-start`。

```sh
make napcat-start
journalctl --user -u kairos-napcat.service -f
```

启动后在 NapCat WebUI 登录 QQ，默认地址是 [http://127.0.0.1:6099/webui/](http://127.0.0.1:6099/webui/)。登录后可以用 `make kairos` 启动 Kairos。NapCat 若退出，先查看日志，再手动执行 `make napcat-start`。

按 Ctrl+C 退出日志查看。用 `make napcat-stop` 停止后台 NapCat。若需要退出所有登录会话，可用 `loginctl enable-linger "$USER"` 让 systemd 用户管理器继续运行。WSL 实例关闭时后台服务会一起停止。 [systemd 用户会话文档](https://www.freedesktop.org/software/systemd/man/latest/loginctl.html) · [WSL systemd 文档](https://devblogs.microsoft.com/commandline/systemd-support-is-now-available-in-wsl/)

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

NapCat 连接 Kairos 后，Kairos 会查询 QQ 账号的在线状态。在线时，Bot 按北京时间向 `allowed_groups` 中的第一个群发送「早上好」「中午好」或「晚上好」。出现 `onebot_qq_offline` 时，在 NapCat WebUI 重启 NapCat 并重新登录 QQ。群友在白名单群内戳到这个 Bot 时，Bot 会在原群回复 `QAQ`。 [本机 NapCat WebUI](http://127.0.0.1:6099/webui/)

### 群消息处理流水线

允许接入的群消息先经过 L0 规范化、去重和防抖。每个 Bot 在每个群默认保留最近 40 个消息块，逐条收发消息进入 PostgreSQL。管理台的「消息流水线」可按群查看每次执行。

1. **L1-a 规则门控**。真正的 QQ @ 或匹配 `trigger_names` 直接进入 L2。英文触发词忽略大小写，并按词边界匹配。仅引用 Bot 的消息进入 L1-b，供模型判断是否在回应。
2. **L1-b 模型门控**。把近期群消息和 `gate.decision_prompt` 发给门控模型。门控输出是否发言及表情意图。超时后本轮沉默，等待期间收到的新消息由下一轮处理。`gate.fail_open` 控制其他请求失败或 JSON 无效时的行为。
3. **L1-c 表情反馈**。模型从当前群的候选消息和支持的 QQ 表情中选择。Kairos 执行反馈后把目标、表情预览和回执交还 L1-b。每轮最多尝试三次反馈，之后模型决定放行或结束。
4. **L2 主模型**。上下文包含本轮成功的表情反馈。最后一个用户轮次的 reminder 标记来源。L1-b 放行后允许输出 `<|act:silent|>`。L1-a 直达须给出正文，模型返回沉默或空文本时重试一次，再用短句兜底。
5. **L3 和派发**。校验过期与回复引用。多行聊天正文会分气泡发送，最多三条，代码块和 JSON 保持完整。每条气泡都记录独立的 OneBot 回执。

`chat_model_key`、`gate_model_key` 和 `reaction_model_key` 引用 `config/global.yaml` 里的 `llm_models`。省略门控槽时优先使用 `gate`，其次使用主聊天槽。表情选择默认复用门控槽。管理台「Bot 配置」提供字段说明和合法选项。 [本地 Admin 管理台](#本地-admin-管理台)

`gate.timeout_seconds` 默认 6 秒，用于限制 L1-b 每次等待 HTTP 响应头的时间，也是 L1-c 的单次请求总时限。L1-b 在响应头超时后最多额外重试 `gate.response_headers_retries` 次，默认 2 次，设为 `0` 可关闭。每次请求从提交到首段模型文本最多等待 10 秒。整包响应按读完响应体计时。管理台可查看各次尝试、超时阶段和脱敏后的原始错误。

支持视觉输入的模型可以读取 QQ 图片和表情包。门控读取触发消息的最后一张图，主模型最多读取上下文里最近四张图。图片保持比例缩到最长边 768 像素以内，以 JPEG 附在模型请求中。GIF 等动态图片取第一帧。纯文本模型继续收到 `[图片]` 或 `[表情]` 标记。图片引用保留在运行中的会话缓冲。 [Gemini 图片格式](https://ai.google.dev/gemini-api/docs/image-understanding#supported-formats)

作息、精力限制、后台记忆与活动、自动摘要和技能调用在两套运行预设中暂时冻结。依然可以通过管理台手动压缩或重置上下文。已持久化摘要可用于恢复旧会话。 [本地 Admin 管理台](#本地-admin-管理台)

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
