# 外部沙箱与记忆接入交接

更新于 2026-12-02（北京时间）。运行基线为 `main@1135f43`。先修正普通群聊参与度和门控预算，同时推进 PostgreSQL 记忆基线与异步查帖。第一家社媒选 X，闲时素材先接发布方的 RSS/Atom。树形检索先与现有 SQL 并行对照，效果稳定后再由 dreaming 自动调整。

## 当前运行基线

| 环节 | 当前行为 |
| --- | --- |
| L0 / L1-a | 消息进入群会话后异步持久化。实际 `@` 或命中触发词直达 L2，仅引用 Bot 和其他普通消息进入 L1-b。Anya／Strict 的预设路径绕过旧版精力、冷却和 Bot 互刷限制。防抖默认等待 1.8 秒，最长 4.5 秒。 [运行分流](../src/kairos/runtime/bot_instance.py#L749) · [防抖](../src/kairos/runtime/group_session.py#L331) |
| L1-b / L1-c | L1-b 选择 `pass`、`react` 或 `silent`。选 `react` 后，L1-c 调模型选择目标与表情并回传执行结果，再由 L1-b 判断。每批最多 4 次 L1-b 和 3 次 L1-c，HTTP 重试另计。门控默认在请求失败、超时或输出无效时沉默。 [表情回环](../src/kairos/runtime/bot_instance.py#L1186) · [门控处理](../src/kairos/harness/gate.py#L245) |
| L2 / L3 | 直达轮次要求正文，普通放行轮次仍允许主模型沉默。按默认水位，推理期间会话更新超过 5 次时丢弃回复，直达轮次同样适用。 [主模型提醒](../src/kairos/harness/context_builder.py#L364) · [过期校验](../src/kairos/runtime/stale_check.py#L6) |
| PostgreSQL 与热缓存 | 已有对话摘要、群友画像和事件笔记。旧版后台按批提取，用关键词和 `pg_trgm` 召回并预热。笔记按匹配度、重要度与创建时间排序，同时记录 `last_recalled_at`。当前预设停用自动记忆与活动，L2 可携带已恢复的对话摘要。接回时要同时修改预设开关、后台装配与 L2 注入。 [预设开关](../src/kairos/config.py#L617) · [后台装配](../src/kairos/main.py#L191) · [召回 SQL](../src/kairos/memory/pg_store.py#L150) · [L2 接入点](../src/kairos/runtime/bot_instance.py#L875) |
| 外部素材 | `BotWorkspaceSandbox` 管理本地文件与配额。`TwitterRssActivity` 获取配置的 RSS/Atom，提取文本和链接，评分后写入灵感队列。旧慢脑已支持静默窗口分享，由独立流程生成并发送。群友委托查帖、异步结果回到主流水线以及远程图片接入属于本轮设计。 [工作区](../src/kairos/sandbox/workspace.py#L146) · [RSS](../src/kairos/activities/twitter_rss.py#L179) · [慢脑分享](../src/kairos/runtime/bot_instance.py#L1820) |

基线回放通过 477 项常规测试。临时 PostgreSQL 16 上的存储与 M3 端到端测试共 27 项通过。真实群的参与度、表情回执和线上额度消耗以脱敏实测为准。 [联调记录](HANDOFF.md#待处理的门控参与度问题) · [M3 回放](../tests/integration/test_m3_e2e.py)

## 门控参与度和调用预算

先固定一组脱敏群聊，覆盖明确追问或纠正、值得接话的普通讨论、适合轻反馈的互动、重复刷屏和无关话题。先对照独立的 `gate.persona_card`，再调 `gate.decision_prompt`。门控看到能补充的观点、接得上的梗或群友在回应自己时，可以短答或轻反馈。L1-b 放行后，L2 默认给有内容的短答，话题已过或内容重复时仍可结束本轮。

高置信的引用追问、纠正或委托按明确互动优先处理。普通消息按话题窗口合并后再进 L1-b。先按群限制普通轮次，再按共享的提供方额度统计实际请求和重试，为明确互动预留容量。真实 `@` 和触发词保留直达路径。明确互动在有效期内优先引用原消息续答，普通轮次沿用 L3 的过期判断。

进入 L1-b 的普通轮次只做一次模型判断。选择 `react` 时一并给出候选消息和表情，L1-c 校验同群目标、允许的表情和去重约束后执行并记录回执。发送失败后结束该次反馈。回放时分别记录 L1-a 跳过、L1-b 真沉默或异常、L1-c 已选到 QQ 确认、L2 否决和 L3 丢弃。比较有内容的接话率、每百条入站消息的实际模型请求数和明确互动的响应延迟。

## PostgreSQL 记忆

| 层 | 职责 |
| --- | --- |
| 对话上下文 | 真实群消息、近期顺序、引用关系与对话摘要，用于回答「刚才发生了什么」。 |
| 草稿纸 | 按 Bot 和群保存带来源消息、有效期的候选事实、偏好与事件。受托查找的参考资料按请求单独标识，闲时素材保存在灵感队列。 |
| 长期记忆 | PostgreSQL 持久化有稳定 ID、可追溯来源和版本的事实与事件。与当前问题相关的切片经预热后进入 L2。 |

**日常写入接在 L0 入站后的异步批次。** 由消息数、最长等待和后台预算决定何时抽取，Bot 沉默的轮次同样能贡献证据。可先沿用 `AsyncMemoryWorker` 当前每 6 条预热、每 12 条提取的配置作对照。按已持久化的消息水位和来源 ID 跟踪进度，让重叠窗口与重试复用同一候选。L1-b 专注发言决定，L2 在实际发送后补记可核实的引用、使用或更正信号。 [入站挂点](../src/kairos/runtime/bot_instance.py#L401) · [批量调度](../src/kairos/memory/async_worker.py#L182) · [默认配置](../src/kairos/config.py#L223)

### 树形检索成本

第一版在同一套 PostgreSQL 内建立「群 → 主题摘要 → 事实或事件」浅树，沿用关键词、实体与 `pg_trgm` 索引。现有笔记保留为排序对照。按相关性选出候选主题，在限定节点数内展开叶子。明确点名或追问旧事件时，可按同群实体和关键词直达叶子或冷档。

候选达到相关性门槛后按 `rank = relevance(query, note) − λ × access_cost(note)` 排序。访问成本由路径与存放层级、时间衰退、注入长度和有上限的证据奖励计算。查询次数、展开节点数和注入 token 各自设上限。区分召回、注入和实际使用，只有确认的复用或独立新证据能降低成本。用户明确要求记住的低频事项保留直接召回路径。

### Dreaming 与遗忘

Dreaming 在独立低优先额度内定期处理草稿，合并同源条目，确认晋升，更新主题摘要，并在出现反证时生成新版本。变更记录来源和版本以便回滚。持续超过成本阈值的条目退出默认召回，进入可恢复冷档。重新激活使用较低阈值以减少来回切换。原始消息保留按自身策略处理。

上线前以相同输入并行跑现有 SQL 和新排序。比较 Recall@K、错误或过时记忆、被纠正的事实、低频明确追问、跨群隔离、PG 请求延迟和注入 token。先记录 dreaming 拟做的变更，再开启自动执行。

## 外部沙箱

### 内容来源

- **X 已知链接与按词查找。** 先按原帖 ID 查询。需要关键词查找时，Recent Search 首版只查最近 7 天且限一页，回群选少量匹配内容。按返回资源计预算。查阅当日，官方的 Post 读取标价是每条 0.005 美元。限额或临时故障按窗口退避，已知链接可回链，关键词查询只使用当前可用的来源。 [Post Lookup](https://docs.x.com/x-api/posts/get-post-by-id) · [Recent Search](https://docs.x.com/x-api/posts/search/introduction) · [计费](https://docs.x.com/x-api/getting-started/pricing)
- **闲时订阅。** 先用发布方 RSS/Atom，后续按账号或列表的已见 ID 增量取材。RSSHub 可以作为已有授权来源的替换 feed，X 列表路由有第三方上游依赖。给素材记录原帖发布时间、采集时间、来源 ID 与过期时间。 [时间线](https://docs.x.com/x-api/posts/timelines/introduction) · [列表](https://docs.x.com/x-api/lists/get-list-posts) · [RSSHub 路由](https://github.com/DIYgod/RSSHub/blob/master/lib/routes/twitter/list.ts)
- **小红书。** 首版接收群友主动提供的公开分享链接或摘录。开放账号的 `read_notes` 当前为规划能力。小程序智能体文档说明了站内笔记检索，Kairos 用于 QQ 的站外接入范围仍需核实。 [授权范围](https://openaccount.xiaohongshu.com/docs/scope) · [智能体介绍](https://miniapp.xiaohongshu.com/doc/DC897827)

### 两条接入路径

**受托查帖。** 主流程识别明确请求，把查询和原消息信息写入 PG 队列，受理后可简短确认。独立 Worker 领取任务，只拿查询参数、选定来源的读取权限和自己的调用预算。把成功、查无结果或失败写成结构化结果，随任务持久化待消费事件。成员的后续普通聊天照常进入原流水线。

结果事件携带 Bot、群、请求人、原消息及线程、任务 ID、有效期和持久化重置水位。群会话从独立入口消费它，经 L1-a 校验范围、时效和幂等后，把结果放进本轮 L2 的参考资料区，L3 引用原请求发送。新消息使会话序号前进时，仍以有效请求为准。重置、撤销或过期后终止投递。以任务 ID 去重，成功后记录 OneBot 回执，发送状态未知时按回执核对处理。 [现有串行入口](../src/kairos/runtime/bot_instance.py#L713) · [持久化重置](../src/kairos/runtime/group_session.py#L169)

**闲时采集和分享。** Worker 给素材按来源 ID 去重，筛选后存灵感池。群进入静默窗口且主题合适时，由低优先级分享事件进入主流程。生成前检查同群素材冷却和日额度，发送前复查群状态。程序附可信原帖地址，图片通道首版使用自有或获许可的素材，经本地工作区校验后发送。有当前话题命中的素材也可以作为短期参考。 [现有灵感选取](../src/kairos/runtime/bot_instance.py#L1820) · [X 开发者政策](https://docs.x.com/developer-terms/policy)

## 执行顺序和验收

| 顺序 | 交付与验收 |
| --- | --- |
| 1. 门控 | 跑固定脱敏样本和高频群回放。确认有接话空间的讨论更容易得到有效回应，贴表情可追到 QQ 回执，普通轮次的真实请求数下降，明确互动可优先处理。 |
| 2. PG 基线与查帖 | 两条线并行。记忆线交付有来源的草稿和预热切片，验证沉默轮次、重启和重试。沙箱线先打通已知链接，再支持限额词搜。验证外部查找挂起时群聊照常，完成事件只在原群引用一次，过期和重置路径可以结束任务。 |
| 3. 自适应记忆与闲时分享 | 先对照新旧检索并审看 dreaming 变更。用可控来源覆盖素材去重、静默窗口、日限额、最终发送前的新消息及媒体回执。通过后分别开启自动调权与主动分享。 |

## 参考资料附录

全部链接查阅于 **2026-12-02（北京时间）**。论文日期采用来源标出的提交、修订或会议时间。持续更新的代码与平台文档以查阅日期为准。

### 记忆论文与开源实现

| 来源 | 时间 | 对应设计 |
| --- | --- | --- |
| [Oblivion 论文 §2](https://arxiv.org/html/2604.00131v3#S2) · [开源实现](https://github.com/nec-research/oblivion) · [效用强化代码](https://github.com/nec-research/oblivion/blob/main/src/oblivion/agents/executor.py#L580-L595) | 2026-03-31 首次提交，2026-09-01 修订至 v3 | 访问频率和效用参与衰退、排序与缓存整理。公开代码以已注入条目为候选评估效用。 |
| [Weighted Memory Tree](https://arxiv.org/html/2608.20631v1#S2) | 2026-08-21 提交，预印本 | 按任务表现调整树节点保留分，支持折叠与重开。实验主要是长程任务。 |
| [LightMem 论文](https://arxiv.org/html/2510.18866v4#S3.SS3) · [ICLR 2026](https://proceedings.iclr.cc/paper_files/paper/2026/hash/a05b72653ec5b473732129829ae04195-Abstract-Conference.html) · [开源实现](https://github.com/zjunlp/LightMem) | 2025-10-21 首次提交，2026-02-28 修订至 v4，ICLR 2026 | 按主题整理短期内容，把长期更新移到离线阶段。 |
| [MemTree](https://arxiv.org/html/2410.14052v3#S3) | 2024-10-17 首次提交，2025-03-19 修订至 v3 | 按深度调整插入阈值、维护父摘要，默认召回可平铺全树节点。 |
| [SF-AMS](https://arxiv.org/html/2607.22562v1#S3) | arXiv 页面列出 2026-05-29 提交，预印本 | 使用、冗余与时间影响遗忘和排序，可用于对照强化信号。 |
| [ActiveMem](https://arxiv.org/html/2609.33244v2) | 2026-09-27 首次提交，2026-10-19 修订至 v2 | 学习执行树的扩展、检索与剪枝，作为树控制的进一步参考。 |
| [MemoryOS 论文](https://aclanthology.org/2025.emnlp-main.1318/) · [开源实现](https://github.com/BAI-LAB/MemoryOS) | EMNLP，2025-11 | 短、中、长期层级与热度管理。 |
| [RAPTOR 论文](https://arxiv.org/abs/2401.18059) · [树形检索代码](https://github.com/parthsarthi03/raptor/blob/master/raptor/tree_retriever.py) | 2024-01-31 提交 | 树上逐层检索与平铺检索的实现对照。 |
| [Sleep-time Compute](https://arxiv.org/abs/2504.13171) · [实验代码](https://github.com/letta-ai/sleep-time-compute) · [Letta dreaming](https://docs.letta.com/configuration/memory#dreaming) | 论文于 2025-04-17 提交，代码与文档查阅于 2026-12-02 | 将整理上下文和后台记忆维护从回复时段移开。 |
| [The Components of Agent Memory](https://www.anthropic.com/research/components-of-agent-memory) | 2026-11-06 发布 | 用原始记录整理笔记、修正错误和更新未来上下文的 dreaming 实践。 |
| [LongMemEval](https://arxiv.org/abs/2410.10813) | 2024-10-14 首次提交，2025-03-04 修订至 v2 | 长期对话中的记忆更新、时间与跨会话评测。 |

### 社媒平台与内容获取

| 来源 | 时间 | 核对内容 |
| --- | --- | --- |
| X [帖子查询](https://docs.x.com/x-api/posts/get-post-by-id) · [关键词搜索](https://docs.x.com/x-api/posts/search/introduction) · [账号时间线](https://docs.x.com/x-api/posts/timelines/introduction) · [列表](https://docs.x.com/x-api/lists/get-list-posts) | 2026-12-02 查阅 | ID、关键词、账号与列表对应的官方读取入口。 |
| X [计费](https://docs.x.com/x-api/getting-started/pricing) · [网页嵌入](https://docs.x.com/x-for-websites/embedded-posts/overview) · [开发者政策](https://docs.x.com/developer-terms/policy) · [开发者协议](https://docs.x.com/developer-terms/agreement) | 2026-12-02 查阅 | 按资源计费、网页原帖展示及内容使用与分发范围。 |
| [RSSHub 的 X 列表路由](https://github.com/DIYgod/RSSHub/blob/master/lib/routes/twitter/list.ts) | 2026-12-02 查阅 | 具体路由的上游依赖。 |
| [小红书账号授权范围](https://openaccount.xiaohongshu.com/docs/scope) | 2026-03-29 更新 | `read_notes` 的开放状态。 |
| [小红书小程序智能体介绍](https://miniapp.xiaohongshu.com/doc/DC897827) | 2025-10-31 更新 | 站内笔记检索与智能体接入范围。 |
