import type { BotGroupStatus, BotStatus, PipelineStep, StatusPayload } from "./types";

export const EMOJI_LABELS: Record<string, string> = {
  "76": "赞",
  "66": "爱心",
  "13": "呲牙",
  "79": "胜利",
  "63": "玫瑰",
};

export const OUTCOME_LABELS: Record<string, string> = {
  SEND_DIRECT: "直接发送",
  SEND_WITH_REPLY: "引用发送",
  DROP_STALE: "过期丢弃",
  VETOED: "主模型沉默",
  DROPPED_REPEAT: "重复回复拦截",
  GATE_SILENT: "门控沉默",
  GATE_REACT: "表情反馈后结束",
  GATE_REACT_FAILED: "表情反馈失败",
  MAIN_REACT: "主模型贴表情",
  MAIN_REACT_FAILED: "主模型表情失败",
  MAIN_REACT_INVALID: "无效表情目标",
  FILTERED: "规则拦截",
  FSM_SLEEPING: "作息休眠拦截",
  TOOL_REQUESTED: "工具请求中断",
  CONTEXT_RESET: "上下文已重置",
  COMPACTED: "压缩完成",
  COMPACTION_SKIPPED: "未更新上下文",
  BACKGROUND_COMPLETED: "后台任务完成",
  BACKGROUND_SKIPPED: "后台任务无更新",
  THINK: "后台联想",
  NOTE: "M1 便签",
  MEDIA_REJECTED: "媒体不可用拦截",
  succeeded: "任务成功",
  failed: "任务失败",
  expired: "任务过期",
  DELIVERED: "已回调发送",
  EXPIRED: "回调已过期",
  ALREADY_DELIVERED: "已送达跳过",
  ERROR: "执行异常",
  CANCELLED: "已取消",
};

export const EVENT_LABELS: Record<string, string> = {
  message: "群消息", epoch: "Epoch 压缩", reset: "M0 重置",
  l4a: "L4-a 事实提取", l4b: "L4-b 效用归因", l4c: "L4-c 联想",
  l4d: "L4-d 做梦整理", note: "M1 便签",
  tool_job: "后台工具任务", tool_callback: "工具回调发言",
};

export const TOOL_LABELS: Record<string, string> = {
  draw: "绘图",
  web: "网页检索",
};

export const TOOL_STATUS_LABELS: Record<string, string> = {
  admitted: "已受理",
  queue_full: "队列已满",
  disabled: "未启用",
};

export const STAGE_META: Record<
  string,
  { code: string; title: string; subtitle: string; band: 1 | 2 }
> = {
  onebot_event: {
    code: "OneBot", title: "群事件到达", subtitle: "反向 WebSocket 接收群消息", band: 1,
  },
  L0_ingest: {
    code: "L0",
    title: "规范化与入库",
    subtitle: "映射发言人短 ID，写入 M0，提交 PostgreSQL",
    band: 1,
  },
  L0_coalesce: {
    code: "L0", title: "动态合并窗口", subtitle: "按优先级、静默间隔和消息速率合批", band: 1,
  },
  L1a_rule_gate: {
    code: "L1-a",
    title: "回复触发检查",
    subtitle: "命中触发词或 @ Bot 后直接要求回复",
    band: 1,
  },
  L1b_model_gate: {
    code: "L1-b",
    title: "模型门控",
    subtitle: "一次输出发言决定和表情意图",
    band: 1,
  },
  L1c_reaction: {
    code: "L1-c",
    title: "表情反馈",
    subtitle: "一次批量匹配并派发表情",
    band: 1,
  },
  hot_memory_and_tools: {
    code: "HotContext",
    title: "读取热记忆",
    subtitle: "读取统一 M1 工作台和工具",
    band: 1,
  },
  shared_context: {
    code: "KV", title: "共享上下文", subtitle: "准备 L1-b 与 L2 的对话前缀", band: 1,
  },
  L2_context_build: {
    code: "L2",
    title: "Context 组装",
    subtitle: "组装群历史、触发要求和已有的成功反馈",
    band: 2,
  },
  main_llm: {
    code: "LLM",
    title: "主聊天模型",
    subtitle: "按消息路径生成群聊回复",
    band: 2,
  },
  postprocess: {
    code: "Post",
    title: "后处理与防复读",
    subtitle: "解析模型输出并检查重复回复",
    band: 2,
  },
  L3_stale_check: {
    code: "L3",
    title: "发送前过期校验",
    subtitle: "按群消息增量决定直发、补引用或丢弃",
    band: 2,
  },
  dispatch: {
    code: "Send",
    title: "OneBot 动作派发",
    subtitle: "短句分段发送，逐条记录 OneBot 回执",
    band: 2,
  },
  archive: {
    code: "PG", title: "归档与审计", subtitle: "从首笔进入归档队列到最后一笔完成，期间可并行发送", band: 2,
  },
  epoch_compact: { code: "Epoch", title: "生成上下文摘要", subtitle: "整理将离开当前纪元的消息", band: 2 },
  epoch_commit: { code: "M0", title: "写入新纪元", subtitle: "保存摘要并保留尾部消息", band: 2 },
  epoch_watermark: { code: "M0", title: "保存重置边界", subtitle: "提交水位与热缓存变更", band: 2 },
  note_commit: { code: "M1", title: "写入短期便签", subtitle: "更新统一 M1 工作台", band: 2 },
  memory_register: { code: "L4-b", title: "登记待评估回复", subtitle: "关联回复和使用的记忆节点", band: 2 },
  memory_load: { code: "PG", title: "读取记忆与证据", subtitle: "读取作用域内的必要材料", band: 2 },
  memory_model: { code: "LLM", title: "慢脑模型", subtitle: "执行提取、归因或联想请求", band: 2 },
  memory_search: { code: "M2", title: "查找相关记忆", subtitle: "按联想词检索记忆图谱", band: 2 },
  memory_commit: { code: "PG", title: "提交记忆变更", subtitle: "写入数据库并更新热缓存", band: 2 },
  dreaming_scan: { code: "定时", title: "扫描待处理群", subtitle: "读取近期记忆和提取进度", band: 2 },
  dreaming_plan: { code: "L4-d", title: "扫尾与合并计划", subtitle: "扫尾提取，规划长期记忆更新", band: 2 },
  dreaming_commit: { code: "PG", title: "应用与归档", subtitle: "写入做梦审计和长期记忆", band: 2 },
  subagent_llm: { code: "SubLLM", title: "子代理思考", subtitle: "多轮 AgentLoop 模型决策", band: 2 },
  subagent_tool: { code: "SubTool", title: "子代理工具", subtitle: "执行外部检索、生图或沙箱工具", band: 2 },
  tool_job: { code: "Job", title: "后台任务汇总", subtitle: "记录子代理最终交付物与结果", band: 2 },
  callback_context: { code: "L2", title: "回调上下文", subtitle: "结合最新群聊与任务结果组装上下文", band: 2 },
  callback_llm: { code: "LLM", title: "回调发言模型", subtitle: "主模型根据任务结果组织回复", band: 2 },
  callback_dispatch: { code: "Send", title: "回调派发", subtitle: "发送回复正文与图片回群聊", band: 2 },
  tool_callback: { code: "Callback", title: "工具回调", subtitle: "后台工具结果回调状态", band: 2 },
};

export function stepKey(step: Pick<PipelineStep, "stage">, index: number): string {
  return `${step.stage}::${index}`;
}

export function isSubagentLlmStage(stage: string, detail?: Record<string, unknown>): boolean {
  return stage === "subagent_llm" || stage.startsWith("subagent_llm_") || detail?.kind === "subagent_llm";
}

export function isSubagentToolStage(stage: string, detail?: Record<string, unknown>): boolean {
  return stage === "subagent_tool" || stage.startsWith("subagent_tool_") || detail?.kind === "subagent_tool";
}

export function getStageMeta(
  stepOrStage: PipelineStep | string,
): { code: string; title: string; subtitle: string; band: 1 | 2 } {
  const stage = typeof stepOrStage === "string" ? stepOrStage : stepOrStage.stage;
  const detail = typeof stepOrStage === "string" ? undefined : stepOrStage.detail;
  if (isSubagentLlmStage(stage, detail)) {
    const turn = typeof detail?.turn === "number" ? detail.turn : Number(stage.split("_").pop()) || null;
    return {
      code: turn ? `Turn ${turn}` : "SubLLM",
      title: "子代理 LLM",
      subtitle: turn ? `第 ${turn} 轮思考与工具决策` : "子代理模型思考与决策",
      band: 2,
    };
  }
  if (isSubagentToolStage(stage, detail)) {
    const turn = typeof detail?.turn === "number" ? detail.turn : null;
    const name = typeof detail?.name === "string" && detail.name ? detail.name : "子代理工具";
    return {
      code: turn ? `T${turn}·Tool` : "SubTool",
      title: name,
      subtitle: turn ? `第 ${turn} 轮调用 ${name}` : `调用工具 ${name}`,
      band: 2,
    };
  }
  return STAGE_META[stage] ?? { code: stage, title: stage, subtitle: "", band: 2 };
}

export function formatMs(ms: number | undefined | null): string {
  if (typeof ms !== "number" || !Number.isFinite(ms)) return "—";
  if (ms >= 1000) return `${(ms / 1000).toFixed(2)} s`;
  return `${Math.round(ms)} ms`;
}

export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${(bytes / (1024 * 1024)).toFixed(1)} MiB`;
}

export function parseGroupId(value: string): string | null {
  if (!/^[0-9]{1,19}$/.test(value)) return null;
  const groupId = BigInt(value);
  return groupId > 0n && groupId <= 9_223_372_036_854_775_807n ? groupId.toString() : null;
}

export function exactGroupId(group: Pick<BotGroupStatus, "group_id" | "group_id_text">): string | null {
  if (group.group_id_text !== undefined) return parseGroupId(group.group_id_text);
  return Number.isSafeInteger(group.group_id) && group.group_id > 0
    ? String(group.group_id)
    : null;
}

export function groupIdsForBot(bot: BotStatus | undefined): string[] {
  if (!bot) return [];
  return [...new Set([
    ...bot.groups.map(exactGroupId),
    ...(bot.configured_group_ids ?? []).map(parseGroupId),
  ].filter((id): id is string => id !== null))];
}

export function formatGroupLabel(
  groupId: string, groupNames?: Record<string, string>, prefix?: string,
): string {
  const name = groupNames?.[groupId]?.trim();
  return name ? `${name} (${groupId})` : [prefix, groupId].filter(Boolean).join(" ");
}

export function groupNamesForStatus(
  status?: Pick<StatusPayload, "bots"> | null, botId?: string,
): Record<string, string> {
  const names: Record<string, string> = {};
  for (const bot of status?.bots ?? []) {
    if (botId && bot.bot_id !== botId) continue;
    for (const group of bot.groups) {
      const id = exactGroupId(group);
      if (id && group.group_name) names[id] = group.group_name;
    }
    Object.assign(names, bot.group_names);
  }
  return names;
}

export function formatTime(iso: string): string {
  try {
    return new Date(iso).toLocaleTimeString("zh-CN", { hour12: false });
  } catch {
    return iso;
  }
}

export function prettyJson(value: unknown): string {
  return JSON.stringify(value, null, 2);
}

export function emojiLabel(id: unknown): string {
  if (id === null || id === undefined || id === "") return "—";
  const key = String(id);
  const name = EMOJI_LABELS[key];
  return name ? `#${key} (${name})` : `#${key}`;
}

export function gateActionLabel(action: unknown): string {
  if (action === "pass") return "放行";
  if (action === "silent") return "沉默";
  if (action === "react") return "转表情反馈";
  return typeof action === "string" && action ? action : "—";
}

export const REACTION_STATUS_LABELS: Record<string, string> = {
  sent: "已发送",
  failed: "发送失败",
  invalid: "反馈参数无效",
  duplicate: "重复反馈已跳过",
};

export function reasonLabel(reason: unknown): string {
  const raw = typeof reason === "string" ? reason : "";
  const map: Record<string, string> = {
    pass: "放行",
    forced_trigger: "命中触发词或 @ Bot",
    forced_reply: "命中必回触发，直达 L2",
    model_gate: "普通消息进入模型门控",
    reaction_limit: "本轮反馈次数已用完",
    fsm_sleeping: "作息休眠拦截",
    provider_rpm_limit: "触发 RPM 上限，暂缓门控",
    peer_bot_limit: "同群 Bot 互聊达上限",
    cooldown: "处于发言冷却期",
    mention_only: "仅响应直接提及",
    not_addressed: "未被直接提及",
    gate_disabled: "未启用模型门控",
    direct_address: "直接提及放行",
    gate_fallback_open: "门控异常·放行兜底",
    gate_fallback_closed: "门控异常·沉默兜底",
    gate_invalid_reaction: "表情参数无效转沉默",
    vetoed: "主模型选择沉默",
    repeated_dropped: "已因复读丢弃",
    tool_request: "仅输出工具调用",
  };
  return map[raw] ?? (raw || "—");
}

export function summarizeStep(step: PipelineStep): string {
  const d = step.detail || {};
  if (step.status === "error") {
    return stepErrorSummary(step);
  }
  switch (step.stage) {
    case "onebot_event":
      return "已接收群消息";
    case "L0_coalesce":
      return `${d.tier ?? "默认"} · 锁等待 ${formatMs(Number(d.lock_wait_ms ?? 0))}`;
    case "L0_ingest": {
      const tags: string[] = [];
      if (d.is_at_bot) tags.push("@Bot");
      else if (d.is_reply_to_bot) tags.push("引用");
      else if (d.mentions_bot_name) tags.push("喊名");
      else tags.push("普通群聊");
      if (d.merged) tags.push("连发合并");
      if (typeof d.debounce_wait_ms === "number" && d.debounce_wait_ms > 0) {
        tags.push(`防抖 ${formatMs(d.debounce_wait_ms)}`);
      }
      return tags.join(" · ");
    }
    case "L1a_rule_gate": {
      if (step.status === "skipped") return "未到达";
      return reasonLabel(d.forced_reply ? "forced_reply" : d.reason);
    }
    case "L1b_model_gate": {
      if (step.status === "skipped") return reasonLabel(d.skip_reason || "gate_disabled");
      const intents = Array.isArray(d.react_intents) ? `${d.react_intents.length} 个表情意图` : "";
      const reason = typeof d.reason === "string" && d.reason ? reasonLabel(d.reason) : "";
      return [gateActionLabel(d.action), intents, reason].filter(Boolean).join(" · ");
    }
    case "L1c_reaction": {
      if (step.status === "skipped") return "未触发表情反馈";
      const reactions = Array.isArray(d.reactions) ? d.reactions : [];
      return reactions.length
        ? `已成功 ${reactions.filter((item) => item?.status === "sent").length} / ${reactions.length} 次`
        : "已结束反馈";
    }
    case "hot_memory_and_tools": {
      if (step.status === "skipped") return "未到达";
      const parts: string[] = [];
      if (d.warm) {
        parts.push(
          `摘要${Number(d.summaries_count ?? 0)} 画像${Number(d.impressions_count ?? 0)} 笔记${Number(d.notes_count ?? 0)}`
        );
      } else {
        parts.push("未读取热缓存");
      }
      const tools = Array.isArray(d.attached_tools) ? d.attached_tools : [];
      if (tools.length) parts.push(`工具×${tools.length}`);
      if (d.inspiration_count) parts.push(`灵感×${d.inspiration_count}`);
      if (d.workspace_files_count) parts.push(`工作区×${d.workspace_files_count}`);
      return parts.join(" · ");
    }
    case "L2_context_build": {
      if (step.status === "skipped") return "未到达";
      const turns = typeof d.turns === "number" ? `${d.turns} 轮` : "";
      const tok =
        typeof d.estimated_usage === "number"
          ? `${d.estimated_usage.toLocaleString()} tok`
          : "";
      return [d.forced_reply ? "要求回复" : "", turns, tok].filter(Boolean).join(" · ") || "已组装";
    }
    case "shared_context":
      return `${d.history_messages ?? 0} 条历史`;
    case "archive":
      return typeof d.completed_writes === "number" ? `完成 ${d.completed_writes} 次写入` : "等待归档";
    case "main_llm": {
      if (step.status === "skipped") return "未调用";
      const model = typeof d.model === "string" ? d.model : "主模型";
      const chars = typeof d.output_chars === "number" ? `${d.output_chars} 字` : "";
      const tools = Array.isArray(d.tool_results) && d.tool_results.length ? `沙箱工具×${d.tool_results.length}` : "";
      return [model, chars, tools].filter(Boolean).join(" · ");
    }
    case "postprocess": {
      if (step.status === "skipped") return reasonLabel(d.reason || "");
      if (d.forced_reply_fallback) return "已采用必回兜底";
      if (d.forced_reply_retried) return "必回触发 · 已重试";
      if (d.vetoed) return "主模型选择沉默";
      if (d.repeated) return `复读拦截 (${d.max_similarity ?? "?"})`;
      if (d.action === "react") return `贴表情 ${emojiLabel(d.emoji_id)}`;
      const labels = [];
      if (d.action === "reply") labels.push("放行正文");
      const asyncTools = Array.isArray(d.async_tools) ? d.async_tools : [];
      if (asyncTools.length > 0) {
        const names = asyncTools
          .map((item) => (item && typeof item === "object" && "name" in item ? TOOL_LABELS[String((item as Record<string, unknown>).name)] ?? String((item as Record<string, unknown>).name) : ""))
          .filter(Boolean);
        labels.push(`工具: ${names.join("/") || asyncTools.length}`);
      }
      if (d.think_hint || d.action === "think") labels.push("后台联想");
      if (d.note_text || d.action === "note") labels.push("M1 便签");
      return labels.length ? labels.join(" · ") : `相似度 ${d.max_similarity ?? 0}`;
    }
    case "L3_stale_check": {
      if (step.status === "skipped") return reasonLabel(d.skip_reason || "");
      const delta = typeof d.delta === "number" ? `Δ=${d.delta}` : "";
      const act = typeof d.action === "string" ? OUTCOME_LABELS[d.action] || d.action : "";
      return [delta, act].filter(Boolean).join(" · ");
    }
    case "dispatch": {
      if (step.status === "skipped") return "无需发送";
      const act = typeof d.action === "string" ? OUTCOME_LABELS[d.action] || d.action : "已派发";
      const submitted = Array.isArray(d.submitted_jobs) ? d.submitted_jobs : [];
      const jobSuffix = submitted.length > 0 ? ` · 启动后台×${submitted.length}` : "";
      if (d.media_kind) return `${act} · ${d.media_kind === "sticker" ? "表情包" : "图片"}${jobSuffix}`;
      if (typeof d.sent_bubbles === "number" && d.sent_bubbles > 1) return `${act} · ${d.sent_bubbles} 条${jobSuffix}`;
      if (typeof d.message_id === "string" && d.message_id) return `${act} · m${d.message_id}${jobSuffix}`;
      if (d.emoji_id) return `${act} · ${emojiLabel(d.emoji_id)}${jobSuffix}`;
      return `${act}${jobSuffix}`;
    }
    case "tool_job": {
      const toolName = typeof d.tool === "string" ? TOOL_LABELS[d.tool] ?? d.tool : "";
      const summary = typeof d.summary === "string" && d.summary ? d.summary : "";
      return [toolName, summary].filter(Boolean).join(" · ") || (step.status === "ok" ? "任务完成" : "任务未完成");
    }
    case "callback_context": {
      const toolName = typeof d.tool === "string" ? TOOL_LABELS[d.tool] ?? d.tool : "";
      const turns = typeof d.turns === "number" ? `${d.turns} 轮` : "";
      const tok = typeof d.estimated_usage === "number" ? `${d.estimated_usage.toLocaleString()} tok` : "";
      const img = d.artwork_path ? "附作品图" : "";
      return [toolName, turns, tok, img].filter(Boolean).join(" · ") || "已组装回调上下文";
    }
    case "callback_llm": {
      const model = typeof d.model === "string" ? d.model : "主模型";
      const chars = typeof d.output_chars === "number" ? `${d.output_chars} 字` : "";
      return [model, chars].filter(Boolean).join(" · ") || "已生成回调发言";
    }
    case "callback_dispatch":
    case "tool_callback": {
      const parts: string[] = [];
      if (typeof d.tool === "string" && d.tool) parts.push(TOOL_LABELS[d.tool] ?? d.tool);
      if (d.media_relpath) parts.push("附图片");
      if (typeof d.message_id === "string" && d.message_id) parts.push(`m${d.message_id}`);
      return parts.join(" · ") || (step.status === "ok" ? "已回调发送" : "未发送");
    }
    default: {
      if (isSubagentLlmStage(step.stage, d)) {
        const calls = Array.isArray(d.tool_calls) ? d.tool_calls.filter((x): x is string => typeof x === "string") : [];
        const tok = typeof d.completion_tokens === "number" ? `${d.completion_tokens} tok` : "";
        return [calls.length > 0 ? `调用 ${calls.join(", ")}` : "文本输出", tok].filter(Boolean).join(" · ");
      }
      if (isSubagentToolStage(step.stage, d)) {
        const args = d.arguments && typeof d.arguments === "object" ? (d.arguments as Record<string, unknown>) : null;
        const extra = d.deliverable
          ? "已交付成品"
          : typeof args?.width === "number" && typeof args?.height === "number"
            ? `${args.width}×${args.height}`
            : typeof args?.query === "string"
              ? args.query
              : typeof args?.draft_path === "string"
                ? args.draft_path
                : "";
        return extra || "已执行";
      }
      return step.status === "ok" ? "已执行" : step.status === "filtered" ? "无更新" : "未到达";
    }
  }
}

export const MODEL_TIMEOUT_LABELS: Record<string, string> = {
  timeout: "模型请求超时",
  preparation_timeout: "模型请求准备超时",
  response_headers_timeout: "等待 HTTP 响应头超时",
  first_token_timeout: "等待首段模型文本超时",
  response_body_timeout: "等待模型响应结束超时",
};

export function errorLabel(error: unknown): string {
  const labels: Record<string, string> = {
    ...MODEL_TIMEOUT_LABELS,
    TimeoutError: "请求等待超时",
    provider_error: "模型服务请求失败",
    invalid_json: "模型输出没有通过 JSON 校验",
    LLMConfigError: "模型配置有误",
    LLMRequestError: "模型服务请求失败",
    LLMResponseError: "模型回复无法解析",
    BotOfflineError: "QQ 账号离线或 OneBot 连接已断开",
    OneBotSendError: "OneBot 发送失败，请查看实时日志中的回执",
    ValidationError: "数据校验未通过",
  };
  return typeof error === "string" && error ? labels[error] ?? `处理失败（${error}）` : "处理失败";
}

export function stepErrorSummary(step: PipelineStep): string {
  const detail = step.detail ?? {};
  const rounds = Array.isArray(detail.rounds) ? detail.rounds : [];
  const failedRound = [...rounds].reverse().find((round) => typeof round?.error_type === "string");
  const error = detail.error_type ?? failedRound?.error_type;
  if (step.stage === "L1b_model_gate") {
    const timeout = detail.timeout_seconds;
    const status = error === "timeout" && typeof timeout === "number"
      ? `门控模型未在 ${timeout} 秒内返回`
      : errorLabel(error);
    const fallback = detail.reason === "gate_fallback_open" ? "本轮已按配置放行"
      : detail.reason === "gate_fallback_closed" && typeof error === "string" && MODEL_TIMEOUT_LABELS[error]
        ? "本轮已沉默" : detail.reason === "gate_fallback_closed" ? "本轮已按配置沉默" : "";
    return [status, fallback].filter(Boolean).join(" · ");
  }
  if (step.stage === "L1c_reaction" && !error) return "没有表情反馈发送成功，请查看批量派发回执";
  return errorLabel(error);
}
