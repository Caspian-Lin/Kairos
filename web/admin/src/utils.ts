import type { BotGroupStatus, PipelineStep } from "./types";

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
  DROP_STALE: "过期吞咽",
  VETOED: "主脑沉默",
  DROPPED_REPEAT: "防复读丢弃",
  GATE_SILENT: "初筛沉默",
  GATE_REACT: "初筛贴表情",
  GATE_REACT_FAILED: "初筛表情失败",
  MAIN_REACT: "主脑贴表情",
  MAIN_REACT_FAILED: "主脑表情失败",
  MAIN_REACT_INVALID: "无效表情目标",
  FILTERED: "规则拦截",
  FSM_SLEEPING: "作息休眠拦截",
  TOOL_REQUESTED: "工具请求中断",
  CONTEXT_RESET: "上下文已重置",
  ERROR: "执行异常",
  CANCELLED: "已取消",
};

export const STAGE_META: Record<
  string,
  { code: string; title: string; subtitle: string; band: 1 | 2 }
> = {
  L0_ingest: {
    code: "L0",
    title: "规范化与防抖",
    subtitle: "短 ID 映射、10s 连发合并、RingBuffer 入队与防抖等待",
    band: 1,
  },
  L1a_rule_gate: {
    code: "L1-a",
    title: "规则门控",
    subtitle: "精力值、发言冷却、同伴 Bot 限轮、触发模式判定",
    band: 1,
  },
  L1b_model_gate: {
    code: "L1-b",
    title: "模型初筛门控",
    subtitle: "轻量小模型 JSON 决策：放行 / 沉默 / 贴表情 / 工具需求",
    band: 1,
  },
  hot_memory_and_tools: {
    code: "Slow",
    title: "热记忆与工具挂载",
    subtitle: "读取后台慢脑热缓存（摘要/画像/笔记/线程）并按需装载工具 Schema",
    band: 1,
  },
  L2_context_build: {
    code: "L2",
    title: "Context 组装",
    subtitle: "Strict Role-Split、相对时间轴、Token 预算裁剪与系统分段",
    band: 2,
  },
  main_llm: {
    code: "LLM",
    title: "主聊天模型",
    subtitle: "主力群聊推理（保留 Veto 否决权与贴表情协议）",
    band: 2,
  },
  postprocess: {
    code: "Post",
    title: "后处理与防复读",
    subtitle: "解析静默/表情控制符，二元组 Jaccard 相似度去重校验",
    band: 2,
  },
  L3_stale_check: {
    code: "L3",
    title: "发送前过期校验",
    subtitle: "比对 trigger_seq 与 current_seq 增量 Δ，决定直发 / 补引用 / 丢弃",
    band: 2,
  },
  dispatch: {
    code: "Send",
    title: "动作派发与留档",
    subtitle: "通过 OneBot 发送回复或表情，扣减精力并回写历史与审计",
    band: 2,
  },
};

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

export function exactGroupId(group: BotGroupStatus): string | null {
  if (group.group_id_text !== undefined) return parseGroupId(group.group_id_text);
  return Number.isSafeInteger(group.group_id) && group.group_id > 0
    ? String(group.group_id)
    : null;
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

export function reasonLabel(reason: unknown): string {
  const raw = typeof reason === "string" ? reason : "";
  const map: Record<string, string> = {
    pass: "全部规则通过",
    fsm_sleeping: "作息休眠拦截",
    low_energy: "群精力不足",
    peer_bot_limit: "同群 Bot 互聊达上限",
    cooldown: "处于发言冷却期",
    mention_only: "仅响应直接提及",
    not_addressed: "未被直接提及",
    gate_disabled: "未启用模型门控",
    direct_address: "直接提及放行",
    gate_fallback_open: "门控异常·放行兜底",
    gate_fallback_closed: "门控异常·沉默兜底",
    gate_invalid_reaction: "表情参数无效转沉默",
    vetoed: "主脑已选择沉默",
    repeated_dropped: "已因复读丢弃",
    tool_request: "仅输出工具调用",
  };
  return map[raw] ?? (raw || "—");
}

export function summarizeStep(step: PipelineStep): string {
  const d = step.detail || {};
  if (step.status === "error") {
    return typeof d.error_type === "string" ? `异常: ${d.error_type}` : "阶段异常";
  }
  switch (step.stage) {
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
      const r = reasonLabel(d.reason);
      return [d.fsm_state, r, typeof d.energy === "number" ? `精力 ${d.energy}` : ""]
        .filter(Boolean).join(" · ");
    }
    case "L1b_model_gate": {
      if (step.status === "skipped") return reasonLabel(d.skip_reason || "gate_disabled");
      const act = typeof d.action === "string" ? d.action.toUpperCase() : "EVAL";
      if (d.direct_bypass) return `${act} · 直接提及放行`;
      if (typeof d.reason === "string" && d.reason) return `${act} · ${d.reason}`;
      return act;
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
      return [turns, tok].filter(Boolean).join(" · ") || "已组装";
    }
    case "main_llm": {
      if (step.status === "skipped") return "未调用";
      const model = typeof d.model === "string" ? d.model : "主模型";
      const chars = typeof d.output_chars === "number" ? `${d.output_chars} 字` : "";
      const tools = Array.isArray(d.tool_results) && d.tool_results.length ? `沙箱工具×${d.tool_results.length}` : "";
      return [model, chars, tools].filter(Boolean).join(" · ");
    }
    case "postprocess": {
      if (step.status === "skipped") return reasonLabel(d.reason || "");
      if (d.vetoed) return "Veto 沉默否决";
      if (d.repeated) return `复读拦截 (${d.max_similarity ?? "?"})`;
      if (d.action === "react") return `贴表情 ${emojiLabel(d.emoji_id)}`;
      return `放行正文 · 相似度 ${d.max_similarity ?? 0}`;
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
      if (d.media_kind) return `${act} · ${d.media_kind === "sticker" ? "表情包" : "图片"}`;
      if (typeof d.message_id === "string" && d.message_id) return `${act} · m${d.message_id}`;
      if (d.emoji_id) return `${act} · ${emojiLabel(d.emoji_id)}`;
      return act;
    }
    default:
      return step.status;
  }
}
