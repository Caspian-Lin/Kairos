export type StepStatus = "ok" | "skipped" | "filtered" | "error";

export type StageKey =
  | "L0_ingest"
  | "L1a_rule_gate"
  | "L1b_model_gate"
  | "hot_memory_and_tools"
  | "L2_context_build"
  | "main_llm"
  | "postprocess"
  | "L3_stale_check"
  | "dispatch";

export interface PipelineStep {
  stage: StageKey | string;
  status: StepStatus;
  latency_ms: number;
  detail: Record<string, unknown>;
}

export interface ContextSection {
  name: string;
  content: string;
  tokens?: number;
}

export interface ContextTurn {
  role: "user" | "assistant" | "system";
  content: string;
  tokens?: number;
}

export interface RequestContext {
  system_sections?: ContextSection[];
  turns?: ContextTurn[];
  reminder?: string;
  attached_tools?: Record<string, unknown>[];
  tool_tokens?: number;
  total_tokens?: number;
  budget_tokens?: number | null;
  sample?: boolean;
}

export interface PipelineTrace {
  trace_id: string;
  bot_id: string;
  group_id: number;
  msg_id: string;
  sender_alias: string;
  input_preview: string;
  started_at: string;
  total_latency_ms: number;
  outcome: string;
  steps: PipelineStep[];
  request_context?: RequestContext | null;
}

export interface LogEntry {
  id: number;
  timestamp: string;
  level: string;
  event: string;
  fields: Record<string, unknown>;
}

export interface BotGroupEnergy {
  group_id: number;
  energy: number;
}

export interface BotFeatures {
  gate: boolean;
  compaction: boolean;
  memory: boolean;
  prompt_style: "companion" | "strict";
  tools: number;
  trace: boolean;
}

export interface BotStatus {
  bot_id: string;
  self_id: number;
  nickname: string;
  online: boolean;
  active_sessions: number;
  groups: BotGroupEnergy[];
  features: BotFeatures;
}

export interface StatusPayload {
  bots: BotStatus[];
  connected_self_ids: number[];
  configurable_bots: string[];
}

export interface BotConfigFormValues {
  nickname: string;
  trigger_names: string[];
  poke_reply: string;
  prompt_style: "companion" | "strict";
  persona_prompt: string;
  instruction_reminder: string;
  "reply_split.enabled": boolean;
  "reply_split.split_paragraphs": boolean;
  "reply_split.max_bubbles": number;
  "gate.enabled": boolean;
  "gate.persona_card": string;
  "rate_limit.cooldown_seconds": number;
  "rate_limit.peer_bot_max_turns": number;
  "compaction.enabled": boolean;
  "compaction.input_token_budget": number;
  "compaction.trigger_tokens": number;
  "compaction.target_summary_tokens": number;
  "compaction.max_retries": number;
  "memory.enabled": boolean;
  "memory.warm_trigger_messages": number;
  "memory.max_notes_recalled": number;
}

export type SafeBotConfigResponse = Record<string, unknown>;

export type ViewKey = "traces" | "logs" | "config" | "context" | "control";
