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

export type BotFsmState = "CHATTING" | "BROWSING" | "SLEEPING";

export interface BotGroupStatus {
  group_id: number;
  group_id_text?: string;
  energy: number;
  buffered_messages: number;
  estimated_tokens: number;
}

export interface GateStats {
  pass_count: number;
  silent_count: number;
  react_count: number;
  fallback_count: number;
  veto_count: number;
}

export interface ContextOperationResult {
  bot_id: string;
  group_id: number;
  group_id_text?: string;
  operation: "reset" | "compact";
  status: "succeeded" | "skipped" | "reset_required";
  attempts: number;
  before_tokens: number;
  after_tokens: number;
  cleared_messages: number;
  summary_preview: string;
  context_generation: number;
}

export type WorkspaceCategory = "artworks" | "stickers" | "notes";

export interface WorkspaceFileEntry {
  category: WorkspaceCategory;
  rel_path: string;
  size_bytes: number;
  caption: string;
  tags: string[];
  created_at: string;
  shared: boolean;
}

export interface WorkspaceUsage {
  files: number;
  total_bytes: number;
  max_files: number;
  max_total_bytes: number;
  max_file_bytes: number;
}

export interface WorkspacePayload {
  bot_id: string;
  files: WorkspaceFileEntry[];
  usage: WorkspaceUsage;
}

export interface BotFeatures {
  gate: boolean;
  compaction: boolean;
  memory: boolean;
  workspace: boolean;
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
  groups: BotGroupStatus[];
  fsm_state: BotFsmState;
  gate_stats: GateStats;
  workspace_usage: WorkspaceUsage | null;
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
  trigger_mode: "mention_only" | "all_with_veto" | null;
  prompt_style: "companion" | "strict";
  persona_prompt: string;
  instruction_reminder: string;
  "reply_split.enabled": boolean;
  "reply_split.split_paragraphs": boolean;
  "reply_split.max_bubbles": number;
  "gate.enabled": boolean;
  "gate.persona_card": string;
  "gate.energy_max": number;
  "gate.energy_recover_per_min": number;
  "gate.energy_cost_reply": number;
  "gate.energy_cost_react": number;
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
  "schedule.enabled": boolean;
  "schedule.timezone": string;
  "schedule.sleep_hours": [number, number];
  "schedule.wake_on_direct_address": boolean;
  "schedule.browsing_interval_minutes": number;
  "workspace.enabled": boolean;
  "workspace.max_files": number;
  "workspace.max_file_bytes": number;
  "workspace.max_total_bytes": number;
  "activity.enabled": boolean;
  "activity.max_daily_shares_per_group": number;
  "activity.min_share_gap_hours": number;
  "activity.quiet_window_minutes": [number, number];
  "activity.min_interest_score": number;
  "activity.default_ttl_hours": number;
  "image_gen.enabled": boolean;
  "image_gen.model": string;
  "image_gen.cooldown_minutes": number;
  "image_gen.timeout_seconds": number;
}

export type SafeBotConfigResponse = Record<string, unknown>;

export type ViewKey = "traces" | "logs" | "config" | "context" | "control" | "workspace";
