export type StepStatus = "ok" | "skipped" | "filtered" | "error";

export type StageKey =
  | "L0_ingest"
  | "L1a_rule_gate"
  | "L1b_model_gate"
  | "L1c_reaction"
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
  image_count?: number;
}

export interface RequestContext {
  system_sections?: ContextSection[];
  turns?: ContextTurn[];
  reminder?: string;
  attached_tools?: Record<string, unknown>[];
  tool_tokens?: number;
  total_tokens?: number;
  budget_tokens?: number | null;
  has_session?: boolean;
}

export interface PipelineTrace {
  trace_id: string;
  bot_id: string;
  group_id: number;
  group_id_text?: string;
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
  configured_group_ids?: string[];
  fsm_state: BotFsmState;
  gate_stats: GateStats;
  workspace_usage: WorkspaceUsage | null;
  features: BotFeatures;
}

export interface StatusPayload {
  bots: BotStatus[];
  connected_self_ids: number[];
  trace_group_ids?: Record<string, string[]>;
}

export interface YamlDiagnostic {
  message: string;
  line: number | null;
  column: number | null;
}

export interface ConfigYaml {
  source: string;
  revision: string;
  diagnostic: YamlDiagnostic | null;
}

export interface ActiveBotConfig {
  source: string;
  bot_id: string;
  preset: "anya" | "strict" | null;
  nickname: string;
  trigger_mode: "mention_only" | "all_with_veto";
  trigger_names: string[];
  prompt_style: "companion" | "strict";
  persona_prompt: string;
  instruction_reminder: string;
  allowed_group_ids: string[];
  gate: {
    enabled: boolean;
    persona_card: string;
    decision_prompt: string;
    recent_messages_limit: number;
    timeout_seconds: number;
    fail_open: boolean;
  };
  model_roles: { chat: string; gate: string | null; reaction: string | null; worker: string | null };
  model_slots: { slot: string; provider: string; format: string; model: string }[];
}

export type ViewKey = "traces" | "logs" | "config" | "context" | "control" | "workspace";
