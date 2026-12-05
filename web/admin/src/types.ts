export type StepStatus = "ok" | "skipped" | "filtered" | "error";

export type StageKey =
  | "L0_ingest"
  | "onebot_event"
  | "L0_coalesce"
  | "L1a_rule_gate"
  | "L1b_model_gate"
  | "L1c_reaction"
  | "hot_memory_and_tools"
  | "shared_context"
  | "L2_context_build"
  | "main_llm"
  | "postprocess"
  | "L3_stale_check"
  | "dispatch"
  | "archive";

export interface PipelineStep {
  stage: StageKey | string;
  status: StepStatus;
  latency_ms: number;
  offset_ms?: number | null;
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
  stage_tail?: boolean;
}

export interface RequestContext {
  zones?: { zone: "A" | "B" | "C" | "D1" | "D2"; content: string; tokens: number }[];
  gate_reason?: string;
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
  event_type?: string;
  total_latency_ms: number;
  outcome: string;
  steps: PipelineStep[];
  request_context?: RequestContext | null;
  operations?: PipelineOperation[];
}

export interface OperationTiming {
  started_at: string;
  marks: Record<string, number>;
  status: string;
  http_status?: number;
  streaming?: boolean;
  text_chunks?: number;
  error_type?: string;
  error?: string;
  exception_type?: string;
  error_detail?: string;
}

export interface ModelAttempt extends OperationTiming {
  retry_scheduled?: boolean;
  request_json?: unknown;
  response_json?: unknown;
  response_events?: unknown[];
  response_events_truncated?: boolean;
}

export interface PipelineOperation extends OperationTiming {
  kind: "llm" | "onebot" | "postgres" | "tool";
  name: string;
  stage: string;
  model?: string;
  provider?: string;
  api_format?: string;
  request_context?: RequestContext;
  request_options?: Record<string, unknown>;
  output?: string;
  tool_calls?: unknown[];
  prompt_tokens?: number | null;
  completion_tokens?: number | null;
  attempts?: ModelAttempt[];
  msg_id?: string;
  retcode?: number;
  row_id?: string;
  write_result?: "duplicate";
  write_record?: Record<string, unknown>;
  group_message?: {
    group_id: string;
    segments: string[];
    preview: string;
    reply_to_msg_id: string | null;
  };
}

export interface HistoryMessage {
  id: string;
  msg_id: string;
  reply_to_msg_id: string | null;
  sender_qq: string;
  sender_alias: string;
  content: string;
  is_bot: boolean;
  created_at: string;
  event_kind: "message" | "reaction";
}

export interface HistoryPage {
  messages: HistoryMessage[];
  next_before: string | null;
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
  coalesce_tier?: "calm" | "active" | "burst" | "fast";
  coalesce_pending?: boolean;
  quiet_wait_seconds?: number;
  max_wait_seconds?: number;
  inbound_rate_per_min?: number;
  rpm_utilization?: number;
  gate_deferred?: boolean;
  buffered_messages: number;
  estimated_tokens: number;
  estimated_input_tokens?: number;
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

export type ModelPromptStage = "l1b" | "l1c" | "l2" | "l4a" | "l4b" | "l4c" | "l4d";

export interface ActiveBotConfig {
  source: string;
  bot_id: string;
  preset: "anya" | "strict";
  nickname: string;
  trigger_mode: "mention_only" | "all_with_veto";
  trigger_names: string[];
  prompt_style: "companion" | "strict";
  persona_prompt: string;
  system_rules?: Partial<Record<ModelPromptStage, string>> | string;
  system_reminders?: { l1c: string; l2: string };
  allowed_group_ids: string[];
  gate: {
    enabled: boolean;
    decision_prompt: string;
    timeout_seconds: number;
    response_headers_retries?: number;
    first_text_timeout_seconds?: number;
    fail_open: boolean;
  };
  reaction?: { recent_messages_limit: number; timeout_seconds: number };
  model_roles: {
    chat: string;
    gate: string | null;
    reaction: string | null;
    l4a?: string | null;
    l4b?: string | null;
    l4c?: string | null;
    l4d?: string | null;
    activity?: string | null;
  };
  model_slots: { slot: string; provider: string; format: string; model: string }[];
}

export type ViewKey = "traces" | "logs" | "config" | "context" | "control" | "workspace" | "memory" | "history";

export type MemoryScope = "group" | "user";
export type MemoryBudget = 10 | 30;
export type MemoryStatus = "active" | "hot_shortcut" | "folded_archive" | "superseded";
export type MemoryOrigin = "l4a_fact" | "m2_recalled" | "l4c_assoc" | "l2_note";

export interface MemoryNode {
  id: string;
  scope_type: MemoryScope;
  scope_group_id: string | null;
  owner_user_qq: string | null;
  title: string;
  summary_text: string;
  status: MemoryStatus;
  node_type: "root" | "topic" | "leaf";
  cue_terms: string[];
  source_msg_ids: string[];
  path_cost: number | null;
  visible_under_budget: boolean;
}

export interface MemoryEdge {
  parent_id: string;
  child_id: string;
  edge_kind: "hierarchy" | "shortcut";
  edge_cost: number;
  path_cost: number | null;
  visible_under_budget: boolean;
}

export interface MemoryNote {
  id: string;
  scope_group_id: string;
  owner_user_qq: string | null;
  origin: MemoryOrigin;
  summary_text: string;
  source_node_id: string | null;
  ttl_seconds?: number | null;
}

export interface MemoryUser {
  user_qq: string;
  primary_alias: string;
  global_traits_summary: string;
  known_aliases: {
    group_id: string;
    alias: string;
    first_seen_at: string;
    last_seen_at: string;
  }[];
  impressions?: { group_id: string; nickname: string; impression_summary: string }[];
}

export interface MemoryAttribution {
  id: string;
  verdict: "pending" | "used_positive" | "ignored" | "contradicted";
  group_id: string;
  reply_msg_id: string;
  reason: string;
  decided_at: string | null;
}

export interface DreamingLog {
  id: string;
  local_date: string;
  mode: "dry_run" | "active";
  changes: {
    action?: string;
    node_id?: string;
    superseded_node_id?: string | null;
    title?: string;
    edge_cost?: number;
    from_cost?: number;
    status?: MemoryStatus;
    hot_shortcut?: boolean;
    group_id?: string;
    count?: number;
  }[];
}

export interface MemoryTree {
  scope_type: MemoryScope;
  scope_id: string;
  budget: MemoryBudget;
  nodes: MemoryNode[];
  edges: MemoryEdge[];
  attributions?: MemoryAttribution[];
  dreaming?: DreamingLog[];
}

export interface MemorySearch {
  scratchpad: MemoryNote[];
  nodes: MemoryNode[];
  users: MemoryUser[];
}
