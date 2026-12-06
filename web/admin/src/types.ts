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

export interface HistoryGroups {
  group_ids: string[];
  groups?: { group_id: string; group_name: string | null }[];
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
  group_name?: string;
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
  group_names?: Record<string, string>;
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
export type MemoryVerdict = "pending" | "used_positive" | "ignored" | "contradicted";
export type DreamingMode = "off" | "dry_run" | "active";
export type DreamingAction = "promote" | "supersede" | "adjust_edge" | "compact_topic"
  | "drop_low_salience" | "skip_recalled" | "update_user_root_impression";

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
  entity_qqs: string[];
  has_embedding?: boolean;
  embedding_dim?: number;
  utility_score: number;
  superseded_by: string | null;
  created_at: string;
  updated_at: string;
  last_used_at: string | null;
  path_cost: number | null;
  full_path_cost?: number | null;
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
  cue_terms: string[];
  source_msg_ids: string[];
  entity_qqs: string[];
  corrected: boolean;
  created_at: string;
  last_accessed_at: string | null;
  expires_at: string | null;
  consolidated_at: string | null;
}

export interface MemoryUser {
  user_qq: string;
  primary_alias: string;
  global_traits_summary: string;
  root_impression?: string;
  user_leaf_count?: number;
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
  verdict: MemoryVerdict;
  group_id: string;
  source_node_id: string;
  reply_msg_id: string;
  reply_text: string;
  reason: string;
  created_at: string;
  decided_at: string | null;
  applied_at: string | null;
}

export interface MemoryEvidence {
  msg_id: string;
  last_msg_id: string;
  sender_qq: string;
  sender_alias: string;
  content: string;
  created_at: string;
  is_bot: boolean;
}

export interface DreamingChange {
  action?: string;
  node_id?: string;
  superseded_node_id?: string | null;
  topic_id_text?: string;
  new_leaf_id_text?: string;
  compacted_leaf_ids_text?: string[];
  scope_id?: string;
  scope_type?: MemoryScope;
  owner_user_qq?: string;
  title?: string;
  summary_text?: string;
  edge_cost?: number;
  from_cost?: number;
  status?: MemoryStatus;
  hot_shortcut?: boolean;
  group_id?: string;
  origin_group_id?: string;
  count?: number;
}

export interface DreamingLog {
  id: string;
  local_date: string;
  mode: Exclude<DreamingMode, "off">;
  created_at: string;
  changes: DreamingChange[];
}

export interface MemoryTree {
  scope_type: MemoryScope;
  scope_id: string;
  budget: MemoryBudget;
  nodes: MemoryNode[];
  edges: MemoryEdge[];
  attributions?: MemoryAttribution[];
  dreaming?: DreamingLog[];
  evidence_messages?: MemoryEvidence[];
}

export interface MemorySearch {
  scratchpad: MemoryNote[];
  nodes: MemoryNode[];
  users: MemoryUser[];
}

export interface MemoryUsersPage {
  users: MemoryUser[];
  next_cursor?: string | null;
}

export interface MemoryConfig {
  enabled: boolean;
  m0_ring_buffer_size: number;
  m1_max_items: number;
  m1_max_notes: number;
  m1_snapshot_max_tokens: number;
  m1_snapshot_enabled: boolean;
  warm_trigger_messages: number;
  on_demand_recall_enabled: boolean;
  on_demand_timeout_seconds: number;
  deep_recall_mode: "action" | "tool" | "off";
  normal_budget: number;
  deep_budget: number;
  idle_extract_seconds: number;
  idle_extract_min_messages: number;
  dreaming_mode: DreamingMode;
  dreaming_hour_local: number;
  embedding: {
    enabled: boolean; provider: string; model: string; dimensions: number | null; min_similarity: number;
  };
  model_slots: Record<"l4a" | "l4b" | "l4c" | "l4d", string | null>;
}

export interface MemoryOverview {
  config: MemoryConfig;
  m0: {
    group_id: string;
    buffer_messages: number;
    ring_buffer_size: number;
    summaries_count: number;
    watermark: { covered_until_msg_id: string; covered_until_at: string; updated_at: string } | null;
  } | null;
  m1: {
    total_items: number;
    max_items: number;
    estimated_tokens: number;
    max_tokens: number;
    by_origin: Record<MemoryOrigin, number>;
    corrected_count: number;
    expiring_count: number;
  } | null;
  m2: {
    total_nodes: number;
    topics: number;
    leaves: number;
    by_status: Record<MemoryStatus, number>;
    embedded_nodes: number;
    embeddable_nodes: number;
    shortcut_edges: number;
    known_users_count: number;
  } | null;
  l4: {
    attributions: Record<MemoryVerdict, number> & { total: number; recent: MemoryAttribution[] };
    dreaming_latest: (Omit<DreamingLog, "changes"> & {
      total_changes: number;
      by_action: Record<DreamingAction, number>;
    }) | null;
    recent_events: MemoryEvent[];
  };
}

export interface MemoryEvent {
  trace_id: string;
  event_type: "message" | "l4a" | "l4b" | "l4c" | "l4d" | "note";
  group_id: string;
  started_at: string;
  total_latency_ms: number;
  outcome: string;
  input_preview: string;
  summary: string;
  steps: PipelineStep[];
}
