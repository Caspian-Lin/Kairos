import { createContext, useCallback, useContext, useEffect, useRef, useState } from "react";
import type { FormEvent, ReactNode } from "react";
import {
  Activity,
  ArrowRight,
  ArrowUpRight,
  BookOpen,
  ChevronRight,
  Database,
  Layers3,
  MessageSquareQuote,
  Moon,
  Network,
  RefreshCw,
  Search,
  SlidersHorizontal,
  Sparkles,
  Users,
  X,
} from "lucide-react";
import type { ApiClient } from "../api";
import {
  CueTerms,
  MEMORY_STATUS,
  MemoryStatusBadge,
  MemoryTreeGraph,
  NODE_TYPES,
} from "../components/MemoryTreeGraph";
import type {
  BotStatus,
  DreamingAction,
  DreamingChange,
  DreamingLog,
  MemoryAttribution,
  MemoryBudget,
  MemoryConfig,
  MemoryEvent,
  MemoryNode,
  MemoryNote,
  MemoryOrigin,
  MemoryOverview,
  MemoryScope,
  MemorySearch,
  MemoryStatus,
  MemoryTree,
  MemoryUser,
  MemoryVerdict,
  StatusPayload,
} from "../types";
import { EVENT_LABELS, formatGroupLabel, groupIdsForBot, groupNamesForStatus, OUTCOME_LABELS, parseGroupId, prettyJson } from "../utils";

const MemoryGroupNames = createContext<Record<string, string>>({});

function MemoryGroupLabel({ id }: { id: string }) {
  return formatGroupLabel(id, useContext(MemoryGroupNames), "群");
}

const ORIGINS: Record<MemoryOrigin, string> = {
  l4a_fact: "L4-a 事实",
  m2_recalled: "M2 召回",
  l4c_assoc: "L4-c 联想",
  l2_note: "L2 便签",
};
const ORIGIN_TONES: Record<MemoryOrigin, string> = {
  l4a_fact: "ok",
  m2_recalled: "info-blue",
  l4c_assoc: "accent",
  l2_note: "warning",
};
const VERDICTS: Record<MemoryVerdict, string> = {
  used_positive: "正向",
  ignored: "未使用",
  contradicted: "纠错",
  pending: "待评估",
};
const VERDICT_TONES: Record<MemoryVerdict, string> = {
  used_positive: "ok",
  ignored: "skipped",
  contradicted: "error",
  pending: "warning",
};
const ACTIONS: Record<DreamingAction, string> = {
  promote: "晋升",
  supersede: "替换覆盖",
  adjust_edge: "边权调权",
  compact_topic: "主题压缩",
  drop_low_salience: "低价值丢弃",
  skip_recalled: "跳过回声",
  update_user_root_impression: "更新人物印象",
};
const ACTION_TONES: Record<DreamingAction, string> = {
  promote: "ok",
  supersede: "warning",
  adjust_edge: "info-blue",
  compact_topic: "accent",
  drop_low_salience: "error",
  skip_recalled: "skipped",
  update_user_root_impression: "info-blue",
};
const TABS = {
  tree: { label: "记忆树图谱", icon: Network },
  scratchpad: { label: "M1 工作台", icon: Layers3 },
  users: { label: "跨群用户", icon: Users },
  dreaming: { label: "L4 慢脑与 Dreaming", icon: Moon },
};
type MemoryTab = keyof typeof TABS;
type OpenTree = (scope: MemoryScope, id: string, node?: string) => void;

const STATUSES = Object.keys(MEMORY_STATUS) as MemoryStatus[];
const ORIGIN_KEYS = Object.keys(ORIGINS) as MemoryOrigin[];
const VERDICT_KEYS = Object.keys(VERDICTS) as MemoryVerdict[];
const ACTION_KEYS = Object.keys(ACTIONS) as DreamingAction[];
const STEP_STATUS = { ok: "完成", skipped: "跳过", filtered: "过滤", error: "错误" };
const CONFIG_LABELS: Record<Exclude<keyof MemoryConfig, "embedding" | "model_slots">, string> = {
  enabled: "记忆系统",
  m0_ring_buffer_size: "M0 缓冲容量",
  m1_max_items: "M1 条目上限",
  m1_max_notes: "M1 便签上限",
  m1_snapshot_max_tokens: "M1 快照 Token 上限",
  m1_snapshot_enabled: "M1 快照",
  warm_trigger_messages: "周期预热门槛",
  on_demand_recall_enabled: "常驻按需召回",
  on_demand_timeout_seconds: "按需召回超时（秒）",
  deep_recall_mode: "深挖模式",
  normal_budget: "常规路径预算",
  deep_budget: "深度路径预算",
  idle_extract_seconds: "空闲抽取间隔（秒）",
  idle_extract_min_messages: "空闲抽取最少消息",
  dreaming_mode: "Dreaming 模式",
  dreaming_hour_local: "Dreaming 本地小时",
};
const EMBEDDING_LABELS: Record<keyof MemoryConfig["embedding"], string> = {
  enabled: "向量检索",
  provider: "提供方",
  model: "模型",
  dimensions: "维度",
  min_similarity: "最低余弦阈值",
};

function time(value: string | null | undefined, compact = false): string {
  if (!value) return "—";
  const date = new Date(value);
  if (Number.isNaN(date.valueOf())) return value;
  return date.toLocaleString(
    "zh-CN",
    compact
      ? { month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", hour12: false }
      : { hour12: false },
  );
}

function matchesPerson(user: MemoryUser, filter: string) {
  const needle = filter.trim().toLocaleLowerCase();
  if (!needle) return true;
  return [user.user_qq, user.primary_alias, ...user.known_aliases.map(alias => alias.alias)].some(
    value => value.toLocaleLowerCase().includes(needle),
  );
}

function useMemoryRequest<T>(
  load: ((signal: AbortSignal) => Promise<T>) | null,
  refresh: number,
  onError: (message: string) => void,
) {
  const [result, setResult] = useState<{
    load: typeof load;
    refresh: number;
    data?: T;
    error?: boolean;
  }>();
  useEffect(() => {
    if (!load) return;
    const controller = new AbortController();
    void load(controller.signal)
      .then(data => {
        if (!controller.signal.aborted) setResult({ load, refresh, data });
      })
      .catch((error: Error) => {
        if (controller.signal.aborted) return;
        setResult({ load, refresh, error: true });
        onError(error.message);
      });
    return () => controller.abort();
  }, [load, refresh, onError]);
  const current = result?.load === load && result?.refresh === refresh ? result : undefined;
  return { data: current?.data, error: current?.error, loading: Boolean(load && !current) };
}

function State({ children }: { children: ReactNode }) {
  return (
    <p className="empty-state" role="status">
      {children}
    </p>
  );
}

function Details({
  title,
  children,
  initialOpen = false,
  className = "",
}: {
  title: ReactNode;
  children: ReactNode;
  initialOpen?: boolean;
  className?: string;
}) {
  const [expanded, setExpanded] = useState(initialOpen);
  return (
    <details
      className={`memory-details ${className}`}
      open={initialOpen || undefined}
      onToggle={event => {
        if (event.target === event.currentTarget) setExpanded(event.currentTarget.open);
      }}
    >
      <summary>
        <ChevronRight size={14} aria-hidden="true" />
        <span className="memory-details-title">{title}</span>
      </summary>
      {(expanded || initialOpen) && <div className="memory-details-body">{children}</div>}
    </details>
  );
}

function RawJson({ value }: { value: unknown }) {
  return (
    <pre className="memory-json" tabIndex={0}>
      {prettyJson(value)}
    </pre>
  );
}

function KeyValues({ entries }: { entries: [string, ReactNode][] }) {
  return (
    <dl className="memory-kv">
      {entries.map(([label, value]) => (
        <div key={label}>
          <dt>{label}</dt>
          <dd>{value}</dd>
        </div>
      ))}
    </dl>
  );
}

function showSetting(value: string | number | boolean | null): string {
  if (typeof value === "boolean") return value ? "开启" : "关闭";
  return value === null ? "—" : String(value);
}

function ProgressBar({
  value,
  max,
  tone = "accent",
}: {
  value: number;
  max: number;
  tone?: "accent" | "ok" | "info" | "warn";
}) {
  const pct = max > 0 ? Math.min(100, Math.max(0, (value / max) * 100)) : 0;
  const full = max > 0 && value >= max;
  return (
    <span className="memory-bar" aria-hidden="true">
      <span
        className="memory-bar-fill"
        data-tone={full ? "warn" : tone}
        style={{ width: `${pct}%` }}
      />
    </span>
  );
}

function SegmentedBar({
  segments,
  total,
}: {
  segments: { key: string; value: number; tone: string; label: string }[];
  total: number;
}) {
  const denominator = total > 0 ? total : 1;
  return (
    <span className="memory-seg-bar" aria-hidden="true">
      {segments
        .filter(seg => seg.value > 0)
        .map(seg => (
          <span
            key={seg.key}
            className="memory-seg-slice"
            data-tone={seg.tone}
            title={`${seg.label}: ${seg.value}`}
            style={{ width: `${Math.max(4, (seg.value / denominator) * 100)}%` }}
          />
        ))}
    </span>
  );
}

function Capacity({ label, value, max }: { label: string; value: number; max: number }) {
  return (
    <span className="memory-capacity">
      <span className="memory-capacity-row">
        <span>{label}</span>
        <strong className="mono">
          {value.toLocaleString()} / {max.toLocaleString()}
        </strong>
      </span>
      <ProgressBar value={value} max={max} />
    </span>
  );
}

function OriginBadge({ origin, count }: { origin: MemoryOrigin; count?: number }) {
  return (
    <span className={`badge ${ORIGIN_TONES[origin]}`}>
      {ORIGINS[origin]}
      {count !== undefined && ` ${count}`}
    </span>
  );
}

function ActionBadge({ action, count }: { action?: string; count?: number }) {
  const key = action as DreamingAction;
  return (
    <span className={`badge ${ACTION_TONES[key] ?? "skipped"}`}>
      {ACTIONS[key] ?? action ?? "变更"}
      {count !== undefined && ` ${count}`}
    </span>
  );
}

function RuntimePolicy({ config }: { config: MemoryConfig }) {
  return (
    <Details title="展开完整运行策略、Embedding 参数与模型槽位" className="memory-policy">
      <KeyValues
        entries={(Object.keys(CONFIG_LABELS) as (keyof typeof CONFIG_LABELS)[]).map(key => [
          CONFIG_LABELS[key],
          <span title={key}>{showSetting(config[key])}</span>,
        ])}
      />
      <div className="memory-policy-split">
        <div>
          <h3>Embedding 检索配置</h3>
          <KeyValues
            entries={(Object.keys(EMBEDDING_LABELS) as (keyof MemoryConfig["embedding"])[]).map(
              key => [EMBEDDING_LABELS[key], showSetting(config.embedding[key])],
            )}
          />
        </div>
        <div>
          <h3>L4 慢脑模型槽位</h3>
          <KeyValues
            entries={Object.entries(config.model_slots).map(([key, value]) => [
              `L4-${key.slice(-1)}`,
              value || "未单独配置",
            ])}
          />
        </div>
      </div>
      <Details title="原始运行策略 JSON">
        <RawJson value={config} />
      </Details>
    </Details>
  );
}

function StageCard({
  code,
  title,
  icon,
  active,
  onClick,
  children,
}: {
  code: string;
  title: string;
  icon: ReactNode;
  active: boolean;
  onClick: () => void;
  children: ReactNode;
}) {
  return (
    <li className="memory-stage" data-active={active}>
      <button
        className="memory-stage-button"
        type="button"
        aria-current={active ? "step" : undefined}
        onClick={onClick}
      >
        <span className="memory-stage-head">
          <span className="memory-stage-code">
            {icon}
            <span className="mono">{code}</span>
          </span>
          <span className="memory-stage-name">{title}</span>
        </span>
        <span className="memory-stage-body">{children}</span>
      </button>
    </li>
  );
}

function Overview({
  overview,
  groupId,
  activeTab,
  goTo,
  onGroupTree,
}: {
  overview: MemoryOverview;
  groupId: string;
  activeTab: MemoryTab;
  goTo: (tab: MemoryTab, section?: string) => void;
  onGroupTree: () => void;
}) {
  const { m0, m1, m2, l4, config } = overview;
  const { attributions, dreaming_latest: dreaming } = l4;
  const embedding = config.embedding;
  const embedPct =
    m2 && m2.embeddable_nodes > 0
      ? Math.round((m2.embedded_nodes / m2.embeddable_nodes) * 100)
      : null;

  const nonZeroOrigins = m1
    ? ORIGIN_KEYS.filter(key => m1.by_origin[key] > 0).map(
        key => `${ORIGINS[key].replace(/^L4-[a-z] |^M2 |^L2 /, "")} ${m1.by_origin[key]}`,
      )
    : [];

  const nonZeroActions = dreaming
    ? ACTION_KEYS.filter(action => dreaming.by_action[action] > 0)
    : [];

  return (
    <section className="memory-overview" aria-label="记忆全链路">
      <div className="memory-overview-heading">
        <div className="memory-overview-title-row">
          <h2>全链路实时概况</h2>
          <span className={`badge ${config.enabled ? "ok" : "skipped"}`}>
            {config.enabled ? "记忆已启用" : "记忆已关闭"}
          </span>
          <span className={`badge ${config.on_demand_recall_enabled ? "info-blue" : "skipped"}`}>
            On-Demand {config.on_demand_recall_enabled ? "常驻" : "关闭"}
          </span>
          <span className="badge">深挖 {config.deep_recall_mode}</span>
        </div>
        {groupId && <span className="mono muted">当前 · <MemoryGroupLabel id={groupId} /></span>}
      </div>

      <ol className="memory-pipeline">
        <StageCard
          code="M0"
          title="对话底库"
          icon={<Database size={14} />}
          active={activeTab === "dreaming"}
          onClick={() => goTo("dreaming", "memory-m0")}
        >
          {m0 ? (
            <>
              <span className="memory-stage-kpi">
                <strong>{m0.buffer_messages}</strong>
                <small className="mono">/ {m0.ring_buffer_size} 条</small>
              </span>
              <ProgressBar value={m0.buffer_messages} max={m0.ring_buffer_size} />
              <span className="memory-stage-meta">
                摘要 {m0.summaries_count} · 水位{" "}
                {m0.watermark ? time(m0.watermark.covered_until_at, true) : "未抽取"}
              </span>
            </>
          ) : (
            <span className="memory-stage-empty">选择群号查看 M0 缓冲</span>
          )}
        </StageCard>

        <StageCard
          code="M1"
          title="工作台"
          icon={<Layers3 size={14} />}
          active={activeTab === "scratchpad"}
          onClick={() => goTo("scratchpad")}
        >
          {m1 ? (
            <>
              <span className="memory-stage-kpi">
                <strong>{m1.total_items}</strong>
                <small className="mono">/ {m1.max_items} 条</small>
              </span>
              <SegmentedBar
                total={Math.max(m1.total_items, 1)}
                segments={[
                  { key: "l4a", value: m1.by_origin.l4a_fact, tone: "ok", label: "L4-a 事实" },
                  { key: "m2", value: m1.by_origin.m2_recalled, tone: "info", label: "M2 召回" },
                  { key: "l4c", value: m1.by_origin.l4c_assoc, tone: "accent", label: "L4-c 联想" },
                  { key: "l2", value: m1.by_origin.l2_note, tone: "warn", label: "L2 便签" },
                ]}
              />
              <span className="memory-stage-meta">
                {m1.estimated_tokens}/{m1.max_tokens} tok
                {nonZeroOrigins.length > 0 ? ` · ${nonZeroOrigins.slice(0, 2).join(" / ")}` : " · 空"}
              </span>
            </>
          ) : (
            <span className="memory-stage-empty">选择群号查看 M1</span>
          )}
        </StageCard>

        <StageCard
          code="M2"
          title="记忆树与向量"
          icon={<Network size={14} />}
          active={activeTab === "tree"}
          onClick={onGroupTree}
        >
          {m2 ? (
            <>
              <span className="memory-stage-kpi">
                <strong>{m2.leaves}</strong>
                <small>叶子 · {m2.topics} 主题</small>
              </span>
              <ProgressBar
                value={embedding.enabled ? m2.embedded_nodes : m2.by_status.active + m2.by_status.hot_shortcut}
                max={embedding.enabled ? Math.max(m2.embeddable_nodes, 1) : Math.max(m2.leaves, 1)}
                tone={embedding.enabled ? "info" : "ok"}
              />
              <span className="memory-stage-meta">
                {embedding.enabled
                  ? `向量 ${embedPct ?? 0}% · ${embedding.model} ${embedding.dimensions ?? ""}d`
                  : `活跃 ${m2.by_status.active} · 热捷径 ${m2.by_status.hot_shortcut} · 词项模式`}
              </span>
            </>
          ) : (
            <span className="memory-stage-empty">选择群号查看记忆树</span>
          )}
        </StageCard>

        <StageCard
          code="L4-a/b/c"
          title="抽取与归因"
          icon={<Sparkles size={14} />}
          active={activeTab === "dreaming"}
          onClick={() => goTo("dreaming", "memory-events")}
        >
          <span className="memory-stage-kpi">
            <strong>{attributions.total}</strong>
            <small>条效用归因</small>
          </span>
          <SegmentedBar
            total={Math.max(attributions.total, 1)}
            segments={[
              { key: "pos", value: attributions.used_positive, tone: "ok", label: "正向" },
              { key: "ign", value: attributions.ignored, tone: "muted", label: "未使用" },
              { key: "con", value: attributions.contradicted, tone: "err", label: "纠错" },
              { key: "pen", value: attributions.pending, tone: "warn", label: "待评估" },
            ]}
          />
          <span className="memory-stage-meta">
            {attributions.total > 0
              ? `正向 ${attributions.used_positive} · 纠错 ${attributions.contradicted} · 待评 ${attributions.pending}`
              : config.idle_extract_seconds > 0
                ? `空闲 ${Math.round(config.idle_extract_seconds / 60)}m 抽取 · ≥${config.idle_extract_min_messages}条`
                : "空闲抽取关闭"}
          </span>
        </StageCard>

        <StageCard
          code="L4-d"
          title="Dreaming"
          icon={<Moon size={14} />}
          active={activeTab === "dreaming"}
          onClick={() => goTo("dreaming", "memory-dreaming-audit")}
        >
          <span className="memory-stage-kpi">
            <strong>{dreaming ? dreaming.total_changes : 0}</strong>
            <small>{dreaming ? `项 · ${dreaming.local_date}` : "暂无记录"}</small>
          </span>
          <div className="memory-stage-dream-tags">
            <span className={`badge ${config.dreaming_mode === "active" ? "ok" : "skipped"} mono`}>
              {config.dreaming_mode}
            </span>
            {nonZeroActions.slice(0, 2).map(action => (
              <ActionBadge key={action} action={action} count={dreaming!.by_action[action]} />
            ))}
          </div>
          <span className="memory-stage-meta">
            每日 {String(config.dreaming_hour_local).padStart(2, "0")}:00 整理
          </span>
        </StageCard>
      </ol>

      <RuntimePolicy config={config} />
    </section>
  );
}

function AttributionList({ records }: { records: MemoryAttribution[] }) {
  if (!records.length) return <State>暂无归因记录。</State>;
  return (
    <ul className="memory-rows">
      {records.map((item, index) => (
        <li key={item.id ?? index}>
          <div className="memory-chips">
            <span className={`badge ${VERDICT_TONES[item.verdict]}`}>{VERDICTS[item.verdict]}</span>
            <span className="mono muted">
              <MemoryGroupLabel id={item.group_id} /> · 回复 #{item.reply_msg_id}
            </span>
          </div>
          {item.reply_text && <p className="memory-text">{item.reply_text}</p>}
          {item.reason && <p className="memory-text muted">{item.reason}</p>}
          <small className="muted">
            创建 {time(item.created_at)}
            {item.decided_at && ` · 评估 ${time(item.decided_at)}`}
            {item.applied_at && ` · 应用 ${time(item.applied_at)}`}
          </small>
        </li>
      ))}
    </ul>
  );
}

function dreamingAction(change: DreamingChange) {
  return change.action === "promote" && change.superseded_node_id ? "supersede" : change.action;
}

function DreamingMutation({
  change,
  onOpen,
  scope,
  scopeId,
}: {
  change: DreamingChange;
  onOpen: OpenTree;
  scope?: MemoryScope;
  scopeId?: string;
}) {
  const groupId = change.group_id ?? change.origin_group_id;
  const targetScope =
    change.scope_type ?? (change.owner_user_qq ? "user" : groupId ? "group" : scope);
  const targetId =
    change.scope_id ?? (targetScope === "user" ? change.owner_user_qq : groupId) ?? scopeId;
  const nodeIds = [
    ...new Set(
      [
        change.node_id,
        change.superseded_node_id,
        change.topic_id_text,
        change.new_leaf_id_text,
        ...(change.compacted_leaf_ids_text ?? []),
      ].filter((id): id is string => Boolean(id)),
    ),
  ];
  return (
    <li>
      <div className="memory-chips">
        <ActionBadge action={dreamingAction(change)} />
        {groupId && <small className="mono muted"><MemoryGroupLabel id={groupId} /></small>}
        {change.status && <MemoryStatusBadge status={change.status} />}
        {change.from_cost !== undefined && (
          <small className="mono">
            {change.from_cost.toFixed(2)} → {change.edge_cost?.toFixed(2) ?? "—"}
          </small>
        )}
        {change.count !== undefined && <small>{change.count} 条</small>}
      </div>
      {change.title && <p className="memory-text">{change.title}</p>}
      {change.summary_text && <p className="memory-text muted">{change.summary_text}</p>}
      <div className="memory-chips">
        {nodeIds.map(id =>
          targetScope && targetId ? (
            <button
              type="button"
              key={id}
              className="memory-link"
              onClick={() => onOpen(targetScope, targetId, id)}
            >
              节点 #{id}
              <ArrowUpRight size={13} />
            </button>
          ) : (
            <span key={id} className="memory-tag mono">
              #{id}
            </span>
          ),
        )}
        {!nodeIds.length && targetScope === "user" && targetId && (
          <button type="button" className="memory-link" onClick={() => onOpen("user", targetId)}>
            个人树 {targetId}
            <ArrowUpRight size={13} />
          </button>
        )}
      </div>
      <Details title="原始变更 JSON">
        <RawJson value={change} />
      </Details>
    </li>
  );
}

function DreamingList({
  logs,
  onOpen,
  scope,
  scopeId,
}: {
  logs: DreamingLog[];
  onOpen: OpenTree;
  scope?: MemoryScope;
  scopeId?: string;
}) {
  if (!logs.length) return <State>暂无整理记录。</State>;
  return (
    <div className="memory-stack">
      {logs.map(log => {
        const counts = new Map<string, number>();
        for (const change of log.changes) {
          const action = dreamingAction(change);
          if (action) counts.set(action, (counts.get(action) ?? 0) + 1);
        }
        return (
          <Details
            key={log.id}
            title={
              <span className="memory-chips">
                <strong className="mono">{log.local_date}</strong>
                <span className={`badge ${log.mode === "dry_run" ? "warning" : "ok"}`}>
                  {log.mode === "dry_run" ? "试运行" : "已执行"}
                </span>
                <small className="muted">{log.changes.length} 项变更</small>
                {[...counts].map(([action, count]) => (
                  <ActionBadge key={action} action={action} count={count} />
                ))}
              </span>
            }
          >
            <small className="muted">记录于 {time(log.created_at)}</small>
            <ul className="memory-rows">
              {log.changes.map((change, index) => (
                <DreamingMutation
                  key={index}
                  change={change}
                  onOpen={onOpen}
                  scope={scope}
                  scopeId={scopeId}
                />
              ))}
            </ul>
          </Details>
        );
      })}
    </div>
  );
}

function EventList({ events }: { events: MemoryEvent[] }) {
  if (!events.length) return <State>暂无近期记忆事件。</State>;
  return (
    <div className="memory-stack">
      {events.map(event => {
        const label =
          event.event_type === "message" ? event.summary : EVENT_LABELS[event.event_type];
        const tone =
          event.outcome === "ERROR" || event.steps.some(step => step.status === "error")
            ? "error"
            : event.outcome.includes("SKIP") || event.outcome === "CANCELLED"
              ? "skipped"
              : "ok";
        return (
          <Details
            key={event.trace_id}
            title={
              <span className="memory-event-label">
                <span className="memory-chips">
                  <span className="badge info-blue">{label}</span>
                  <span className={`badge ${tone}`}>
                    {OUTCOME_LABELS[event.outcome] ?? (event.outcome || "未记录结果")}
                  </span>
                  <small className="mono muted">
                    {event.total_latency_ms} ms · {time(event.started_at, true)}
                  </small>
                </span>
                {event.input_preview && (
                  <span className="memory-event-preview">{event.input_preview}</span>
                )}
              </span>
            }
          >
            <div className="memory-chips mono muted">
              <small>
                {event.group_id === "0" ? "Bot 全局" : <MemoryGroupLabel id={event.group_id} />} · {event.trace_id}
              </small>
            </div>
            <ul className="memory-rows">
              {event.steps.map((step, index) => (
                <li key={index}>
                  <Details
                    title={
                      <span className="memory-chips">
                        <strong className="mono">{step.stage}</strong>
                        <span className={`badge ${step.status}`}>{STEP_STATUS[step.status]}</span>
                        <small className="mono muted">{step.latency_ms} ms</small>
                      </span>
                    }
                  >
                    <RawJson value={step.detail} />
                  </Details>
                </li>
              ))}
            </ul>
          </Details>
        );
      })}
    </div>
  );
}

function NodeInspector({
  node,
  tree,
  audit,
  auditError,
  onClose,
  onOpen,
}: {
  node: MemoryNode;
  tree: MemoryTree;
  audit?: MemoryTree;
  auditError?: boolean;
  onClose: () => void;
  onOpen: OpenTree;
}) {
  const drawer = useRef<HTMLElement>(null);
  const closeButton = useRef<HTMLButtonElement>(null);
  const evidence = audit?.evidence_messages ?? [];
  const matchedIds = new Set(evidence.flatMap(message => [message.msg_id, message.last_msg_id]));
  const missingIds = node.source_msg_ids.filter(id => !matchedIds.has(id));
  const edges = tree.edges.filter(edge => edge.child_id === node.id || edge.parent_id === node.id);

  useEffect(() => {
    if (window.matchMedia("(max-width: 950px)").matches) {
      drawer.current?.scrollIntoView({ block: "start", behavior: scrollBehavior() });
    }
    closeButton.current?.focus({ preventScroll: true });
  }, [node.id]);

  return (
    <aside
      className="memory-drawer"
      ref={drawer}
      aria-label="节点详情"
      onKeyDown={event => {
        if (event.key === "Escape") onClose();
      }}
    >
      <div className="memory-drawer-heading">
        <div className="memory-chips">
          <span className="badge">{NODE_TYPES[node.node_type]}</span>
          <MemoryStatusBadge status={node.status} />
          {node.has_embedding && (
            <span className="memory-vec-pill mono">Vec {node.embedding_dim}d</span>
          )}
          <small className="mono muted">#{node.id}</small>
        </div>
        <button
          ref={closeButton}
          type="button"
          className="ghost memory-icon-button"
          aria-label="关闭节点详情"
          onClick={onClose}
        >
          <X size={16} />
        </button>
      </div>

      <h3 className="memory-drawer-title">{node.title || `节点 #${node.id}`}</h3>

      <div className="memory-drawer-quote">
        <p className="memory-text">{node.summary_text || "该节点暂无正文摘要。"}</p>
      </div>

      <KeyValues
        entries={[
          [
            "路径 / 预算",
            `${(node.path_cost ?? node.full_path_cost)?.toFixed(2) ?? "—"} / ${tree.budget}${node.visible_under_budget ? "" : " · 已剪枝"}`,
          ],
          ["效用评分", node.utility_score.toFixed(2)],
          ["语义向量", node.has_embedding ? `${node.embedding_dim} 维` : "未向量化"],
          ["创建时间", time(node.created_at, true)],
          ["更新时间", time(node.updated_at, true)],
          ["最近使用", time(node.last_used_at, true)],
          ...(node.superseded_by
            ? ([
                [
                  "已被替换为",
                  <button
                    type="button"
                    className="memory-link"
                    onClick={() => onOpen(tree.scope_type, tree.scope_id, node.superseded_by!)}
                  >
                    节点 #{node.superseded_by}
                    <ArrowUpRight size={13} />
                  </button>,
                ],
              ] as [string, ReactNode][])
            : []),
        ]}
      />

      {node.cue_terms.length > 0 && (
        <div className="memory-detail-line">
          <small>检索线索词（cue_terms）</small>
          <CueTerms terms={node.cue_terms} />
        </div>
      )}

      {node.entity_qqs.length > 0 && (
        <div className="memory-detail-line">
          <small>关联成员（点击直达个人树）</small>
          <div className="memory-chips">
            {node.entity_qqs.map(qq => (
              <button
                key={qq}
                type="button"
                className="memory-link"
                onClick={() => onOpen("user", qq)}
              >
                QQ {qq}
                <ArrowUpRight size={13} />
              </button>
            ))}
          </div>
        </div>
      )}

      {!audit && (
        <small className="muted" role="status">
          {auditError ? "证据与审计读取失败。" : "正在读取原始群聊证据与审计记录…"}
        </small>
      )}

      <Details
        title={
          <span className="memory-chips">
            <MessageSquareQuote size={14} aria-hidden="true" />
            <span>原始群聊证据{evidence.length ? ` · ${evidence.length} 条` : ""}</span>
          </span>
        }
        initialOpen={evidence.length > 0}
      >
        {evidence.length > 0 && (
          <ol className="memory-evidence">
            {evidence.map(message => (
              <li key={message.msg_id}>
                <div className="memory-evidence-head">
                  <strong>
                    {message.sender_alias || "群友"}{" "}
                    <small className="mono muted">({message.sender_qq})</small>
                  </strong>
                  {message.is_bot && <span className="badge accent">Bot</span>}
                  <span className="memory-evidence-time mono muted">
                    #{message.msg_id}
                    {message.last_msg_id !== message.msg_id && `–${message.last_msg_id}`} ·{" "}
                    {time(message.created_at, true)}
                  </span>
                </div>
                <p className="memory-text">{message.content}</p>
              </li>
            ))}
          </ol>
        )}
        {missingIds.length > 0 && (
          <div className="memory-detail-line">
            <small>未载入正文的消息 ID</small>
            <div className="memory-chips">
              {missingIds.map(id => (
                <span key={id} className="memory-tag mono">
                  #{id}
                </span>
              ))}
            </div>
          </div>
        )}
        {node.source_msg_ids.length === 0 && <State>该节点没有绑定的原始消息。</State>}
      </Details>

      <Details title={`L4-b 效用归因 · ${audit?.attributions?.length ?? 0}`}>
        <AttributionList records={audit?.attributions ?? []} />
      </Details>

      <Details title={`L4-d Dreaming 变更记录 · ${audit?.dreaming?.length ?? 0} 天`}>
        <DreamingList
          logs={audit?.dreaming ?? []}
          onOpen={onOpen}
          scope={tree.scope_type}
          scopeId={tree.scope_id}
        />
      </Details>

      <Details title="原始节点与边 JSON">
        <RawJson value={{ node, edges }} />
      </Details>
    </aside>
  );
}

function NoteCard({
  note,
  selected,
  onOpen,
}: {
  note: MemoryNote;
  selected: boolean;
  onOpen: OpenTree;
}) {
  return (
    <article className="memory-note" id={`memory-note-${note.id}`} data-selected={selected}>
      <div className="memory-note-head">
        <div className="memory-chips">
          <OriginBadge origin={note.origin} />
          {note.corrected && <span className="badge error">已纠错</span>}
          {note.ttl_seconds != null && (
            <span className="badge warning">剩 {Math.ceil(note.ttl_seconds / 60)}m</span>
          )}
        </div>
        <small className="mono muted">{time(note.created_at, true)}</small>
      </div>
      <p className="memory-text">{note.summary_text}</p>
      <CueTerms terms={note.cue_terms} limit={6} />
      {note.source_node_id && (
        <button
          type="button"
          className="memory-link"
          onClick={() =>
            onOpen(
              note.owner_user_qq ? "user" : "group",
              note.owner_user_qq ?? note.scope_group_id,
              note.source_node_id!,
            )
          }
        >
          定位来源节点 #{note.source_node_id}
          <ArrowUpRight size={13} />
        </button>
      )}
      <Details title="展开原始字段">
        <KeyValues
          entries={[
            ["来源消息 ID", note.source_msg_ids.join(" · ") || "—"],
            ["涉及 QQ", note.entity_qqs.join(" · ") || "—"],
            ["创建", time(note.created_at)],
            ["最近访问", time(note.last_accessed_at)],
            ["到期", time(note.expires_at)],
            ["归档", time(note.consolidated_at)],
          ]}
        />
        <RawJson value={note} />
      </Details>
    </article>
  );
}

function UserCard({ user, onOpen }: { user: MemoryUser; onOpen: OpenTree }) {
  const aliases = [...user.known_aliases].sort((a, b) =>
    b.last_seen_at.localeCompare(a.last_seen_at),
  );
  const impressionText = user.root_impression || user.global_traits_summary;
  return (
    <article className="memory-user">
      <header>
        <span className="memory-user-icon">
          <Users size={16} />
        </span>
        <div className="memory-user-title">
          <h3>{user.primary_alias || "未记录昵称"}</h3>
          <small className="mono muted">QQ {user.user_qq}</small>
        </div>
        <span className="badge ok">{user.user_leaf_count ?? 0} 片活跃叶</span>
      </header>
      <div className="memory-user-impression">
        <small>{user.root_impression ? "个人树 Root 印象" : "跨群印象"}</small>
        <p className="memory-text">{impressionText || "暂无跨群个人印象。"}</p>
      </div>
      <div className="memory-user-actions">
        <button type="button" className="memory-link" onClick={() => onOpen("user", user.user_qq)}>
          打开个人记忆树 <ArrowUpRight size={14} />
        </button>
        {aliases.length > 0 && <small className="muted">{aliases.length} 条改名记录</small>}
      </div>
      <Details title="展开历史昵称与群内印象">
        {aliases.length > 0 && (
          <ol className="memory-aliases">
            {aliases.map(alias => (
              <li key={`${alias.group_id}:${alias.alias}`}>
                <strong>{alias.alias}</strong>{" "}
                <small className="mono muted"><MemoryGroupLabel id={alias.group_id} /></small>
                <small className="muted">
                  {time(alias.first_seen_at, true)} 至 {time(alias.last_seen_at, true)}
                </small>
              </li>
            ))}
          </ol>
        )}
        {user.impressions?.map(impression => (
          <div className="memory-group-impression" key={impression.group_id}>
            <small className="mono muted">
              <MemoryGroupLabel id={impression.group_id} /> · {impression.nickname}
            </small>
            <p className="memory-text">{impression.impression_summary}</p>
          </div>
        ))}
        <Details title="人物原始 JSON">
          <RawJson value={user} />
        </Details>
      </Details>
    </article>
  );
}

function SearchResults({
  results,
  onClear,
  onOpen,
  onNote,
}: {
  results: MemorySearch;
  onClear: () => void;
  onOpen: OpenTree;
  onNote: (note: MemoryNote) => void;
}) {
  return (
    <section className="memory-search-results" aria-label="搜索结果">
      <div className="memory-section-heading">
        <h2>搜索结果</h2>
        <button type="button" className="ghost" onClick={onClear}>
          <X size={14} /> 清除结果
        </button>
      </div>
      <div className="memory-search-columns">
        <div>
          <h3>
            用户印象 <span className="badge">{results.users.length}</span>
          </h3>
          {results.users.length === 0 && <small className="muted">暂无匹配</small>}
          {results.users.map(user => (
            <button
              key={user.user_qq}
              type="button"
              className="memory-result"
              onClick={() => onOpen("user", user.user_qq)}
            >
              <span>
                <strong>{user.primary_alias || "QQ"}</strong>{" "}
                <small className="mono muted">{user.user_qq}</small>
                {(user.root_impression || user.global_traits_summary) && (
                  <small className="memory-result-preview">
                    {user.root_impression || user.global_traits_summary}
                  </small>
                )}
              </span>
              <ArrowUpRight size={14} />
            </button>
          ))}
        </div>
        <div>
          <h3>
            树节点 <span className="badge">{results.nodes.length}</span>
          </h3>
          {results.nodes.length === 0 && <small className="muted">暂无匹配</small>}
          {results.nodes.map(node => (
            <button
              key={node.id}
              type="button"
              className="memory-result"
              onClick={() =>
                onOpen(
                  node.scope_type,
                  (node.scope_type === "group" ? node.scope_group_id : node.owner_user_qq)!,
                  node.id,
                )
              }
            >
              <span>
                <strong>{node.title}</strong>{" "}
                <small className="muted">{MEMORY_STATUS[node.status]}</small>
                {node.summary_text && (
                  <small className="memory-result-preview">{node.summary_text}</small>
                )}
              </span>
              <ArrowUpRight size={14} />
            </button>
          ))}
        </div>
        <div>
          <h3>
            M1 条目 <span className="badge">{results.scratchpad.length}</span>
          </h3>
          {results.scratchpad.length === 0 && <small className="muted">暂无匹配</small>}
          {results.scratchpad.map(note => (
            <button
              key={note.id}
              type="button"
              className="memory-result"
              onClick={() => onNote(note)}
            >
              <span>
                <strong className="memory-result-preview">{note.summary_text}</strong>
                <small className="muted">
                  {ORIGINS[note.origin]} · <MemoryGroupLabel id={note.scope_group_id} />
                </small>
              </span>
              <ArrowUpRight size={14} />
            </button>
          ))}
        </div>
      </div>
    </section>
  );
}

function scrollBehavior(): ScrollBehavior {
  return window.matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth";
}

function scrollToMemory(id: string) {
  window.requestAnimationFrame(() =>
    document.getElementById(id)?.scrollIntoView({ block: "start", behavior: scrollBehavior() }),
  );
}

interface MemoryViewProps {
  api: ApiClient;
  authNonce: number;
  selectedBot: string;
  onSelectBot: (id: string) => void;
  onError: (error: string) => void;
}

export function MemoryView(props: MemoryViewProps) {
  return <MemoryWorkspace key={`${props.selectedBot}:${props.authNonce}`} {...props} />;
}

function MemoryWorkspace({ api, selectedBot, onSelectBot, onError }: MemoryViewProps) {
  const [refresh, setRefresh] = useState(0);
  const [tab, setTab] = useState<MemoryTab>("tree");
  const [scope, setScope] = useState<MemoryScope>("group");
  const [groupId, setGroupId] = useState<string | null>(null);
  const [userQQ, setUserQQ] = useState("");
  const [personQuery, setPersonQuery] = useState("");
  const [manualQQ, setManualQQ] = useState("");
  const [budget, setBudget] = useState<MemoryBudget>(10);
  const [treeStatus, setTreeStatus] = useState<MemoryStatus | "">("");
  const [leafRows, setLeafRows] = useState(true);
  const [nodeId, setNodeId] = useState("");
  const [origin, setOrigin] = useState<MemoryOrigin | "">("");
  const [corrected, setCorrected] = useState(false);
  const [noteId, setNoteId] = useState("");
  const [userFilter, setUserFilter] = useState("");
  const [cursor, setCursor] = useState("");
  const [previousUsers, setPreviousUsers] = useState<MemoryUser[]>([]);
  const [query, setQuery] = useState("");
  const [filterQQ, setFilterQQ] = useState("");
  const [filterStatus, setFilterStatus] = useState<MemoryStatus | "">("");
  const [filterGroup, setFilterGroup] = useState(false);
  const [search, setSearch] = useState<{ params: string; revision: number } | null>(null);
  const personPicker = useRef<HTMLDetailsElement>(null);

  const readStatus = useCallback((signal: AbortSignal) => api.getStatus(signal, true), [api]);
  const status = useMemoryRequest<StatusPayload>(readStatus, 0, onError);
  const refreshedStatus = useMemoryRequest(refresh ? readStatus : null, refresh, onError);
  const statusData = refreshedStatus.data ?? status.data;
  const bot = statusData?.bots.find(item => item.bot_id === selectedBot);
  const groupIds = groupIdsForBot(bot);
  const groupNames = groupNamesForStatus(statusData, selectedBot);
  if (bot && !bot.configured_group_ids?.length) {
    for (const id of statusData?.trace_group_ids?.[bot.bot_id] ?? []) {
      if (!groupIds.includes(id)) groupIds.push(id);
    }
  }
  const choices = groupId && !groupIds.includes(groupId) ? [...groupIds, groupId] : groupIds;
  const selectedGroup = groupId ?? choices[0] ?? "";
  const scopeId = scope === "group" ? selectedGroup : userQQ;

  useEffect(() => {
    if (statusData && !bot && statusData.bots[0]) onSelectBot(statusData.bots[0].bot_id);
  }, [bot, onSelectBot, statusData]);

  const readOverview = useCallback(
    (signal: AbortSignal) => api.getMemoryOverview(selectedBot, selectedGroup, signal),
    [api, selectedBot, selectedGroup],
  );
  const readSearch = useCallback(
    (signal: AbortSignal) =>
      api.searchMemory(selectedBot, new URLSearchParams(search?.params), signal),
    [api, selectedBot, search],
  );
  const readTree = useCallback(
    (signal: AbortSignal) =>
      api.getMemoryTree(selectedBot, scope, scopeId, budget, undefined, signal),
    [api, selectedBot, scope, scopeId, budget],
  );
  const readAudit = useCallback(
    (signal: AbortSignal) => api.getMemoryTree(selectedBot, scope, scopeId, budget, nodeId, signal),
    [api, selectedBot, scope, scopeId, budget, nodeId],
  );
  const readNotes = useCallback(
    (signal: AbortSignal) => api.getMemoryScratchpad(selectedBot, selectedGroup, signal),
    [api, selectedBot, selectedGroup],
  );
  const readUsers = useCallback(
    (signal: AbortSignal) => api.getMemoryUsers(selectedBot, "", signal, cursor),
    [api, selectedBot, cursor],
  );
  const readLogs = useCallback(
    (signal: AbortSignal) => api.getDreamingLogs(selectedBot, signal),
    [api, selectedBot],
  );
  const overview = useMemoryRequest(bot ? readOverview : null, refresh, onError);
  const results = useMemoryRequest(bot && search ? readSearch : null, refresh, onError);
  const tree = useMemoryRequest(bot && tab === "tree" && scopeId ? readTree : null, refresh, onError);
  const selectedNode = tree.data?.nodes.find(node => node.id === nodeId);
  const audit = useMemoryRequest(selectedNode ? readAudit : null, refresh, onError);
  const notes = useMemoryRequest(
    bot && tab === "scratchpad" && selectedGroup ? readNotes : null,
    refresh,
    onError,
  );
  const page = useMemoryRequest(bot ? readUsers : null, refresh, onError);
  const logs = useMemoryRequest(bot && tab === "dreaming" ? readLogs : null, refresh, onError);

  const users = [...previousUsers, ...(page.data?.users ?? [])];
  const matches = users.filter(user => matchesPerson(user, personQuery));
  const noteItems = notes.data?.items;

  useEffect(() => {
    if (noteId && noteItems?.some(note => note.id === noteId)) {
      scrollToMemory(`memory-note-${noteId}`);
    }
  }, [noteId, noteItems]);

  function refreshData() {
    setCursor("");
    setPreviousUsers([]);
    setRefresh(value => value + 1);
  }

  function loadMoreUsers() {
    if (!page.data?.next_cursor) return;
    setPreviousUsers(users);
    setCursor(page.data.next_cursor);
  }

  function goTo(next: MemoryTab, section = "memory-workspace") {
    setTab(next);
    scrollToMemory(section);
  }

  function openTree(nextScope: MemoryScope, id: string, node = "") {
    if (nextScope === "user") {
      setUserQQ(id);
      setManualQQ(id);
    } else {
      setGroupId(id);
    }
    setScope(nextScope);
    setTreeStatus("");
    setLeafRows(true);
    setNodeId(node);
    goTo("tree");
    if (personPicker.current) personPicker.current.open = false;
  }

  function closeNode() {
    setNodeId("");
    document.querySelector<HTMLButtonElement>(".memory-node[aria-pressed=true]")?.focus();
  }

  function submitSearch(event: FormEvent) {
    event.preventDefault();
    const params = new URLSearchParams({ q: query.trim() });
    const qq = parseGroupId(filterQQ.trim());
    if (qq) params.set("user_qq", qq);
    if (filterStatus) params.set("status", filterStatus);
    if (filterGroup && selectedGroup) params.set("group_id", selectedGroup);
    setSearch(previous => ({
      params: params.toString(),
      revision: (previous?.revision ?? 0) + 1,
    }));
  }

  function showNote(note: MemoryNote) {
    setGroupId(note.scope_group_id);
    setOrigin("");
    setCorrected(false);
    setNoteId(note.id);
    goTo("scratchpad");
  }

  function switchGroup(id: string) {
    setGroupId(id);
    if (scope === "group") setNodeId("");
    setNoteId("");
    if (search) {
      const params = new URLSearchParams(search.params);
      if (params.has("group_id")) {
        if (id) params.set("group_id", id);
        else params.delete("group_id");
        setSearch({ params: params.toString(), revision: search.revision + 1 });
      }
    }
  }

  const moreUsers = page.data?.next_cursor && (
    <button type="button" onClick={loadMoreUsers}>
      加载更多用户 <ArrowRight size={14} />
    </button>
  );
  const visibleNotes = noteItems?.filter(
    note => (!origin || note.origin === origin) && (!corrected || note.corrected),
  );
  const visibleUsers = users.filter(user => matchesPerson(user, userFilter));
  const overviewData = overview.data;

  return (
    <section className="memory-view">
      <MemoryGroupNames.Provider value={groupNames}>
      <header className="memory-header">
        <h1>记忆观测台</h1>
        <div className="memory-selectors">
          <label>
            <span>Bot</span>
            <select
              value={selectedBot}
              disabled={!statusData?.bots.length}
              onChange={event => onSelectBot(event.target.value)}
            >
              {!bot && <option value="">选择 Bot</option>}
              {statusData?.bots.map((item: BotStatus) => (
                <option key={item.bot_id} value={item.bot_id}>
                  {item.nickname || item.bot_id}
                </option>
              ))}
            </select>
          </label>
          <label>
            <span>群</span>
            <select
              value={selectedGroup}
              onChange={event => switchGroup(event.target.value)}
              disabled={!choices.length}
            >
              <option value="">全部群</option>
              {choices.map(id => (
                <option key={id} value={id}>
                  {formatGroupLabel(id, groupNames)}
                </option>
              ))}
            </select>
          </label>
          <button
            type="button"
            className="memory-icon-button"
            onClick={refreshData}
            aria-label="刷新观测台"
            title="刷新观测台"
          >
            <RefreshCw size={15} />
          </button>
        </div>

        <form className="memory-search" onSubmit={submitSearch} aria-label="检索记忆">
          <div className="memory-search-input">
            <Search size={15} aria-hidden="true" />
            <input
              type="search"
              aria-label="QQ、历史昵称或关键词"
              value={query}
              onChange={event => setQuery(event.target.value)}
              placeholder="搜 QQ / 历史昵称 / 关键词"
              maxLength={256}
            />
          </div>
          <button className="primary" type="submit" disabled={!bot}>
            搜索
          </button>
          <details className="memory-filters">
            <summary title="高级筛选">
              <SlidersHorizontal size={15} />
              <span>筛选</span>
            </summary>
            <div className="memory-filter-popover">
              <label className="field">
                <span>限定 QQ</span>
                <input
                  inputMode="numeric"
                  pattern="[0-9]*"
                  maxLength={19}
                  value={filterQQ}
                  onChange={event => setFilterQQ(event.target.value)}
                />
              </label>
              <label className="field">
                <span>节点状态</span>
                <select
                  value={filterStatus}
                  onChange={event => setFilterStatus(event.target.value as MemoryStatus | "")}
                >
                  <option value="">全部</option>
                  {STATUSES.map(key => (
                    <option key={key} value={key}>
                      {MEMORY_STATUS[key]}
                    </option>
                  ))}
                </select>
              </label>
              <label className="memory-check">
                <input
                  type="checkbox"
                  checked={filterGroup}
                  disabled={!selectedGroup}
                  onChange={event => setFilterGroup(event.target.checked)}
                />
                仅选中群
              </label>
            </div>
          </details>
        </form>
      </header>

      {overviewData ? (
        <Overview
          overview={overviewData}
          groupId={selectedGroup}
          activeTab={tab}
          goTo={goTo}
          onGroupTree={() => openTree("group", selectedGroup)}
        />
      ) : (
        <State>
          {overview.error || status.error
            ? "无法读取记忆总览。"
            : statusData?.bots.length === 0
              ? "当前没有 Bot。"
              : "正在读取记忆总览…"}
        </State>
      )}

      {search &&
        (results.data ? (
          <SearchResults
            results={results.data}
            onClear={() => {
              setSearch(null);
              setQuery("");
            }}
            onOpen={openTree}
            onNote={showNote}
          />
        ) : (
          <div className="memory-section-heading">
            <State>{results.error ? "检索失败。" : "正在检索…"}</State>
            <button type="button" className="ghost" onClick={() => setSearch(null)}>
              清除检索
            </button>
          </div>
        ))}

      {bot && (
        <div id="memory-workspace" className="memory-workspace">
          <nav className="memory-tabs" aria-label="记忆工作区">
            {(Object.keys(TABS) as MemoryTab[]).map(key => {
              const Icon = TABS[key].icon;
              return (
                <button
                  type="button"
                  key={key}
                  aria-pressed={tab === key}
                  onClick={() => setTab(key)}
                >
                  <Icon size={15} aria-hidden="true" />
                  {TABS[key].label}
                </button>
              );
            })}
          </nav>

          {tab === "tree" && (
            <section className="memory-tab-body" aria-label={TABS.tree.label}>
              <div className="memory-tree-toolbar">
                <div className="memory-controls">
                  <div className="memory-segment" role="group" aria-label="树范围">
                    <button
                      type="button"
                      aria-pressed={scope === "group"}
                      onClick={() => {
                        setScope("group");
                        setNodeId("");
                      }}
                    >
                      群记忆树
                    </button>
                    <button
                      type="button"
                      aria-pressed={scope === "user"}
                      onClick={() => {
                        setScope("user");
                        setNodeId("");
                      }}
                    >
                      跨群个人树
                    </button>
                  </div>

                  <div className="memory-segment" role="group" aria-label="路径预算">
                    {([10, 30] as const).map(value => (
                      <button
                        type="button"
                        key={value}
                        aria-pressed={budget === value}
                        onClick={() => setBudget(value)}
                      >
                        {value === 10 ? "常规" : "深度"} <span className="mono">B={value}</span>
                      </button>
                    ))}
                  </div>

                  <div className="memory-pills" role="group" aria-label="节点状态">
                    <button
                      type="button"
                      aria-pressed={!treeStatus}
                      onClick={() => setTreeStatus("")}
                    >
                      全部
                    </button>
                    {STATUSES.map(value => (
                      <button
                        type="button"
                        key={value}
                        aria-pressed={treeStatus === value}
                        onClick={() => setTreeStatus(value)}
                      >
                        {MEMORY_STATUS[value]}
                      </button>
                    ))}
                  </div>

                  <div className="memory-segment memory-toolbar-end" role="group" aria-label="叶子显示">
                    <button
                      type="button"
                      aria-pressed={leafRows}
                      onClick={() => setLeafRows(true)}
                    >
                      展开叶子
                    </button>
                    <button
                      type="button"
                      aria-pressed={!leafRows}
                      onClick={() => setLeafRows(false)}
                    >
                      仅看主题
                    </button>
                  </div>
                </div>

                {scope === "user" && (
                  <div className="memory-controls memory-people-control">
                    <details className="memory-person-picker" ref={personPicker}>
                      <summary>
                        <Users size={14} />
                        {userQQ
                          ? users.find(user => user.user_qq === userQQ)?.primary_alias ||
                            `QQ ${userQQ}`
                          : "选择已知成员"}
                        <ChevronRight size={13} />
                      </summary>
                      <div className="memory-person-popover">
                        <input
                          type="search"
                          placeholder="搜索昵称或 QQ"
                          aria-label="搜索已知用户"
                          value={personQuery}
                          onChange={event => setPersonQuery(event.target.value)}
                        />
                        {matches.map(user => (
                          <button
                            className="memory-result"
                            key={user.user_qq}
                            type="button"
                            onClick={() => openTree("user", user.user_qq)}
                          >
                            <span>
                              {user.primary_alias || "未记录昵称"}{" "}
                              <small className="mono muted">{user.user_qq}</small>
                            </span>
                            <ArrowUpRight size={14} />
                          </button>
                        ))}
                        {matches.length === 0 && (
                          <small className="muted">
                            {page.loading ? "正在读取用户…" : "已加载的用户中没有匹配项。"}
                          </small>
                        )}
                        {moreUsers}
                      </div>
                    </details>
                    <form
                      className="memory-controls"
                      onSubmit={event => {
                        event.preventDefault();
                        const qq = parseGroupId(manualQQ.trim());
                        if (qq) openTree("user", qq);
                      }}
                    >
                      <input
                        aria-label="手动输入用户 QQ"
                        placeholder="或直接输入 QQ"
                        inputMode="numeric"
                        pattern="[0-9]*"
                        maxLength={19}
                        value={manualQQ}
                        onChange={event => setManualQQ(event.target.value)}
                      />
                      <button type="submit" disabled={!parseGroupId(manualQQ.trim())}>
                        打开个人树
                      </button>
                    </form>
                  </div>
                )}
              </div>

              {tree.data ? (
                <>
                  {scope === "group" && <div className="memory-section-heading">
                    <h2>M2 · {formatGroupLabel(scopeId, groupNames, "群")}</h2>
                  </div>}
                  {nodeId && !selectedNode && <State>该节点已不在当前记忆树中。</State>}
                  <div className="memory-layout">
                    <MemoryTreeGraph
                      key={`${scope}:${scopeId}:${leafRows}`}
                      tree={tree.data}
                      status={treeStatus}
                      leafRows={leafRows}
                      selectedId={nodeId}
                      onSelect={setNodeId}
                    />
                    {selectedNode && (
                      <NodeInspector
                        key={selectedNode.id}
                        node={selectedNode}
                        tree={tree.data}
                        audit={audit.data}
                        auditError={audit.error}
                        onOpen={openTree}
                        onClose={closeNode}
                      />
                    )}
                  </div>
                </>
              ) : (
                <State>
                  {!scopeId
                    ? scope === "group"
                      ? "请选择一个群查看群记忆树。"
                      : "请选择已知成员或输入 QQ 查看个人树。"
                    : tree.error
                      ? "记忆树读取失败。"
                      : "正在读取记忆树…"}
                </State>
              )}
            </section>
          )}

          {tab === "scratchpad" && (
            <section className="memory-tab-body" aria-label={TABS.scratchpad.label}>
              {selectedGroup && <div className="memory-section-heading">
                <h2>M1 · {formatGroupLabel(selectedGroup, groupNames, "群")}</h2>
              </div>}
              {overviewData?.m1 && (
                <div className="memory-workbench-capacity">
                  <Capacity
                    label="M1 条目容量"
                    value={overviewData.m1.total_items}
                    max={overviewData.m1.max_items}
                  />
                  <Capacity
                    label="估算 Token 预算"
                    value={overviewData.m1.estimated_tokens}
                    max={overviewData.m1.max_tokens}
                  />
                  <div className="memory-workbench-meta">
                    <span>已纠错 {overviewData.m1.corrected_count}</span>
                    <span>有时限 {overviewData.m1.expiring_count}</span>
                  </div>
                </div>
              )}
              <div className="memory-controls">
                <div className="memory-pills" role="group" aria-label="按来源筛选">
                  <button type="button" aria-pressed={!origin} onClick={() => setOrigin("")}>
                    全部来源
                  </button>
                  {ORIGIN_KEYS.map(key => (
                    <button
                      key={key}
                      type="button"
                      aria-pressed={origin === key}
                      onClick={() => setOrigin(key)}
                    >
                      {ORIGINS[key]} <small className="mono">{overviewData?.m1?.by_origin[key]}</small>
                    </button>
                  ))}
                </div>
                <label className="memory-check">
                  <input
                    type="checkbox"
                    checked={corrected}
                    onChange={event => setCorrected(event.target.checked)}
                  />
                  仅看已纠错
                </label>
              </div>
              {visibleNotes?.length ? (
                <div className="memory-note-grid">
                  {visibleNotes.map(note => (
                    <NoteCard
                      key={note.id}
                      note={note}
                      selected={note.id === noteId}
                      onOpen={openTree}
                    />
                  ))}
                </div>
              ) : (
                <State>
                  {!selectedGroup
                    ? "选择一群查看 M1 工作台。"
                    : notes.error
                      ? "工作台读取失败。"
                      : noteItems
                        ? "当前筛选没有匹配条目。"
                        : "正在读取工作台…"}
                </State>
              )}
              {noteId && noteItems && !noteItems.some(note => note.id === noteId) && (
                <State>这条工作台记录已过期或移除。</State>
              )}
            </section>
          )}

          {tab === "users" && (
            <section className="memory-tab-body" aria-label={TABS.users.label}>
              <div className="memory-controls memory-directory-toolbar">
                <label className="memory-directory-search">
                  <Search size={15} />
                  <input
                    type="search"
                    aria-label="筛选跨群用户"
                    placeholder="筛选 QQ 或历史昵称"
                    value={userFilter}
                    onChange={event => setUserFilter(event.target.value)}
                  />
                </label>
                <span className="muted">
                  显示 {visibleUsers.length} / {users.length} 位已知成员
                </span>
              </div>
              {visibleUsers.length ? (
                <div className="memory-user-grid">
                  {visibleUsers.map(user => (
                    <UserCard key={user.user_qq} user={user} onOpen={openTree} />
                  ))}
                </div>
              ) : (
                <State>
                  {page.loading
                    ? "正在读取用户…"
                    : page.error
                      ? "用户列表读取失败。"
                      : "没有匹配的用户。"}
                </State>
              )}
              {moreUsers}
            </section>
          )}

          {tab === "dreaming" && (
            <div className="memory-tab-body memory-l4">
              <div className="memory-l4-summary-grid">
                <section id="memory-m0" className="memory-subcard" aria-labelledby="memory-m0-title">
                  <div className="memory-section-heading">
                    <h2 id="memory-m0-title">
                      <BookOpen size={16} /> M0 对话底库与抽取水位
                    </h2>
                    {overviewData?.m0 && <small className="muted">
                      {formatGroupLabel(overviewData.m0.group_id, groupNames, "群")}
                    </small>}
                  </div>
                  {overviewData?.m0 ? (
                    <>
                      <KeyValues
                        entries={[
                          [
                            "实时缓冲",
                            `${overviewData.m0.buffer_messages} / ${overviewData.m0.ring_buffer_size}`,
                          ],
                          ["纪元摘要", overviewData.m0.summaries_count],
                          ["抽取水位 ID", overviewData.m0.watermark?.covered_until_msg_id ?? "—"],
                          ["覆盖时间", time(overviewData.m0.watermark?.covered_until_at, true)],
                          ["水位更新", time(overviewData.m0.watermark?.updated_at, true)],
                        ]}
                      />
                      <Details title="M0 原始状态 JSON">
                        <RawJson value={overviewData.m0} />
                      </Details>
                    </>
                  ) : (
                    <State>{selectedGroup ? "暂无 M0 状态。" : "选择一群查看 M0 状态。"}</State>
                  )}
                </section>

                <section className="memory-subcard" aria-label="L4-b 效用归因统计">
                  <div className="memory-section-heading">
                    <h2>
                      <Sparkles size={16} /> L4-b 效用归因总览
                    </h2>
                    <span className="mono muted">
                      共 {overviewData?.l4.attributions.total ?? 0} 条
                    </span>
                  </div>
                  {overviewData && (
                    <>
                      <div className="memory-chips">
                        {VERDICT_KEYS.map(key => (
                          <span className={`badge ${VERDICT_TONES[key]}`} key={key}>
                            {VERDICTS[key]} {overviewData.l4.attributions[key]}
                          </span>
                        ))}
                      </div>
                      <Details title={`近期归因明细 · ${overviewData.l4.attributions.recent.length} 条`}>
                        <AttributionList records={overviewData.l4.attributions.recent} />
                      </Details>
                    </>
                  )}
                </section>
              </div>

              <section id="memory-events" aria-labelledby="memory-events-title">
                <div className="memory-section-heading">
                  <h2 id="memory-events-title">
                    <Activity size={16} /> 近期记忆流水线事件
                  </h2>
                  <small className="muted">
                    {selectedGroup ? `${formatGroupLabel(selectedGroup, groupNames, "群")} · 含 Bot 全局事件` : "全部授权群"}
                  </small>
                </div>
                {overviewData ? (
                  <EventList events={overviewData.l4.recent_events} />
                ) : (
                  <State>{overview.error ? "事件读取失败。" : "正在读取事件…"}</State>
                )}
              </section>

              <section id="memory-dreaming-audit" aria-labelledby="memory-audit-title">
                <div className="memory-section-heading">
                  <h2 id="memory-audit-title">
                    <Moon size={16} /> Dreaming 每日整理审计
                  </h2>
                  <small className="muted">Bot 全局 · 展开可查原始变更 JSON</small>
                </div>
                {logs.data ? (
                  <DreamingList logs={logs.data.logs} onOpen={openTree} />
                ) : (
                  <State>{logs.error ? "审计日志读取失败。" : "正在读取审计日志…"}</State>
                )}
              </section>
            </div>
          )}
        </div>
      )}
      </MemoryGroupNames.Provider>
    </section>
  );
}
