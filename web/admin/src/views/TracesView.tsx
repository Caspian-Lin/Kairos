import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ArrowRight, Maximize2, Minimize2, Pause, Play, RefreshCw } from "lucide-react";
import type { ApiClient } from "../api";
import { ContextInspector } from "../components/ContextInspector";
import { GroupRuntimeStatus } from "../components/GroupRuntimeStatus";
import { PipelineFlowchart } from "../components/PipelineFlowchart";
import { OperationDetails } from "../components/OperationDetails";
import { StageDetailPanel } from "../components/StageDetailPanel";
import { StageTimings } from "../components/StageTimings";
import type { PipelineStep, PipelineTrace } from "../types";
import { useLiveStatus } from "../useLiveStatus";
import {
  EVENT_LABELS, OUTCOME_LABELS, TOOL_LABELS,
  exactGroupId, formatGroupLabel, formatMs, formatTime, groupIdsForBot, groupNamesForStatus, stepKey,
} from "../utils";

interface TracesViewProps {
  api: ApiClient;
  authNonce: number;
  initialBotFilter?: string;
  initialTraceId?: string;
  focused: boolean;
  onFocusChange: (focused: boolean) => void;
  onError: (msg: string) => void;
  onCountChange?: (count: number) => void;
}

const OUTCOME_OPTIONS = [
  "",
  "SEND_DIRECT",
  "SEND_WITH_REPLY",
  "GATE_REACT",
  "GATE_REACT_FAILED",
  "MAIN_REACT",
  "GATE_SILENT",
  "VETOED",
  "DROPPED_REPEAT",
  "DROP_STALE",
  "FILTERED",
  "ERROR",
  "succeeded",
  "failed",
  "expired",
  "DELIVERED",
  "EXPIRED",
  "CANCELLED",
  "COMPACTED",
  "COMPACTION_SKIPPED",
  "BACKGROUND_COMPLETED",
  "BACKGROUND_SKIPPED",
  "CONTEXT_RESET",
];

function pickDefaultStepKey(trace: PipelineTrace): string {
  const errorIdx = trace.steps.findIndex((s) => s.status === "error");
  if (errorIdx >= 0) return stepKey(trace.steps[errorIdx], errorIdx);
  const filteredIdx = trace.steps.findIndex((s) => s.status === "filtered");
  if (filteredIdx >= 0) return stepKey(trace.steps[filteredIdx], filteredIdx);
  const primaryStage = SPECIAL_EVENT_STAGES[trace.event_type ?? ""];
  if (primaryStage) {
    const modelStep = trace.steps.findIndex((step) => step.status !== "skipped" && step.stage === primaryStage);
    if (modelStep >= 0) return stepKey(trace.steps[modelStep], modelStep);
    const llmStages = new Set(trace.operations?.filter((op) => op.kind === "llm").map((op) => op.stage));
    const llmStep = trace.steps.findIndex((step) => step.status !== "skipped" && llmStages.has(step.stage));
    if (llmStep >= 0) return stepKey(trace.steps[llmStep], llmStep);
  }
  for (let i = trace.steps.length - 1; i >= 0; i--) {
    if (trace.steps[i].status !== "skipped" && trace.steps[i].stage !== "archive") {
      return stepKey(trace.steps[i], i);
    }
  }
  return trace.steps[0] ? stepKey(trace.steps[0], 0) : "L0_ingest::0";
}

const SPECIAL_EVENT_STAGES: Record<string, string> = {
  epoch: "epoch_compact",
  l4a: "memory_model",
  l4b: "memory_model",
  l4c: "memory_model",
  l4d: "dreaming_plan",
};

function inferToolName(trace: PipelineTrace): string {
  for (const step of trace.steps) {
    const tool = step.detail?.tool;
    if (typeof tool === "string" && tool) return tool;
  }
  return "";
}

function traceGroupLabel(trace: PipelineTrace, groupNames?: Record<string, string>): string {
  const group = exactGroupId(trace);
  return group ? formatGroupLabel(group, groupNames, "群") : `Bot ${trace.bot_id}`;
}

function traceTitle(trace: PipelineTrace): string {
  if (!trace.event_type || trace.event_type === "message") {
    return `消息 ${trace.msg_id}`;
  }
  const tool = inferToolName(trace);
  const toolLabel = tool ? TOOL_LABELS[tool] ?? tool : "";
  if (trace.event_type === "tool_job") {
    return toolLabel ? `${toolLabel}任务` : EVENT_LABELS.tool_job;
  }
  if (trace.event_type === "tool_callback") {
    return toolLabel ? `${toolLabel}回调` : EVENT_LABELS.tool_callback;
  }
  return EVENT_LABELS[trace.event_type] ?? trace.event_type;
}

interface RelatedNode {
  role: "message" | "tool_job" | "tool_callback";
  label: string;
  traceId: string;
  outcome?: string;
  active: boolean;
}

function buildRelatedChain(detail: PipelineTrace, pool: PipelineTrace[]): RelatedNode[] {
  const byId = new Map<string, PipelineTrace>();
  for (const item of pool) byId.set(item.trace_id, item);
  byId.set(detail.trace_id, detail);

  const findDetailString = (key: string): string => {
    for (const step of detail.steps) {
      const value = step.detail?.[key];
      if (typeof value === "string" && value) return value;
    }
    return "";
  };

  let originTraceId = findDetailString("origin_trace_id");
  let jobId = findDetailString("job_id");
  const submittedJobs: { jobId: string; tool: string }[] = [];

  if (!detail.event_type || detail.event_type === "message") {
    originTraceId = detail.trace_id;
    for (const step of detail.steps) {
      const list = step.detail?.submitted_jobs;
      if (Array.isArray(list)) {
        for (const row of list) {
          if (row && typeof row === "object" && typeof (row as Record<string, unknown>).job_id === "string") {
            const id = String((row as Record<string, unknown>).job_id);
            if (!submittedJobs.some((item) => item.jobId === id)) {
              submittedJobs.push({ jobId: id, tool: String((row as Record<string, unknown>).tool ?? "") });
            }
          }
        }
      }
    }
    if (submittedJobs.length === 0 && detail.msg_id) {
      for (const item of pool) {
        if (
          item.event_type === "tool_job" &&
          item.msg_id === detail.msg_id &&
          exactGroupId(item) === exactGroupId(detail)
        ) {
          const id = item.trace_id.replace(/-job$/, "");
          if (id && !submittedJobs.some((entry) => entry.jobId === id)) {
            submittedJobs.push({ jobId: id, tool: inferToolName(item) });
          }
        }
      }
    }
    if (submittedJobs.length === 0) return [];
    const primary = submittedJobs[0];
    jobId = primary.jobId;
  } else if (detail.event_type === "tool_job" || detail.event_type === "tool_callback") {
    if (!jobId) {
      jobId = detail.trace_id.replace(/-(job|callback)$/, "");
    }
    if (!originTraceId && detail.msg_id) {
      const match = pool.find(
        (item) =>
          (!item.event_type || item.event_type === "message") &&
          item.msg_id === detail.msg_id &&
          exactGroupId(item) === exactGroupId(detail),
      );
      if (match) originTraceId = match.trace_id;
    }
  } else {
    return [];
  }

  const nodes: RelatedNode[] = [];
  if (originTraceId) {
    const msgTrace = byId.get(originTraceId);
    nodes.push({
      role: "message",
      label: `① 触发消息 ${detail.msg_id ? `m${detail.msg_id}` : ""}`.trim(),
      traceId: originTraceId,
      outcome: msgTrace?.outcome,
      active: detail.trace_id === originTraceId,
    });
  }
  if (jobId) {
    const jobTraceId = `${jobId}-job`;
    const jobTrace = byId.get(jobTraceId);
    const tool = inferToolName(jobTrace ?? detail);
    const toolText = tool ? ` (${TOOL_LABELS[tool] ?? tool})` : "";
    nodes.push({
      role: "tool_job",
      label: `② 后台任务${toolText}`,
      traceId: jobTraceId,
      outcome: jobTrace?.outcome,
      active: detail.trace_id === jobTraceId,
    });
    const callbackTraceId = `${jobId}-callback`;
    const cbTrace = byId.get(callbackTraceId);
    if (cbTrace || detail.trace_id === callbackTraceId || jobTrace?.outcome === "succeeded" || jobTrace?.outcome === "failed") {
      nodes.push({
        role: "tool_callback",
        label: "③ 回调发言",
        traceId: callbackTraceId,
        outcome: cbTrace?.outcome,
        active: detail.trace_id === callbackTraceId,
      });
    }
  }
  return nodes;
}

export function TracesView({
  api,
  authNonce,
  initialBotFilter = "",
  initialTraceId = "",
  focused,
  onFocusChange,
  onError,
  onCountChange,
}: TracesViewProps) {
  const [botFilter, setBotFilter] = useState(initialBotFilter);
  const [groupFilter, setGroupFilter] = useState("");
  const [outcomeFilter, setOutcomeFilter] = useState("");
  const [eventFilter, setEventFilter] = useState("");
  const [searchText, setSearchText] = useState("");
  const [paused, setPaused] = useState(false);
  const [reloadTick, setReloadTick] = useState(0);
  const status = useLiveStatus(api, authNonce, reloadTick, onError);
  const namesByBot = useMemo(() => new Map(
    status?.bots.map((bot) => [bot.bot_id, groupNamesForStatus({ bots: [bot] })]),
  ), [status]);

  const [items, setItems] = useState<PipelineTrace[]>([]);
  const [pinnedId, setPinnedId] = useState(initialTraceId);
  const [selectedId, setSelectedId] = useState<string | null>(initialTraceId || null);
  const [loadedDetail, setDetail] = useState<PipelineTrace | null>(null);
  const [detailError, setDetailError] = useState("");
  const [loadingDetail, setLoadingDetail] = useState(false);
  const [selectedStepKey, setSelectedStepKey] = useState<string>("L0_ingest::0");
  const focusButton = useRef<HTMLButtonElement>(null);
  const stageDetails = useRef<HTMLElement>(null);
  const detail = loadedDetail?.trace_id === selectedId ? loadedDetail : null;

  useEffect(() => {
    if (initialBotFilter) setBotFilter(initialBotFilter);
  }, [initialBotFilter]);

  useEffect(() => {
    if (!focused) return;
    function exitOnEscape(event: KeyboardEvent) {
      if (event.key === "Escape" && !event.defaultPrevented) {
        onFocusChange(false);
        window.requestAnimationFrame(() => focusButton.current?.focus({ preventScroll: true }));
      }
    }
    window.addEventListener("keydown", exitOnEscape);
    return () => window.removeEventListener("keydown", exitOnEscape);
  }, [focused, onFocusChange]);

  useEffect(() => {
    if (focused) window.scrollTo(0, 0);
  }, [focused]);

  useEffect(() => {
    if (stageDetails.current) stageDetails.current.scrollTop = 0;
  }, [detail?.trace_id, selectedStepKey]);

  const [botOptions, groupOptions] = useMemo(() => {
    const bots = new Map<string, string>();
    const groups = new Set<string>();
    const addGroups = (id: string, groupIds: string[]) => {
      if (!bots.has(id)) bots.set(id, `Bot ${id}`);
      if (!botFilter || id === botFilter) groupIds.forEach((groupId) => groups.add(groupId));
    };
    for (const bot of status?.bots ?? []) {
      bots.set(bot.bot_id, `${bot.nickname} · Bot ${bot.bot_id}`);
      addGroups(bot.bot_id, groupIdsForBot(bot));
    }
    for (const [id, groupIds] of Object.entries(status?.trace_group_ids ?? {})) {
      addGroups(id, groupIds);
    }
    for (const item of detail ? [...items, detail] : items) {
      const id = exactGroupId(item);
      addGroups(item.bot_id, id ? [id] : []);
    }
    if (botFilter && !bots.has(botFilter)) bots.set(botFilter, `Bot ${botFilter}`);
    if (groupFilter) groups.add(groupFilter);
    return [bots, [...groups]] as const;
  }, [status, items, detail, botFilter, groupFilter]);

  const queryParams = useMemo(() => {
    const p = new URLSearchParams({ limit: "60" });
    if (botFilter) p.set("bot_id", botFilter);
    if (groupFilter) p.set("group_id", groupFilter);
    if (outcomeFilter) p.set("outcome", outcomeFilter);
    if (eventFilter) p.set("event_type", eventFilter);
    return p;
  }, [botFilter, groupFilter, outcomeFilter, eventFilter]);

  const loadDetail = useCallback(
    async (traceId: string, signal?: AbortSignal) => {
      setLoadingDetail(true);
      setDetail(null);
      setDetailError("");
      try {
        const full = await api.getTraceDetail(traceId, signal);
        if (signal?.aborted) return;
        setDetail(full);
        setSelectedStepKey(pickDefaultStepKey(full));
      } catch (err) {
        if ((err as Error).name !== "AbortError") {
          setDetailError("无法读取这条流程图，记录可能已移出缓存。");
        }
      } finally {
        if (!signal?.aborted) setLoadingDetail(false);
      }
    },
    [api]
  );

  const openRelatedTrace = useCallback((traceId: string) => {
    if (!traceId) return;
    setPinnedId(traceId);
    setSelectedId(traceId);
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;

    (async () => {
      try {
        const list = await api.getTraces(queryParams, signal);
        if (signal.aborted) return;
        setItems(list);
        setSelectedId((prev) =>
          prev && (prev === pinnedId || list.some((t) => t.trace_id === prev)) ? prev : list[0]?.trace_id ?? null
        );
        if (!paused) {
          await api.streamTraces(queryParams, signal, (incoming) => {
            setItems((prev) => [
                incoming,
                ...prev.filter((item) => item.trace_id !== incoming.trace_id),
            ].slice(0, 60));
            setSelectedId((prev) => prev ?? incoming.trace_id);
          });
        }
      } catch (err) {
        if ((err as Error).name !== "AbortError") {
          onError((err as Error).message || "获取流水线列表失败。");
        }
      }
    })();

    return () => controller.abort();
  }, [api, queryParams, paused, reloadTick, authNonce, onError, pinnedId]);

  useEffect(() => {
    onCountChange?.(items.length);
  }, [items.length, onCountChange]);

  useEffect(() => {
    if (!selectedId) {
      setDetail(null);
      setDetailError("");
      setLoadingDetail(false);
      return;
    }
    const controller = new AbortController();
    void loadDetail(selectedId, controller.signal);
    return () => controller.abort();
  }, [selectedId, loadDetail, authNonce]);

  const visibleItems = useMemo(() => {
    const entries = detail && detail.trace_id === pinnedId && !items.some((item) => item.trace_id === pinnedId)
      ? [detail, ...items]
      : items;
    const q = searchText.trim().toLowerCase();
    if (!q) return entries;
    return entries.filter(
      (t) =>
        t.input_preview.toLowerCase().includes(q) ||
        t.sender_alias.toLowerCase().includes(q) ||
        t.msg_id.toLowerCase().includes(q) ||
        traceTitle(t).toLowerCase().includes(q) ||
        (EVENT_LABELS[t.event_type ?? "message"] ?? "").includes(q) ||
        t.outcome.toLowerCase().includes(q)
    );
  }, [items, detail, pinnedId, searchText]);

  const activeStep: PipelineStep | null = useMemo(() => {
    if (!detail) return null;
    const matched = detail.steps.find((s, idx) => stepKey(s, idx) === selectedStepKey);
    if (matched) return matched;
    return detail.steps.find((s) => s.stage === selectedStepKey) ?? detail.steps[0] ?? null;
  }, [detail, selectedStepKey]);

  const relatedChain = useMemo(
    () => (detail ? buildRelatedChain(detail, items) : []),
    [detail, items],
  );

  const clearSelection = () => {
    setItems([]);
    setPinnedId("");
    setSelectedId(null);
  };
  const operations = detail?.operations ?? [];
  const activeOperations = operations.filter((operation) => operation.stage === activeStep?.stage);
  const isMainOrCallbackLlm = activeStep?.stage === "main_llm" || activeStep?.stage === "callback_llm";
  const showLegacyMain = isMainOrCallbackLlm && activeStep.status === "ok" &&
    !activeOperations.some((operation) => operation.kind === "llm");
  const special = detail?.event_type !== undefined && detail.event_type !== "message";
  const group = detail ? exactGroupId(detail) : null;
  const groupNames = groupNamesForStatus(status, botFilter);
  const detailGroupNames = detail ? namesByBot.get(detail.bot_id) : undefined;
  const groupStatus = group && status?.bots.find((bot) => bot.bot_id === detail?.bot_id)
    ?.groups.find((item) => exactGroupId(item) === group);

  return (
    <section className="trace-screen" data-focused={focused}>
      <div className={focused ? "trace-focus-toolbar" : "view-header"}>
        <h1>消息决策流水线</h1>
        {focused ? null : (
          <div className="actions-row">
            <button type="button" onClick={() => setPaused((p) => !p)}>
              {paused ? <Play size={14} /> : <Pause size={14} />}
              {paused ? "恢复实时流" : "暂停实时流"}
            </button>
            <button type="button" onClick={() => setReloadTick((t) => t + 1)}>
              <RefreshCw size={14} />
              刷新
            </button>
          </div>
        )}
        <button
          ref={focusButton}
          type="button"
          className={focused ? "trace-exit-focus" : ""}
          aria-pressed={focused}
          onClick={() => {
            onFocusChange(!focused);
            window.requestAnimationFrame(() => focusButton.current?.focus({ preventScroll: true }));
          }}
        >
          {focused ? <Minimize2 size={16} /> : <Maximize2 size={16} />}
          {focused ? "退出专注" : "专注详情"}
          {focused && <kbd>Esc</kbd>}
        </button>
      </div>

      {!focused && <div className="filter-bar" aria-label="流水线筛选">
        <label className="field">
          <span>Bot ID</span>
          <select value={botFilter} onChange={(e) => {
            setBotFilter(e.target.value);
            setGroupFilter("");
            clearSelection();
          }}>
            <option value="">全部 Bot</option>
            {[...botOptions].map(([id, label]) => <option key={id} value={id}>{label}</option>)}
          </select>
        </label>
        <label className="field">
          <span>群号</span>
          <select value={groupFilter} onChange={(e) => {
            setGroupFilter(e.target.value);
            clearSelection();
          }}>
            <option value="">全部群</option>
            {groupOptions.map((id) => <option key={id} value={id}>{formatGroupLabel(id, groupNames)}</option>)}
          </select>
        </label>
        <label className="field">
          <span>事件</span>
          <select aria-label="事件类型" value={eventFilter} onChange={(e) => {
            setEventFilter(e.target.value);
            clearSelection();
          }}>
            <option value="">全部事件</option>
            {Object.entries(EVENT_LABELS).map(([id, label]) => <option key={id} value={id}>{label}</option>)}
          </select>
        </label>
        <label className="field">
          <span>最终结果</span>
          <select value={outcomeFilter} onChange={(e) => {
            setOutcomeFilter(e.target.value);
            clearSelection();
          }}>
            {OUTCOME_OPTIONS.map((opt) => (
              <option key={opt || "all"} value={opt}>
                {opt ? `${OUTCOME_LABELS[opt] ?? opt} (${opt})` : "全部结果"}
              </option>
            ))}
          </select>
        </label>
        <label className="field field-grow">
          <span>关键词筛选</span>
          <input
            type="search"
            value={searchText}
            onChange={(e) => setSearchText(e.target.value)}
            placeholder="搜索消息正文、发言人、消息 ID…"
          />
        </label>
      </div>}

      <div className="trace-layout" data-focused={focused}>
        {!focused && <div className="panel trace-list" aria-label="流水线执行记录">
          {visibleItems.length === 0 ? (
            <div className="empty-state">
              {botFilter || groupFilter || outcomeFilter || eventFilter || searchText
                ? "当前筛选没有匹配记录。"
                : "暂无执行记录。收到群消息后会在此显示。"}
            </div>
          ) : (
            visibleItems.map((item) => (
              <button
                key={item.trace_id}
                type="button"
                className="trace-item"
                data-special={item.event_type !== undefined && item.event_type !== "message"}
                aria-pressed={item.trace_id === selectedId}
                onClick={() => {
                  if (item.trace_id !== pinnedId) setPinnedId("");
                  setSelectedId(item.trace_id);
                }}
              >
                <div className="trace-item-head">
                  <span className="trace-item-id mono">
                    {traceTitle(item)}
                    {(item.event_type === "tool_job" || item.event_type === "tool_callback") && item.msg_id && (
                      <span className="trace-origin-ref"> ← m{item.msg_id}</span>
                    )}
                  </span>
                  <span className={`badge ${item.outcome}`}>
                    {OUTCOME_LABELS[item.outcome] ?? item.outcome}
                  </span>
                </div>
                <div className="trace-item-preview" title={item.input_preview}>
                  {item.sender_alias && <strong>{item.sender_alias}：</strong>}
                  {item.input_preview || "（空内容）"}
                </div>
                <div className="trace-item-meta">
                  <span className="mono">
                    {formatTime(item.started_at)} · {traceGroupLabel(item, namesByBot.get(item.bot_id))} ·{" "}
                    {formatMs(item.total_latency_ms)}
                  </span>
                  <span className="mini-dots" title="各阶段执行状态">
                    {item.steps.map((s, idx) => (
                      <span
                        key={`${s.stage}-${idx}`}
                        className="mini-dot"
                        data-status={s.status}
                        title={`${s.stage}: ${s.status}`}
                      />
                    ))}
                  </span>
                </div>
              </button>
            ))
          )}
        </div>}

        <div className="trace-workspace">
          <div className="trace-flow-column">
            {detail && (
              <section className="panel trace-overview" aria-label="本次执行">
                <div className="trace-overview-title">
                  <h2>{traceTitle(detail)}</h2>
                  <span className={`badge ${detail.outcome}`}>{OUTCOME_LABELS[detail.outcome] ?? detail.outcome}</span>
                  {focused && activeStep && <a className="trace-jump-details" href="#trace-stage-details">阶段详情</a>}
                </div>
                <div className="trace-overview-meta tabular">
                  <span>Bot {detail.bot_id}</span>
                  {group && <span>{formatGroupLabel(group, detailGroupNames, "群")}</span>}
                  {detail.sender_alias && <span>{detail.sender_alias}</span>}
                  {special && detail.msg_id && <span>来源消息 m{detail.msg_id}</span>}
                  <time dateTime={detail.started_at}>{formatTime(detail.started_at)}</time>
                </div>
                {relatedChain.length > 0 && (
                  <nav className="trace-chain" aria-label="关联执行链路">
                    <span className="trace-chain-label">关联链路</span>
                    {relatedChain.map((node, index) => (
                      <span key={node.traceId} className="trace-chain-segment">
                        <button
                          type="button"
                          className={`trace-chain-node ${node.active ? "active" : ""}`}
                          aria-current={node.active ? "step" : undefined}
                          disabled={node.active}
                          onClick={() => openRelatedTrace(node.traceId)}
                        >
                          <span>{node.label}</span>
                          {node.outcome && (
                            <span className={`badge ${node.outcome}`}>
                              {OUTCOME_LABELS[node.outcome] ?? node.outcome}
                            </span>
                          )}
                        </button>
                        {index < relatedChain.length - 1 && (
                          <ArrowRight size={13} className="trace-chain-arrow" aria-hidden="true" />
                        )}
                      </span>
                    ))}
                  </nav>
                )}
                {groupStatus ? <GroupRuntimeStatus group={groupStatus} />
                  : status && group && <div className="group-runtime-status">当前无活跃会话</div>}
                <p className="trace-overview-input">{detail.input_preview || "（空内容）"}</p>
              </section>
            )}
            {(detailError || (selectedId && loadingDetail)) && (
              <div className="panel panel-pad" role="status">{detailError || "正在加载执行详情…"}</div>
            )}
            <PipelineFlowchart
              trace={detail}
              selectedStepKey={selectedStepKey}
              onSelectStep={setSelectedStepKey}
            />
            {detail && (
              <StageTimings
                trace={detail}
                activeStep={activeStep}
                activeOperations={activeOperations}
                selectedStepKey={selectedStepKey}
                onSelectStep={setSelectedStepKey}
              />
            )}
          </div>

          {detail && activeStep && (
            <section ref={stageDetails} className="trace-selection" id="trace-stage-details" aria-label="阶段详情">
              <StageDetailPanel
                key={`detail:${detail.trace_id}:${selectedStepKey}`}
                step={activeStep}
                api={api}
                trace={detail}
                groupNames={detailGroupNames}
                onOpenTrace={openRelatedTrace}
                hasIndividualSends={activeOperations.some((op) => op.kind === "onebot" && op.name === "send_group_msg" && op.group_message !== undefined)}
              >
                {activeOperations.length > 0 && (
                  <OperationDetails
                    operations={activeOperations}
                    step={activeStep}
                    groupNames={detailGroupNames}
                    mainContext={isMainOrCallbackLlm ? detail.request_context : undefined}
                  />
                )}
                {showLegacyMain && detail.request_context && (
                  <ContextInspector
                    context={detail.request_context}
                    label={activeStep.stage === "callback_llm" ? "本轮回调模型请求" : "本轮主模型请求"}
                  />
                )}
              </StageDetailPanel>
            </section>
          )}
        </div>
      </div>
    </section>
  );
}
