import { useCallback, useEffect, useMemo, useState } from "react";
import { Maximize2, Minimize2, Pause, Play, RefreshCw } from "lucide-react";
import type { ApiClient } from "../api";
import { ContextInspector } from "../components/ContextInspector";
import { PipelineFlowchart } from "../components/PipelineFlowchart";
import { OperationDetails, operationStageName } from "../components/OperationDetails";
import { StageDetailPanel } from "../components/StageDetailPanel";
import type { PipelineStep, PipelineTrace, StatusPayload } from "../types";
import { EVENT_LABELS, OUTCOME_LABELS, exactGroupId, formatMs, formatTime, groupIdsForBot } from "../utils";

interface TracesViewProps {
  api: ApiClient;
  authNonce: number;
  initialBotFilter?: string;
  initialTraceId?: string;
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
  "COMPACTED",
  "COMPACTION_SKIPPED",
  "BACKGROUND_COMPLETED",
  "BACKGROUND_SKIPPED",
  "CONTEXT_RESET",
];

function pickDefaultStage(trace: PipelineTrace): string {
  const errorStep = trace.steps.find((s) => s.status === "error");
  if (errorStep) return errorStep.stage;
  const filteredStep = trace.steps.find((s) => s.status === "filtered");
  if (filteredStep) return filteredStep.stage;
  for (let i = trace.steps.length - 1; i >= 0; i--) {
    if (trace.steps[i].status !== "skipped" && trace.steps[i].stage !== "archive") return trace.steps[i].stage;
  }
  return trace.steps[0]?.stage ?? "L0_ingest";
}

export function TracesView({
  api,
  authNonce,
  initialBotFilter = "",
  initialTraceId = "",
  onError,
  onCountChange,
}: TracesViewProps) {
  const [botFilter, setBotFilter] = useState(initialBotFilter);
  const [groupFilter, setGroupFilter] = useState("");
  const [outcomeFilter, setOutcomeFilter] = useState("");
  const [eventFilter, setEventFilter] = useState("");
  const [focused, setFocused] = useState(false);
  const [searchText, setSearchText] = useState("");
  const [paused, setPaused] = useState(false);
  const [reloadTick, setReloadTick] = useState(0);
  const [status, setStatus] = useState<StatusPayload | null>(null);

  const [items, setItems] = useState<PipelineTrace[]>([]);
  const [pinnedId, setPinnedId] = useState(initialTraceId);
  const [selectedId, setSelectedId] = useState<string | null>(initialTraceId || null);
  const [loadedDetail, setDetail] = useState<PipelineTrace | null>(null);
  const [detailError, setDetailError] = useState("");
  const [loadingDetail, setLoadingDetail] = useState(false);
  const [selectedStage, setSelectedStage] = useState<string>("L0_ingest");
  const detail = loadedDetail?.trace_id === selectedId ? loadedDetail : null;

  useEffect(() => {
    if (initialBotFilter) setBotFilter(initialBotFilter);
  }, [initialBotFilter]);

  useEffect(() => {
    const controller = new AbortController();
    void api.getStatus(controller.signal).then((data) => {
      if (!controller.signal.aborted) setStatus(data);
    }).catch((err: Error) => {
      if (!controller.signal.aborted) onError(err.message);
    });
    return () => controller.abort();
  }, [api, authNonce, reloadTick, botFilter, groupFilter, onError]);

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
        setSelectedStage(pickDefaultStage(full));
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
      (EVENT_LABELS[t.event_type ?? "message"] ?? "").includes(q) ||
        t.outcome.toLowerCase().includes(q)
    );
  }, [items, detail, pinnedId, searchText]);

  const activeStep: PipelineStep | null = useMemo(() => {
    if (!detail) return null;
    return (
      detail.steps.find((s) => s.stage === selectedStage) ??
      detail.steps[0] ??
      null
    );
  }, [detail, selectedStage]);

  const clearSelection = () => {
    setItems([]);
    setPinnedId("");
    setSelectedId(null);
  };
  const operations = detail?.operations ?? [];
  const stagesWithOperations = [...new Set(operations.map((operation) => operation.stage))];
  const activeOperations = operations.filter((operation) => operation.stage === activeStep?.stage);
  const special = detail?.event_type !== undefined && detail.event_type !== "message";

  return (
    <section>
      <div className="view-header">
        <div>
          <h1>消息决策流水线</h1>
        </div>
        <div className="actions-row">
          <button type="button" onClick={() => setPaused((p) => !p)}>
            {paused ? <Play size={14} /> : <Pause size={14} />}
            {paused ? "恢复实时流" : "暂停实时流"}
          </button>
          <button type="button" onClick={() => setReloadTick((t) => t + 1)}>
            <RefreshCw size={14} />
            刷新
          </button>
          <button type="button" aria-pressed={focused} onClick={() => setFocused((value) => !value)}>
            {focused ? <Minimize2 size={14} /> : <Maximize2 size={14} />}
            {focused ? "显示记录列表" : "专注详情"}
          </button>
        </div>
      </div>

      <div className="filter-bar">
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
            {groupOptions.map((id) => <option key={id} value={id}>{id}</option>)}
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
      </div>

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
                    {item.event_type && item.event_type !== "message"
                      ? EVENT_LABELS[item.event_type] ?? item.event_type : `消息 ${item.msg_id}`}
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
                    {formatTime(item.started_at)} · {exactGroupId(item) ? `群 ${exactGroupId(item)}` : `Bot ${item.bot_id}`} ·{" "}
                    {formatMs(item.total_latency_ms)}
                  </span>
                  <span className="mini-dots" title="各阶段执行状态">
                    {item.steps.map((s) => (
                      <span
                        key={s.stage}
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

        <div className="trace-detail-stack">
          <div className="panel">
            {detail && (
              <>
                <div className="trace-summary-bar">
                  <div>
                    <div style={{ display: "flex", alignItems: "center", gap: "0.5rem", flexWrap: "wrap" }}>
                      <strong className="mono" style={{ fontSize: "1.02rem" }}>
                        {special ? EVENT_LABELS[detail.event_type ?? ""] ?? detail.event_type : `消息 ${detail.msg_id}`}
                      </strong>
                      <span className={`badge ${detail.outcome}`}>{OUTCOME_LABELS[detail.outcome] ?? detail.outcome}</span>
                      <span className="badge mono">总耗时 {formatMs(detail.total_latency_ms)}</span>
                    </div>
                    <div style={{ fontSize: "0.82rem", color: "var(--ink-secondary)", marginTop: 3 }}>
                      Bot <span className="mono">{detail.bot_id}</span>
                      {exactGroupId(detail) && <span className="mono"> · 群 {exactGroupId(detail)}</span>}
                      {detail.sender_alias && <strong> · {detail.sender_alias}</strong>}
                      {special && detail.msg_id && <span className="mono"> · 来源消息 {detail.msg_id}</span>}
                      {" · "}
                      <span className="mono">{formatTime(detail.started_at)}</span>
                    </div>
                  </div>
                </div>

                <div className="trace-input-quote">
                  <span style={{ color: "var(--ink-muted)", fontSize: "0.78rem", marginRight: 6 }}>
                    {special ? "触发事件" : "触发输入"}
                  </span>
                  {detail.input_preview || "（空内容）"}
                </div>

              </>
            )}
            {(detailError || (selectedId && loadingDetail)) && (
              <div className="panel-pad" role="status">{detailError || "正在加载执行详情…"}</div>
            )}
            <PipelineFlowchart
              trace={detail}
              selectedStage={selectedStage}
              onSelectStage={setSelectedStage}
            />
          </div>

          {detail && (
            <>
              {stagesWithOperations.length > 0 && (
                <div className="panel operation-nav">
                  <strong>请求与写入</strong>
                  {stagesWithOperations.map((stage) => (
                    <button key={stage} type="button" aria-pressed={activeStep?.stage === stage}
                      onClick={() => setSelectedStage(stage)}>
                      {operationStageName(stage)}
                    </button>
                  ))}
                </div>
              )}
              {activeStep && <StageDetailPanel step={activeStep} api={api} botId={detail.bot_id} />}
              {activeOperations.length > 0 && (
                <OperationDetails key={activeStep?.stage} operations={activeOperations} mainContext={detail.request_context} />
              )}
              {detail.request_context && !activeOperations.some((operation) => operation.stage === "main_llm") && (
                <ContextInspector context={detail.request_context} title="本轮主模型请求" />
              )}
            </>
          )}
        </div>
      </div>
    </section>
  );
}
