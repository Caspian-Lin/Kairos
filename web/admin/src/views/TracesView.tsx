import { useCallback, useEffect, useMemo, useState } from "react";
import { Pause, Play, RefreshCw } from "lucide-react";
import type { ApiClient } from "../api";
import { ContextInspector } from "../components/ContextInspector";
import { PipelineFlowchart } from "../components/PipelineFlowchart";
import { StageDetailPanel } from "../components/StageDetailPanel";
import type { PipelineStep, PipelineTrace } from "../types";
import { OUTCOME_LABELS, formatMs, formatTime } from "../utils";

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
  "MAIN_REACT",
  "GATE_SILENT",
  "VETOED",
  "DROPPED_REPEAT",
  "DROP_STALE",
  "FILTERED",
  "ERROR",
];

function pickDefaultStage(trace: PipelineTrace): string {
  const errorStep = trace.steps.find((s) => s.status === "error");
  if (errorStep) return errorStep.stage;
  const filteredStep = trace.steps.find((s) => s.status === "filtered");
  if (filteredStep) return filteredStep.stage;
  for (let i = trace.steps.length - 1; i >= 0; i--) {
    if (trace.steps[i].status !== "skipped") return trace.steps[i].stage;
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
  const [searchText, setSearchText] = useState("");
  const [paused, setPaused] = useState(false);
  const [reloadTick, setReloadTick] = useState(0);

  const [items, setItems] = useState<PipelineTrace[]>([]);
  const [pinnedId, setPinnedId] = useState(initialTraceId);
  const [selectedId, setSelectedId] = useState<string | null>(initialTraceId || null);
  const [detail, setDetail] = useState<PipelineTrace | null>(null);
  const [detailError, setDetailError] = useState("");
  const [loadingDetail, setLoadingDetail] = useState(false);
  const [selectedStage, setSelectedStage] = useState<string>("L0_ingest");

  useEffect(() => {
    if (initialBotFilter) setBotFilter(initialBotFilter);
  }, [initialBotFilter]);

  const queryParams = useMemo(() => {
    const p = new URLSearchParams({ limit: "60" });
    if (botFilter.trim()) p.set("bot_id", botFilter.trim());
    if (groupFilter.trim() && /^[0-9]+$/.test(groupFilter.trim())) {
      p.set("group_id", groupFilter.trim());
    }
    if (outcomeFilter) p.set("outcome", outcomeFilter);
    return p;
  }, [botFilter, groupFilter, outcomeFilter]);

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

  return (
    <section>
      <div className="view-header">
        <div>
          <h1>消息决策流水线</h1>
          <p>逐条追踪消息从 L0 聚合、两级门控、热记忆与主脑推理到 L3 过期校验的完整决策过程。</p>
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
        </div>
      </div>

      <div className="filter-bar">
        <label className="field">
          <span>Bot ID</span>
          <input
            value={botFilter}
            onChange={(e) => setBotFilter(e.target.value)}
            placeholder="全部 Bot"
            inputMode="numeric"
          />
        </label>
        <label className="field">
          <span>群号</span>
          <input
            value={groupFilter}
            onChange={(e) => setGroupFilter(e.target.value)}
            placeholder="全部群"
            inputMode="numeric"
          />
        </label>
        <label className="field">
          <span>最终结果</span>
          <select value={outcomeFilter} onChange={(e) => setOutcomeFilter(e.target.value)}>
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

      <div className="trace-layout">
        <div className="panel trace-list" aria-label="流水线执行记录">
          {visibleItems.length === 0 ? (
            <div className="empty-state">
              等待消息流水线记录。群里触发消息后，这里会实时展示完整决策链路。
            </div>
          ) : (
            visibleItems.map((item) => (
              <button
                key={item.trace_id}
                type="button"
                className="trace-item"
                aria-pressed={item.trace_id === selectedId}
                onClick={() => {
                  if (item.trace_id !== pinnedId) setPinnedId("");
                  setSelectedId(item.trace_id);
                }}
              >
                <div className="trace-item-head">
                  <span className="trace-item-id mono">
                    m{item.msg_id} · Bot {item.bot_id}
                  </span>
                  <span className={`badge ${item.outcome}`}>
                    {OUTCOME_LABELS[item.outcome] ?? item.outcome}
                  </span>
                </div>
                <div className="trace-item-preview" title={item.input_preview}>
                  <strong>{item.sender_alias}：</strong>
                  {item.input_preview || "（空内容）"}
                </div>
                <div className="trace-item-meta">
                  <span className="mono">
                    {formatTime(item.started_at)} · 群 {item.group_id} ·{" "}
                    {formatMs(item.total_latency_ms)}
                  </span>
                  <span className="mini-dots" title="9 阶段执行状态缩略">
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
        </div>

        <div className="trace-detail-stack">
          {!detail ? (
            <div className="panel empty-state">
              {loadingDetail ? "正在加载该次执行的决策详情…" : detailError || "从左侧选择一条消息记录查看完整决策流程图。"}
            </div>
          ) : (
            <>
              <div className="panel">
                <div className="trace-summary-bar">
                  <div>
                    <div style={{ display: "flex", alignItems: "center", gap: "0.5rem", flexWrap: "wrap" }}>
                      <strong className="mono" style={{ fontSize: "1.02rem" }}>
                        消息 m{detail.msg_id}
                      </strong>
                      <span className={`badge ${detail.outcome}`}>
                        {OUTCOME_LABELS[detail.outcome] ?? detail.outcome} ({detail.outcome})
                      </span>
                      <span className="badge mono">总耗时 {formatMs(detail.total_latency_ms)}</span>
                    </div>
                    <div style={{ fontSize: "0.82rem", color: "var(--ink-secondary)", marginTop: 3 }}>
                      Bot <span className="mono">{detail.bot_id}</span> · 群{" "}
                      <span className="mono">{detail.group_id}</span> · 发言人{" "}
                      <strong>{detail.sender_alias}</strong> ·{" "}
                      <span className="mono">{formatTime(detail.started_at)}</span>
                    </div>
                  </div>
                </div>

                <div className="trace-input-quote">
                  <span style={{ color: "var(--ink-muted)", fontSize: "0.78rem", marginRight: 6 }}>
                    触发输入
                  </span>
                  {detail.input_preview || "（空内容）"}
                </div>

                <PipelineFlowchart
                  trace={detail}
                  selectedStage={selectedStage}
                  onSelectStage={setSelectedStage}
                />
              </div>

              {activeStep && <StageDetailPanel step={activeStep} api={api} botId={detail.bot_id} />}

              {detail.request_context ? (
                <ContextInspector context={detail.request_context} />
              ) : (
                <div className="panel panel-pad" style={{ color: "var(--ink-secondary)", fontSize: "0.86rem" }}>
                  本轮执行在构建主模型 Context 前已分流结束（结果：{OUTCOME_LABELS[detail.outcome] ?? detail.outcome}）。
                </div>
              )}
            </>
          )}
        </div>
      </div>
    </section>
  );
}
