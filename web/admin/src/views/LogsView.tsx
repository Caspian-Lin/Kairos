import { useEffect, useMemo, useState } from "react";
import { GitBranch, Pause, Play, Trash2 } from "lucide-react";
import type { ApiClient } from "../api";
import type { LogEntry } from "../types";
import { formatTime, prettyJson } from "../utils";

interface LogsViewProps {
  api: ApiClient;
  authNonce: number;
  onOpenTrace: (traceId: string, botId: string) => void;
  onError: (msg: string) => void;
}

function branchTone(value: string): string {
  if (/ERROR|FAILED/.test(value)) return "error";
  if (/silent|veto|drop|filter|sleeping/i.test(value)) return "filtered";
  if (/pass|send|react/i.test(value)) return "ok";
  return "info-blue";
}

export function LogsView({ api, authNonce, onOpenTrace, onError }: LogsViewProps) {
  const [level, setLevel] = useState("");
  const [botId, setBotId] = useState("");
  const [query, setQuery] = useState("");
  const [paused, setPaused] = useState(false);
  const [logs, setLogs] = useState<LogEntry[]>([]);
  const [decisionsOnly, setDecisionsOnly] = useState(false);
  const visibleLogs = decisionsOnly ? logs.filter((entry) => entry.event === "pipeline_decision") : logs;

  const params = useMemo(() => {
    const p = new URLSearchParams();
    if (level) p.set("level", level);
    if (botId.trim()) p.set("bot_id", botId.trim());
    if (query.trim()) p.set("query", query.trim());
    return p;
  }, [level, botId, query]);

  useEffect(() => {
    if (paused) return;
    const controller = new AbortController();
    const { signal } = controller;
    const timer = window.setTimeout(async () => {
      try {
        const initial = await api.getLogs(params, signal);
        if (signal.aborted) return;
        setLogs(initial);
        await api.streamLogs(params, signal, (entry) => {
          setLogs((prev) => {
            if (prev.some((x) => x.id === entry.id)) return prev;
            return [entry, ...prev].slice(0, 250);
          });
        });
      } catch (err) {
        if ((err as Error).name !== "AbortError") {
          onError((err as Error).message || "获取实时日志失败。");
        }
      }
    }, 150);

    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [api, params, paused, authNonce, onError]);

  return (
    <section>
      <div className="view-header">
        <div>
          <h1>实时日志</h1>
          <p>实时订阅脱敏后的结构化服务事件，排查 OneBot、门控与后台记忆任务状态。</p>
        </div>
        <div className="actions-row">
          <button type="button" onClick={() => setPaused((p) => !p)}>
            {paused ? <Play size={14} /> : <Pause size={14} />}
            {paused ? "继续订阅" : "暂停"}
          </button>
          <button type="button" onClick={() => setLogs([])}>
            <Trash2 size={14} />
            清空视图
          </button>
        </div>
      </div>

      <div className="filter-bar">
        <label className="field">
          <span>级别</span>
          <select value={level} onChange={(e) => setLevel(e.target.value)}>
            <option value="">全部级别</option>
            <option value="debug">debug</option>
            <option value="info">info</option>
            <option value="warning">warning</option>
            <option value="error">error</option>
          </select>
        </label>
        <label className="field">
          <span>Bot ID</span>
          <input
            value={botId}
            onChange={(e) => setBotId(e.target.value)}
            placeholder="全部 Bot"
            inputMode="numeric"
          />
        </label>
        <label className="field field-grow">
          <span>搜索事件或字段</span>
          <input
            type="search"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="输入事件名、群号或关键字…"
          />
        </label>
        <label className="toggle-row log-filter-toggle">
          <input type="checkbox" checked={decisionsOnly} onChange={(e) => setDecisionsOnly(e.target.checked)} />
          仅看决策日志
        </label>
      </div>

      <div className="panel table-wrap">
        <table>
          <thead>
            <tr>
              <th>时间</th>
              <th>级别</th>
              <th>事件</th>
              <th>结构化字段</th>
            </tr>
          </thead>
          <tbody>
            {visibleLogs.length === 0 ? (
              <tr>
                <td colSpan={4}>
                  <div className="empty-state">{decisionsOnly ? "当前没有决策日志。" : "等待日志事件。"}</div>
                </td>
              </tr>
            ) : (
              visibleLogs.map((entry) => (
                <tr key={entry.id}>
                  <td className="mono" style={{ whiteSpace: "nowrap" }}>
                    {formatTime(entry.timestamp)}
                  </td>
                  <td>
                    <span className={`badge ${entry.level}`}>{entry.level}</span>
                  </td>
                  <td className="mono" style={{ fontWeight: 550 }}>
                    {entry.event}
                  </td>
                  <td>
                    {entry.event === "pipeline_decision" ? (
                      <DecisionLog entry={entry} onOpenTrace={onOpenTrace} />
                    ) : Object.keys(entry.fields).length > 0 ? (
                      <pre className="code-block" style={{ maxHeight: 160 }}>
                        {prettyJson(entry.fields)}
                      </pre>
                    ) : (
                      <span style={{ color: "var(--ink-muted)" }}>—</span>
                    )}
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function DecisionLog({ entry, onOpenTrace }: Pick<LogsViewProps, "onOpenTrace"> & { entry: LogEntry }) {
  const { decision_branch: decisionBranch, trace_id: traceId, bot_id: botId } = entry.fields;
  const path = typeof decisionBranch === "string" ? decisionBranch.split(/\s*(?:->|→)\s*/).filter(Boolean) : [];
  return (
    <div className="decision-log">
      <div className="decision-path" aria-label="决策路径">
        {path.map((part, index) => (
          <span className={`badge mono ${branchTone(part)}`} key={`${index}:${part}`}>{part}</span>
        ))}
      </div>
      <div className="actions-row">
        {typeof traceId === "string" && traceId && (
          <button type="button" onClick={() => onOpenTrace(traceId, typeof botId === "string" ? botId : "")}>
            <GitBranch size={14} />
            查看流程图
          </button>
        )}
      </div>
      <details>
        <summary>结构化字段</summary>
        <pre className="code-block">{prettyJson(entry.fields)}</pre>
      </details>
    </div>
  );
}
