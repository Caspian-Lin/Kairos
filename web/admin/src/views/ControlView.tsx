import { useCallback, useEffect, useState } from "react";
import { Activity, Power, RefreshCw, SlidersHorizontal } from "lucide-react";
import type { ApiClient } from "../api";
import { ContextActions } from "../components/ContextActions";
import type { GateStats, StatusPayload } from "../types";
import { exactGroupId, formatBytes } from "../utils";

function GateSummary({ stats }: { stats: GateStats }) {
  const total = stats.pass_count + stats.silent_count + stats.react_count;
  if (!total && !stats.veto_count) return null;
  const counts = [
    { label: "放行", count: stats.pass_count },
    { label: "沉默", count: stats.silent_count },
    { label: "贴表情", count: stats.react_count },
  ];
  return (
    <div className="gate-stats">
      {total > 0 && counts.map(({ label, count }) => (
        <div key={label}>{label} {count} · {Math.round(count * 100 / total)}%</div>
      ))}
      <div>主脑 Veto {stats.veto_count}{stats.pass_count > 0 && ` · 占放行 ${Math.round(stats.veto_count * 100 / stats.pass_count)}%`}</div>
      {stats.fallback_count > 0 && <div>门控兜底 {stats.fallback_count}</div>}
    </div>
  );
}

interface ControlViewProps {
  api: ApiClient;
  authNonce: number;
  onJumpConfig: (botId: string) => void;
  onJumpTraces: (botId: string) => void;
  onError: (msg: string) => void;
}

export function ControlView({
  api,
  authNonce,
  onJumpConfig,
  onJumpTraces,
  onError,
}: ControlViewProps) {
  const [status, setStatus] = useState<StatusPayload | null>(null);
  const [reloading, setReloading] = useState(false);
  const [feedback, setFeedback] = useState<{ text: string; tone: "ok" | "error" | "" }>({
    text: "",
    tone: "",
  });

  const refresh = useCallback(
    async (signal?: AbortSignal) => {
      try {
        const data = await api.getStatus(signal);
        if (!signal?.aborted) setStatus(data);
      } catch (err) {
        if ((err as Error).name !== "AbortError") {
          onError((err as Error).message || "获取服务状态失败。");
        }
      }
    },
    [api, onError]
  );

  useEffect(() => {
    const controller = new AbortController();
    void refresh(controller.signal);
    return () => controller.abort();
  }, [refresh, authNonce]);

  const handleReload = async () => {
    setReloading(true);
    setFeedback({ text: "", tone: "" });
    try {
      await api.reloadProfiles();
      await refresh();
      setFeedback({ text: "磁盘上的 Bot 配置已热重载到运行中实例。", tone: "ok" });
    } catch (err) {
      setFeedback({ text: (err as Error).message || "热重载失败。", tone: "error" });
    } finally {
      setReloading(false);
    }
  };

  const handleRestart = async () => {
    if (!window.confirm("重启整个 Kairos 进程会暂时断开 OneBot 与当前页面。确定继续？")) return;
    try {
      await api.restartProcess();
      setFeedback({ text: "重启请求已提交，服务恢复后点击刷新即可重连。", tone: "ok" });
    } catch (err) {
      setFeedback({ text: (err as Error).message || "重启请求失败。", tone: "error" });
    }
  };

  return (
    <section>
      <div className="view-header">
        <div>
          <h1>运行控制</h1>
          <p>检查多 Bot 实例的 OneBot 连接状态、群精力水位与运行特性，支持热重载与优雅重启。</p>
        </div>
        <button type="button" onClick={() => void refresh()}>
          <RefreshCw size={14} />
          刷新状态
        </button>
      </div>

      <div className="panel table-wrap">
        <table>
          <thead>
            <tr>
              <th>Bot 实例</th>
              <th>OneBot 连接</th>
              <th>活跃群上下文</th>
              <th>启用特性</th>
              <th>快捷操作</th>
            </tr>
          </thead>
          <tbody>
            {!status || status.bots.length === 0 ? (
              <tr>
                <td colSpan={5}>
                  <div className="empty-state">等待服务状态。</div>
                </td>
              </tr>
            ) : (
              status.bots.map((bot) => (
                <tr key={bot.bot_id}>
                  <td>
                    <strong>{bot.nickname}</strong>
                    <div className="mono" style={{ fontSize: "0.78rem", color: "var(--ink-muted)" }}>
                      ID {bot.bot_id} · QQ {bot.self_id}
                    </div>
                  </td>
                  <td>
                    <span className={`badge ${bot.online ? "ok" : "skipped"}`}>
                      {bot.online ? "在线" : "离线"}
                    </span>
                    <div className="gate-stats"><span className={`badge mono ${bot.fsm_state === "SLEEPING" ? "skipped" : "info-blue"}`}>{bot.fsm_state}</span></div>
                  </td>
                  <td>
                    <div className="mono" style={{ fontWeight: 600 }}>
                      {bot.active_sessions} 个活跃群
                    </div>
                    {bot.groups.length > 0 && (
                      <div className="group-controls">
                        {bot.groups.map((g, index) => {
                          const groupId = exactGroupId(g);
                          return (
                            <div key={groupId ?? `missing:${index}`} className="group-controls-item">
                              <div className="mono">
                                {groupId ? `群 ${groupId}` : "群号无法精确读取"} · 精力 {g.energy} · {g.buffered_messages} 条 · ≈ {g.estimated_tokens.toLocaleString()} Token
                              </div>
                              {groupId && <ContextActions api={api} botId={bot.bot_id} groupId={groupId} onUpdated={() => void refresh()} />}
                            </div>
                          );
                        })}
                      </div>
                    )}
                  </td>
                  <td>
                    <div className="chips-row">
                      <span className={`badge ${bot.features.gate ? "ok" : "skipped"}`}>
                        门控 {bot.features.gate ? "开" : "关"}
                      </span>
                      <span className={`badge ${bot.features.compaction ? "ok" : "skipped"}`}>
                        压缩 {bot.features.compaction ? "开" : "关"}
                      </span>
                      <span className={`badge ${bot.features.memory ? "ok" : "skipped"}`}>
                        记忆 {bot.features.memory ? "开" : "关"}
                      </span>
                      <span className="badge mono">{bot.features.prompt_style}</span>
                      {bot.features.tools > 0 && (
                        <span className="badge info-blue mono">工具×{bot.features.tools}</span>
                      )}
                    </div>
                    <GateSummary stats={bot.gate_stats} />
                    {bot.workspace_usage && (
                      <div className="gate-stats">
                        工作区 {formatBytes(bot.workspace_usage.total_bytes)} / {formatBytes(bot.workspace_usage.max_total_bytes)}
                      </div>
                    )}
                  </td>
                  <td>
                    <div className="actions-row">
                      <button type="button" onClick={() => onJumpTraces(bot.bot_id)}>
                        <Activity size={13} />
                        流水线
                      </button>
                      <button type="button" onClick={() => onJumpConfig(bot.bot_id)}>
                        <SlidersHorizontal size={13} />
                        配置
                      </button>
                    </div>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

      <div className="sticky-footer">
        <div className="actions-row">
          <button type="button" className="primary" onClick={handleReload} disabled={reloading}>
            <RefreshCw size={14} />
            {reloading ? "热重载中…" : "热重载 Bot 配置"}
          </button>
          <button type="button" className="danger" onClick={handleRestart}>
            <Power size={14} />
            重启整个 Kairos 进程
          </button>
        </div>
        <div className={`feedback-line ${feedback.tone}`} role="status">
          {feedback.text}
        </div>
      </div>
    </section>
  );
}
