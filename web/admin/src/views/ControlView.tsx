import { useState } from "react";
import { Activity, Power, RefreshCw, SlidersHorizontal } from "lucide-react";
import type { ApiClient } from "../api";
import { ContextActions } from "../components/ContextActions";
import { GroupRuntimeStatus } from "../components/GroupRuntimeStatus";
import type { GateStats } from "../types";
import { useLiveStatus } from "../useLiveStatus";
import { exactGroupId, formatBytes, formatGroupLabel, groupNamesForStatus } from "../utils";

function GateSummary({ stats }: { stats: GateStats }) {
  const total = stats.pass_count + stats.silent_count + stats.react_count;
  if (!total && !stats.veto_count) return null;
  const counts = [
    { label: "放行", count: stats.pass_count },
    { label: "沉默", count: stats.silent_count },
    { label: "转反馈", count: stats.react_count },
  ];
  return (
    <div className="gate-stats">
      {total > 0 && counts.map(({ label, count }) => (
        <div key={label}>{label} {count}</div>
      ))}
      {stats.veto_count > 0 && <div>主模型沉默 {stats.veto_count}</div>}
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
  const [revision, setRevision] = useState(0);
  const status = useLiveStatus(api, authNonce, revision, onError);
  const [reloading, setReloading] = useState(false);
  const [feedback, setFeedback] = useState<{ text: string; tone: "ok" | "error" | "" }>({
    text: "",
    tone: "",
  });

  const refresh = () => setRevision((value) => value + 1);

  const handleReload = async () => {
    setReloading(true);
    setFeedback({ text: "", tone: "" });
    try {
      await api.reloadProfiles();
      refresh();
      setFeedback({ text: "YAML 中的 Bot 预设和模型配置已生效。", tone: "ok" });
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
          <p>查看当前 Bot 的 OneBot 连接、群上下文和运行特性。</p>
        </div>
        <button type="button" onClick={refresh}>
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
              <th>群上下文与合并窗口</th>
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
                  </td>
                  <td>
                    <div className="mono" style={{ fontWeight: 600 }}>
                      {bot.active_sessions} 个活跃群
                    </div>
                    {bot.groups.length > 0 && (
                      <div className="group-controls">
                        {bot.groups.map((g, index) => {
                          const groupId = exactGroupId(g);
                          const groupLabel = groupId ? formatGroupLabel(groupId, groupNamesForStatus({ bots: [bot] }), "群") : undefined;
                          return (
                            <div key={groupId ?? `missing:${index}`} className="group-controls-item">
                              <div className="mono">
                                {groupLabel ?? "群号无法精确读取"}
                              </div>
                              <GroupRuntimeStatus group={g} />
                              {groupId && <ContextActions api={api} botId={bot.bot_id} groupId={groupId} groupLabel={groupLabel} onUpdated={refresh} />}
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
                      <span className="badge mono">{bot.features.prompt_style}</span>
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
