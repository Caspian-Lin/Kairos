import { useState } from "react";
import type { ApiClient } from "../api";
import type { ContextOperationResult } from "../types";

interface ContextActionsProps {
  api: ApiClient;
  botId: string;
  groupId: string;
  groupLabel?: string;
  onUpdated: () => void;
}

export function ContextActions({ api, botId, groupId, groupLabel, onUpdated }: ContextActionsProps) {
  const [confirming, setConfirming] = useState(false);
  const [clearHot, setClearHot] = useState(false);
  const [busy, setBusy] = useState<"reset" | "compact" | null>(null);
  const [result, setResult] = useState<ContextOperationResult | null>(null);
  const [error, setError] = useState("");

  const run = async (operation: "reset" | "compact") => {
    setBusy(operation);
    setConfirming(false);
    setResult(null);
    setError("");
    try {
      const response = operation === "reset"
        ? await api.resetContext(botId, groupId, clearHot)
        : await api.compactContext(botId, groupId);
      setResult(response);
      setClearHot(false);
      onUpdated();
    } catch (err) {
      setError((err as Error).message || "上下文操作失败。");
    } finally {
      setBusy(null);
    }
  };

  return (
    <div className="context-actions">
      <div className="actions-row">
        <button type="button" disabled={busy !== null || confirming} onClick={() => void run("compact")}>
          {busy === "compact" ? "正在压缩…" : "手动压缩上下文"}
        </button>
        <button
          type="button"
          disabled={busy !== null}
          aria-expanded={confirming}
          onClick={() => {
            setClearHot(false);
            setConfirming(!confirming);
          }}
        >
          {busy === "reset" ? "正在重置…" : "开全新上下文"}
        </button>
      </div>
      {confirming && (
        <div className="context-confirm" role="group" aria-label="确认重置上下文">
          <p>清空{groupLabel ?? `群 ${groupId}`}的对话和滚动摘要，之后的对话将从新上下文开始。</p>
          <label className="toggle-row">
            <input type="checkbox" checked={clearHot} onChange={(e) => setClearHot(e.target.checked)} />
            同时清除该群热缓存
          </label>
          <div className="actions-row">
            <button type="button" className="danger" onClick={() => void run("reset")}>
              确认重置
            </button>
            <button type="button" onClick={() => setConfirming(false)}>取消</button>
          </div>
        </div>
      )}
      {error && <div className="feedback-line error" role="alert">{error}</div>}
      {result && (
        <div className={`operation-result ${result.status === "succeeded" ? "ok" : ""}`} role="status">
          {result.operation === "reset" ? (
            <>已开启第 {result.context_generation} 代上下文，清空 {result.cleared_messages} 条缓存消息。</>
          ) : (
            <>
              {result.status === "succeeded" ? "压缩完成"
                : result.status === "reset_required" ? "压缩失败，可手动开启新上下文"
                : "已跳过，当前没有可压缩的内容"}
              <div className="mono">
                {result.before_tokens.toLocaleString()} → {result.after_tokens.toLocaleString()} Token
                {" · "}尝试 {result.attempts} 次
              </div>
              {result.summary_preview && <pre className="code-block">{result.summary_preview}</pre>}
            </>
          )}
        </div>
      )}
    </div>
  );
}
