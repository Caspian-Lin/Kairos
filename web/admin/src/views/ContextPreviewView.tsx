import { useEffect, useState } from "react";
import { Play } from "lucide-react";
import type { ApiClient } from "../api";
import { ContextActions } from "../components/ContextActions";
import { ContextInspector } from "../components/ContextInspector";
import type { RequestContext, StatusPayload } from "../types";
import { exactGroupId, parseGroupId } from "../utils";

interface ContextPreviewViewProps {
  api: ApiClient;
  authNonce: number;
  selectedBot: string;
  draftPatch: Record<string, unknown>;
  onSelectBot: (botId: string) => void;
  onError: (msg: string) => void;
}

export function ContextPreviewView({
  api,
  authNonce,
  selectedBot,
  draftPatch,
  onSelectBot,
  onError,
}: ContextPreviewViewProps) {
  const [status, setStatus] = useState<StatusPayload | null>(null);
  const [groupId, setGroupId] = useState("");
  const [result, setResult] = useState<RequestContext | null>(null);
  const [loading, setLoading] = useState(false);
  const [revision, setRevision] = useState(0);
  const botIds = status?.configurable_bots ?? [];
  const bot = status?.bots.find((item) => item.bot_id === selectedBot);
  const requestedGroup = groupId ? parseGroupId(groupId) : undefined;
  const invalidGroup = requestedGroup === null;
  const group = requestedGroup === undefined
    ? bot?.groups[0]
    : requestedGroup
      ? bot?.groups.find((item) => exactGroupId(item) === requestedGroup)
      : undefined;
  const activeGroupId = group && exactGroupId(group);

  useEffect(() => {
    const controller = new AbortController();
    void api.getStatus(controller.signal).then((data) => {
      if (!controller.signal.aborted) setStatus(data);
    }).catch((err: Error) => {
      if (!controller.signal.aborted) onError(err.message);
    });
    return () => controller.abort();
  }, [api, authNonce, revision, onError]);

  useEffect(() => {
    if (status && !status.configurable_bots.includes(selectedBot)) {
      onSelectBot(status.configurable_bots[0] ?? "");
    }
  }, [status, selectedBot, onSelectBot]);

  useEffect(() => {
    setResult(null);
    if (!selectedBot || invalidGroup) {
      setLoading(false);
      return;
    }
    const controller = new AbortController();
    setLoading(true);
    const timer = window.setTimeout(() => {
      void api.previewContext(selectedBot, { patch: draftPatch, group_id_text: requestedGroup ?? undefined }, controller.signal)
        .then((data) => {
          if (!controller.signal.aborted) setResult(data);
        }).catch((err: Error) => {
          if (!controller.signal.aborted) onError(err.message);
        }).finally(() => {
          if (!controller.signal.aborted) setLoading(false);
        });
    }, 150);
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [api, authNonce, selectedBot, draftPatch, requestedGroup, invalidGroup, revision, onError]);

  const refresh = () => setRevision((value) => value + 1);

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    refresh();
  };

  return (
    <section>
      <div className="view-header">
        <div>
          <h1>Context 预览</h1>
          <p>
            使用当前 Bot 的未保存草稿和真实活动群会话拼装最终发往主模型的完整请求。
            {Object.keys(draftPatch).length > 0 ? "（已叠加配置页草稿改动）" : ""}
          </p>
        </div>
      </div>

      <form className="filter-bar" onSubmit={handleSubmit}>
        <label className="field">
          <span>Bot ID</span>
          <select value={selectedBot} onChange={(e) => {
            onSelectBot(e.target.value);
            setGroupId("");
          }}>
            {botIds.map((id) => (
              <option key={id} value={id}>
                Bot {id}
              </option>
            ))}
          </select>
        </label>
        <label className="field">
          <span>群号（可选）</span>
          <input
            value={groupId}
            onChange={(e) => setGroupId(e.target.value)}
            placeholder="默认首个活跃群"
            inputMode="numeric"
            list="active-context-groups"
            pattern="[0-9]*"
          />
          <datalist id="active-context-groups">
            {bot?.groups.flatMap((item) => {
              const id = exactGroupId(item);
              return id ? [<option key={id} value={id} />] : [];
            })}
          </datalist>
        </label>
        <button type="submit" className="primary" disabled={loading || !selectedBot || invalidGroup}>
          <Play size={14} />
          {loading ? "拼装中…" : "重新预览"}
        </button>
      </form>
      {invalidGroup && <div className="feedback-line error" role="alert">请输入有效的群号。</div>}

      {bot && group && (
        <div className="panel panel-pad context-group-status">
          <div className="chips-row" aria-label="活动群上下文状态">
            <strong>{activeGroupId ? `群 ${activeGroupId}` : "群号无法精确读取"}</strong>
            <span className="badge mono">{bot.fsm_state}</span>
            <span>精力 {group.energy}</span>
            <span>{group.buffered_messages} 条缓存消息</span>
            <span>≈ {group.estimated_tokens.toLocaleString()} Token</span>
          </div>
          {activeGroupId && <ContextActions key={`${bot.bot_id}:${activeGroupId}`} api={api} botId={bot.bot_id} groupId={activeGroupId} onUpdated={refresh} />}
        </div>
      )}

      {result ? (
        <ContextInspector
          context={result}
          title={
            result.sample
              ? "预览结果（当前无匹配活动会话，使用示例消息）"
              : "预览结果（使用真实活动会话与草稿）"
          }
        />
      ) : (
        <div className="panel empty-state">{loading ? "正在生成请求快照…" : "点击「重新预览」生成模型请求快照。"}</div>
      )}
    </section>
  );
}
