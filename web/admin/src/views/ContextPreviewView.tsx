import { useEffect, useState } from "react";
import { Play, RefreshCw } from "lucide-react";
import type { ApiClient } from "../api";
import { ContextActions } from "../components/ContextActions";
import { ContextInspector } from "../components/ContextInspector";
import type { RequestContext, StatusPayload } from "../types";
import { exactGroupId, formatGroupLabel, groupIdsForBot, groupNamesForStatus } from "../utils";

interface ContextPreviewViewProps {
  api: ApiClient;
  authNonce: number;
  selectedBot: string;
  onSelectBot: (botId: string) => void;
  onError: (msg: string) => void;
}

export function ContextPreviewView({
  api,
  authNonce,
  selectedBot,
  onSelectBot,
  onError,
}: ContextPreviewViewProps) {
  const [status, setStatus] = useState<StatusPayload | null>(null);
  const [groupId, setGroupId] = useState("");
  const [preview, setPreview] = useState<{
    botId: string;
    groupId: string;
    context: RequestContext;
  } | null>(null);
  const [loading, setLoading] = useState(false);
  const [revision, setRevision] = useState(0);
  const bot = status?.bots.find((item) => item.bot_id === selectedBot);
  const groupIds = groupIdsForBot(bot);
  const groupNames = groupNamesForStatus(status, selectedBot);
  const requestedGroup = groupIds.includes(groupId) ? groupId : groupIds[0] ?? "";
  const activeGroupIds = new Set(bot?.groups.map(exactGroupId));
  const group = bot?.groups.find((item) => exactGroupId(item) === requestedGroup);
  const result = preview?.botId === selectedBot && preview.groupId === requestedGroup
    ? preview.context
    : null;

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
    if (status && !bot) {
      onSelectBot(status.bots[0]?.bot_id ?? "");
    }
  }, [status, bot, onSelectBot]);

  useEffect(() => {
    setPreview(null);
    if (!selectedBot || !requestedGroup) {
      setLoading(false);
      return;
    }
    const controller = new AbortController();
    setLoading(true);
    const timer = window.setTimeout(() => {
      void api.previewContext(selectedBot, { group_id_text: requestedGroup }, controller.signal)
        .then((data) => {
          if (!controller.signal.aborted) {
            setPreview({ botId: selectedBot, groupId: requestedGroup, context: data });
          }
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
  }, [api, authNonce, selectedBot, requestedGroup, revision, onError]);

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
          <p>使用当前生效配置，预览所选群的真实上下文。</p>
        </div>
      </div>

      <form className="filter-bar" onSubmit={handleSubmit}>
        <label className="field">
          <span>Bot ID</span>
          <select value={selectedBot} onChange={(e) => {
            onSelectBot(e.target.value);
            setGroupId("");
          }}>
            {status?.bots.map((item) => (
              <option key={item.bot_id} value={item.bot_id}>
                {item.nickname} · Bot {item.bot_id}
              </option>
            ))}
          </select>
        </label>
        <label className="field">
          <span>群号</span>
          <select
            value={requestedGroup}
            onChange={(e) => setGroupId(e.target.value)}
            disabled={groupIds.length === 0}
          >
            {groupIds.length === 0 && <option value="">暂无可选群</option>}
            {groupIds.map((id) => (
              <option key={id} value={id}>
                {formatGroupLabel(id, groupNames)}{activeGroupIds.has(id) ? "" : " · 暂无会话"}
              </option>
            ))}
          </select>
        </label>
        <button type="submit" className="primary" disabled={loading || !status}>
          {requestedGroup ? <Play size={14} /> : <RefreshCw size={14} />}
          {loading ? "拼装中…" : requestedGroup ? "重新预览" : "刷新群列表"}
        </button>
      </form>

      {bot && group && (
        <div className="panel panel-pad context-group-status">
          <div className="chips-row" aria-label="活动群上下文状态">
            <strong>{formatGroupLabel(requestedGroup, groupNames, "群")}</strong>
            <span>{group.buffered_messages} 条缓存消息</span>
            <span>{result?.total_tokens != null || group.estimated_input_tokens != null ? "主模型输入" : "缓冲"}
              约 {(result?.total_tokens ?? group.estimated_input_tokens ?? group.estimated_tokens).toLocaleString()} tok
            </span>
          </div>
          <ContextActions key={`${bot.bot_id}:${requestedGroup}`} api={api} botId={bot.bot_id}
            groupId={requestedGroup} groupLabel={formatGroupLabel(requestedGroup, groupNames, "群")} onUpdated={refresh} />
        </div>
      )}

      {result ? (
        <>
          {result.zones?.some(zone => zone.zone === "C" && !zone.content) && (
            <div className="note">该群的 M0 目前没有对话。静态提示、摘要与阶段尾注仍可查看。</div>
          )}
          <ContextInspector context={result} label="上下文预览结果" />
        </>
      ) : (
        <div className="panel empty-state" role="status">
          {!status ? "正在读取群列表…" : loading ? "正在生成请求快照…" : requestedGroup
            ? "点击「重新预览」生成请求快照。"
            : "暂无可选群。收到群消息后，点「刷新群列表」。"}
        </div>
      )}
    </section>
  );
}
