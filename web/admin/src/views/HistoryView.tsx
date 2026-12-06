import { useEffect, useRef, useState } from "react";
import { RefreshCw } from "lucide-react";
import type { ApiClient } from "../api";
import type { BotStatus, HistoryPage } from "../types";
import { formatGroupLabel, groupNamesForStatus } from "../utils";

interface HistoryViewProps {
  api: ApiClient;
  authNonce: number;
  selectedBot: string;
  onSelectBot: (id: string) => void;
}

const dateTime = new Intl.DateTimeFormat("zh-CN", {
  dateStyle: "short", timeStyle: "medium", hour12: false,
});

export function HistoryView({ api, authNonce, selectedBot, onSelectBot }: HistoryViewProps) {
  const [bots, setBots] = useState<BotStatus[]>([]);
  const [groups, setGroups] = useState<{
    botId: string; ids: string[]; names: Record<string, string>;
  } | null>(null);
  const [selectedGroup, setSelectedGroup] = useState("");
  const [page, setPage] = useState<HistoryPage | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [refresh, setRefresh] = useState(0);
  const request = useRef<AbortController | null>(null);
  const botId = bots.some((bot) => bot.bot_id === selectedBot) ? selectedBot : bots[0]?.bot_id ?? "";
  const groupIds = groups?.botId === botId ? groups.ids : [];
  const groupId = groupIds.includes(selectedGroup) ? selectedGroup : groupIds[0] ?? "";
  const groupNames = {
    ...groupNamesForStatus({ bots }, botId),
    ...(groups?.botId === botId ? groups.names : {}),
  };

  useEffect(() => {
    const controller = new AbortController();
    void api.getStatus(controller.signal).then((status) => {
      if (!controller.signal.aborted) setBots(status.bots);
    }).catch((err: Error) => {
      if (!controller.signal.aborted) setError(err.message);
    });
    return () => controller.abort();
  }, [api, authNonce, refresh]);

  useEffect(() => {
    if (!botId) return;
    const controller = new AbortController();
    setGroups(null);
    setError("");
    void api.getHistoryGroups(botId, controller.signal).then((result) => {
      if (!controller.signal.aborted) {
        const names: Record<string, string> = {};
        for (const group of result.groups ?? []) {
          if (group.group_name) names[group.group_id] = group.group_name;
        }
        setGroups({ botId, ids: result.group_ids, names });
      }
    }).catch((err: Error) => {
      if (!controller.signal.aborted) setError(err.message);
    });
    return () => controller.abort();
  }, [api, authNonce, botId, refresh]);

  useEffect(() => {
    setPage(null);
    if (!botId || !groupId) {
      setLoading(false);
      return;
    }
    const controller = new AbortController();
    request.current = controller;
    setLoading(true);
    setError("");
    void api.getGroupHistory(botId, groupId, null, controller.signal).then((result) => {
      if (!controller.signal.aborted) setPage(result);
    }).catch((err: Error) => {
      if (!controller.signal.aborted) setError(err.message);
    }).finally(() => {
      if (!controller.signal.aborted) setLoading(false);
    });
    return () => request.current?.abort();
  }, [api, authNonce, botId, groupId, refresh]);

  async function loadOlder() {
    if (!page?.next_before || loading) return;
    const controller = new AbortController();
    request.current?.abort();
    request.current = controller;
    setLoading(true);
    setError("");
    try {
      const result = await api.getGroupHistory(botId, groupId, page.next_before, controller.signal);
      if (!controller.signal.aborted) {
        setPage((current) => ({
          messages: [...(current?.messages ?? []), ...result.messages],
          next_before: result.next_before,
        }));
      }
    } catch (err) {
      if (!controller.signal.aborted) setError((err as Error).message);
    } finally {
      if (!controller.signal.aborted) setLoading(false);
    }
  }

  return (
    <section>
      <div className="view-header">
        <h1>群消息历史</h1>
        <button type="button" onClick={() => setRefresh((value) => value + 1)}>
          <RefreshCw size={14} /> 刷新
        </button>
      </div>
      <div className="filter-bar">
        <label className="field">
          <span>Bot</span>
          <select value={botId} onChange={(event) => {
            setSelectedGroup("");
            onSelectBot(event.target.value);
          }}>
            {bots.map((bot) => <option key={bot.bot_id} value={bot.bot_id}>{bot.nickname} · {bot.bot_id}</option>)}
          </select>
        </label>
        <label className="field">
          <span>群号</span>
          <select value={groupId} disabled={!groupIds.length} onChange={(event) => setSelectedGroup(event.target.value)}>
            {!groupIds.length && <option value="">无可用群聊</option>}
            {groupIds.map((id) => <option key={id} value={id}>{formatGroupLabel(id, groupNames)}</option>)}
          </select>
        </label>
      </div>
      {error && <div className="note error" role="alert">{error}</div>}
      <div className="panel history-panel" aria-label="PostgreSQL 群消息">
        <div className="panel-header">
          <div className="panel-title">PostgreSQL 消息{groupId && ` · ${formatGroupLabel(groupId, groupNames, "群")}`}</div>
          <span>最近写入的记录在前</span>
        </div>
        {page?.messages.map((message) => (
          <article className="history-row" key={message.id}>
            <div className="history-message-head">
              <strong>{message.sender_alias}</strong>
              {message.is_bot && <span className="badge accent">Bot</span>}
              {message.event_kind === "reaction"
                ? <span className="badge info-blue">表情回执</span>
                : <span className="mono">消息 {message.msg_id}</span>}
              {message.reply_to_msg_id && <span className="mono">引用 {message.reply_to_msg_id}</span>}
              <time className="mono" dateTime={message.created_at}>{dateTime.format(new Date(message.created_at))}</time>
            </div>
            <div className="history-message-body">{message.content || "（空消息）"}</div>
          </article>
        ))}
        {loading && !page && groupId && <div className="empty-state" role="status">正在读取消息…</div>}
        {!loading && !error && groups && !groupId && <div className="empty-state">暂无群聊记录。</div>}
        {!loading && page && !page.messages.length && <div className="empty-state">该群暂无消息。</div>}
        {page?.next_before && (
          <div className="panel-pad">
            <button type="button" onClick={() => void loadOlder()} disabled={loading}>
              {loading ? "正在读取…" : "加载更早的消息"}
            </button>
          </div>
        )}
      </div>
    </section>
  );
}
