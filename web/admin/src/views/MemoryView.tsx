import { useEffect, useState } from "react";
import type { FormEvent } from "react";
import type { ApiClient } from "../api";
import { MEMORY_STATUS, MemoryTreeGraph } from "../components/MemoryTreeGraph";
import type { DreamingLog, MemoryBudget, MemoryNote, MemoryScope, MemorySearch, MemoryStatus, MemoryTree, MemoryUser, StatusPayload } from "../types";
import { groupIdsForBot } from "../utils";

const ORIGINS = { l4a_fact: "L4-a 事实", m2_recalled: "M2 召回", l4c_assoc: "L4-c 联想", l2_note: "L2 便签" };
const VERDICTS = { pending: "待归因", used_positive: "正向使用", ignored: "未使用", contradicted: "已纠错" };
const TABS = { tree: "记忆树", scratchpad: "M1 工作台", dreaming: "Dreaming 日志" };
type MemoryTab = keyof typeof TABS;

function formatTime(value: string): string {
  return new Date(value).toLocaleString("zh-CN");
}

function DreamingList({ logs }: { logs: DreamingLog[] }) {
  return logs.length === 0
    ? <p className="empty-state">暂无整理记录。</p>
    : <div className="memory-stack">{logs.map(log => (
      <details key={log.id} className="section-box">
        <summary>{log.local_date} · {log.mode === "dry_run" ? "试运行" : "已执行"} · {log.changes.length} 项</summary>
        <ul>{log.changes.map((change, index) => (
          <li key={index}>
            {change.action === "adjust_edge" ? "边权调整" : change.action === "skip_recalled" ? "跳过重复召回" : change.action}
            {change.node_id && ` · 节点 ${change.node_id}`}
            {change.group_id && ` · 群 ${change.group_id}`}
            {change.title && ` · ${change.title}`}
            {change.from_cost !== undefined && ` · ${change.from_cost.toFixed(2)} → ${change.edge_cost?.toFixed(2)}`}
            {change.status && ` · ${MEMORY_STATUS[change.status]}`}
            {change.hot_shortcut && " · 热捷径"}
            {change.count !== undefined && ` · ${change.count} 条`}
          </li>
        ))}</ul>
      </details>
    ))}</div>;
}

function Profile({ user, onOpen }: { user: MemoryUser; onOpen?: () => void }) {
  return <details className="section-box">
    <summary>{user.primary_alias || "QQ"} · {user.user_qq}</summary>
    <div className="section-box-body memory-stack">
      {user.global_traits_summary && <p>{user.global_traits_summary}</p>}
      {user.known_aliases.length > 0 && <ul>{user.known_aliases.map(alias => (
        <li key={`${alias.group_id}:${alias.alias}`}>
          <strong>{alias.alias}</strong> · 群 {alias.group_id}
          <small className="muted"> · {formatTime(alias.first_seen_at)} 至 {formatTime(alias.last_seen_at)}</small>
        </li>
      ))}</ul>}
      {user.impressions?.map(impression => (
        <p key={impression.group_id}>群 {impression.group_id} · {impression.nickname} · {impression.impression_summary}</p>
      ))}
      {onOpen && <button type="button" onClick={onOpen}>查看 QQ {user.user_qq} 的个人树</button>}
    </div>
  </details>;
}

export function MemoryView({ api, authNonce, selectedBot, onSelectBot, onError }: {
  api: ApiClient;
  authNonce: number;
  selectedBot: string;
  onSelectBot: (id: string) => void;
  onError: (error: string) => void;
}) {
  const [status, setStatus] = useState<StatusPayload | null>(null);
  const [tab, setTab] = useState<MemoryTab>("tree");
  const [scope, setScope] = useState<MemoryScope>("group");
  const [groupId, setGroupId] = useState("");
  const [userQQ, setUserQQ] = useState("");
  const [budget, setBudget] = useState<MemoryBudget>(10);
  const [query, setQuery] = useState("");
  const [filterQQ, setFilterQQ] = useState("");
  const [filterGroup, setFilterGroup] = useState(false);
  const [nodeStatus, setNodeStatus] = useState<MemoryStatus | "">("");
  const [search, setSearch] = useState("");
  const [searchResults, setSearchResults] = useState<MemorySearch | null>(null);
  const [tree, setTree] = useState<MemoryTree | null>(null);
  const [notes, setNotes] = useState<MemoryNote[] | null>(null);
  const [logs, setLogs] = useState<DreamingLog[] | null>(null);
  const [profile, setProfile] = useState<MemoryUser | null>(null);
  const [nodeId, setNodeId] = useState("");
  const [audit, setAudit] = useState<Pick<MemoryTree, "attributions" | "dreaming"> | null>(null);
  const [refresh, setRefresh] = useState(0);

  const bot = status?.bots.find(item => item.bot_id === selectedBot);
  const groupIds = groupIdsForBot(bot);
  const choices = groupId && !groupIds.includes(groupId) ? [...groupIds, groupId] : groupIds;
  const selectedGroup = groupId || groupIds[0] || "";
  const scopeId = scope === "group" ? selectedGroup : userQQ;
  const selectedNode = tree?.nodes.find(node => node.id === nodeId);

  useEffect(() => {
    const controller = new AbortController();
    void api.getStatus(controller.signal).then(setStatus).catch((error: Error) => {
      if (!controller.signal.aborted) onError(error.message);
    });
    return () => controller.abort();
  }, [api, authNonce, refresh, onError]);

  useEffect(() => {
    if (status && !bot && status.bots.length) onSelectBot(status.bots[0].bot_id);
  }, [status, bot, onSelectBot]);

  useEffect(() => {
    setSearchResults(null);
    if (!selectedBot || !search) return;
    const controller = new AbortController();
    void api.searchMemory(selectedBot, new URLSearchParams(search), controller.signal)
      .then(items => { if (!controller.signal.aborted) setSearchResults(items); })
      .catch((error: Error) => { if (!controller.signal.aborted) onError(error.message); });
    return () => controller.abort();
  }, [api, selectedBot, search, authNonce, refresh, onError]);

  useEffect(() => {
    setTree(null);
    setNotes(null);
    setLogs(null);
    setProfile(null);
    if (!selectedBot) return;
    const controller = new AbortController();
    const fail = (error: Error) => { if (!controller.signal.aborted) onError(error.message); };
    if (tab === "tree" && scopeId) {
      void api.getMemoryTree(selectedBot, scope, scopeId, budget, undefined, controller.signal)
        .then(data => { if (!controller.signal.aborted) setTree(data); }).catch(fail);
      if (scope === "user") {
        void api.getMemoryUsers(selectedBot, scopeId, controller.signal)
          .then(data => { if (!controller.signal.aborted) setProfile(data.users[0] ?? null); }).catch(fail);
      }
    } else if (tab === "scratchpad" && selectedGroup) {
      void api.getMemoryScratchpad(selectedBot, selectedGroup, controller.signal)
        .then(data => { if (!controller.signal.aborted) setNotes(data.items); }).catch(fail);
    } else if (tab === "dreaming") {
      void api.getDreamingLogs(selectedBot, controller.signal)
        .then(data => { if (!controller.signal.aborted) setLogs(data.logs); }).catch(fail);
    }
    return () => controller.abort();
  }, [api, selectedBot, tab, scope, scopeId, selectedGroup, budget, refresh, authNonce, onError]);

  useEffect(() => {
    setAudit(null);
    if (!selectedNode || !selectedBot || !scopeId || tab !== "tree") return;
    const controller = new AbortController();
    void api.getMemoryTree(selectedBot, scope, scopeId, budget, selectedNode.id, controller.signal)
      .then(data => { if (!controller.signal.aborted) setAudit(data); })
      .catch((error: Error) => { if (!controller.signal.aborted) onError(error.message); });
    return () => controller.abort();
  }, [api, selectedBot, scope, scopeId, budget, selectedNode, tab, authNonce, onError]);

  function submitSearch(event: FormEvent) {
    event.preventDefault();
    const params = new URLSearchParams({ q: query.trim() });
    if (filterQQ.trim()) params.set("user_qq", filterQQ.trim());
    if (nodeStatus) params.set("status", nodeStatus);
    if (filterGroup && selectedGroup) params.set("group_id", selectedGroup);
    setSearch(params.toString());
    setRefresh(value => value + 1);
  }

  function openTree(nextScope: MemoryScope, id: string, node = "") {
    if (nextScope === "user") setUserQQ(id);
    else setGroupId(id);
    setScope(nextScope);
    setNodeId(node);
    setTab("tree");
  }

  function noteRows(items: MemoryNote[]) {
    return items.length === 0 ? <p className="empty-state">暂无工作台条目。</p> : (
      <ul className="memory-results">
        {items.map(note => <li key={note.id} className="panel panel-pad">
          <div className="chips-row">
            <span className="badge ok">{ORIGINS[note.origin]}</span>
            <span className="mono">群 {note.scope_group_id}</span>
            {note.ttl_seconds != null && <small>剩余 {Math.ceil(note.ttl_seconds / 60)} 分钟</small>}
          </div>
          <p>{note.summary_text}</p>
          {note.source_node_id && <button type="button" onClick={() => openTree(
            note.owner_user_qq ? "user" : "group", note.owner_user_qq ?? note.scope_group_id, note.source_node_id ?? ""
          )}>定位来源节点 {note.source_node_id}</button>}
        </li>)}
      </ul>
    );
  }

  return <section>
    <div className="view-header">
      <h1>记忆图谱</h1>
      <button type="button" onClick={() => setRefresh(value => value + 1)}>刷新</button>
    </div>
    <div className="filter-bar">
      <label className="field"><span>Bot</span>
        <select value={selectedBot} onChange={event => {
          setGroupId(""); setUserQQ(""); setNodeId(""); setSearch(""); onSelectBot(event.target.value);
        }}>
          {status?.bots.map(item => <option key={item.bot_id} value={item.bot_id}>{item.nickname} · {item.bot_id}</option>)}
        </select>
      </label>
      <label className="field"><span>群号</span>
        <select value={selectedGroup} disabled={!choices.length} onChange={event => {
          setNodeId(""); setGroupId(event.target.value);
        }}>
          {!choices.length && <option value="">暂无可选群</option>}
          {choices.map(id => <option key={id} value={id}>{id}</option>)}
        </select>
      </label>
    </div>
    <form className="filter-bar" onSubmit={submitSearch} aria-label="检索记忆">
      <label className="field"><span>QQ、历史昵称或关键词</span>
        <input value={query} onChange={event => setQuery(event.target.value)} maxLength={256} />
      </label>
      <label className="field"><span>限定用户 QQ</span>
        <input value={filterQQ} onChange={event => setFilterQQ(event.target.value)} inputMode="numeric" pattern="[0-9]*" />
      </label>
      <label className="field"><span>节点状态</span>
        <select value={nodeStatus} onChange={event => setNodeStatus(event.target.value as MemoryStatus | "")}>
          <option value="">全部</option>
          {Object.entries(MEMORY_STATUS).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
        </select>
      </label>
      <label><input type="checkbox" checked={filterGroup} onChange={event => setFilterGroup(event.target.checked)} disabled={!selectedGroup} /> 仅选中群</label>
      <button className="primary" type="submit" disabled={!selectedBot}>搜索</button>
    </form>
    {searchResults && <div className="panel panel-pad memory-stack memory-search-results">
      <div className="config-heading"><h2>搜索结果</h2><button type="button" onClick={() => setSearch("")}>清除结果</button></div>
      {!searchResults.users.length && !searchResults.nodes.length && !searchResults.scratchpad.length && <p>没有匹配的记忆。</p>}
      {searchResults.users.map(user => <Profile key={user.user_qq} user={user} onOpen={() => openTree("user", user.user_qq)} />)}
      {searchResults.nodes.map(node => <button type="button" className="memory-search-node" key={node.id}
        onClick={() => openTree(node.scope_type, node.scope_type === "group" ? node.scope_group_id ?? "" : node.owner_user_qq ?? "", node.id)}>
        <span>{node.title}</span><span className="badge">{MEMORY_STATUS[node.status]}</span>
      </button>)}
      {searchResults.scratchpad.length > 0 && noteRows(searchResults.scratchpad)}
    </div>}
    <div className="button-group memory-tabs" role="group" aria-label="记忆视图">
      {(Object.entries(TABS) as [MemoryTab, string][]).map(([key, label]) => (
        <button key={key} type="button" className={tab === key ? "primary" : ""} aria-pressed={tab === key} onClick={() => setTab(key)}>{label}</button>
      ))}
    </div>
    {tab === "tree" && <>
      <div className="filter-bar">
        <label className="field"><span>记忆树范围</span>
          <select value={scope} onChange={event => { setNodeId(""); setScope(event.target.value as MemoryScope); }}>
            <option value="group">群记忆树</option><option value="user">跨群用户个人树</option>
          </select>
        </label>
        {scope === "user" && <form className="memory-inline-form" onSubmit={event => {
          event.preventDefault();
          const id = String(new FormData(event.currentTarget).get("user") ?? "").trim();
          if (id) openTree("user", id);
        }}>
          <label className="field"><span>用户 QQ</span>
            <input key={userQQ} name="user" defaultValue={userQQ} required inputMode="numeric" pattern="[0-9]+" />
          </label>
          <button type="submit">打开个人树</button>
        </form>}
        <div className="button-group" role="group" aria-label="召回预算">
          {[10, 30].map(value => <button type="button" key={value} className={value === budget ? "primary" : ""}
            aria-pressed={value === budget} onClick={() => setBudget(value as MemoryBudget)}>{value === 10 ? "常规 B=10" : "深度 B=30"}</button>)}
        </div>
      </div>
      {profile && <Profile user={profile} />}
      {tree ? <div className="memory-layout">
        <MemoryTreeGraph tree={tree} selectedId={nodeId} onSelect={setNodeId} />
        {selectedNode && <aside className="panel panel-pad memory-drawer" aria-label="节点详情">
          <div className="config-heading"><h2>{selectedNode.title}</h2><button type="button" onClick={() => setNodeId("")}>关闭</button></div>
          <p>{selectedNode.summary_text || "该节点没有正文。"}</p>
          {selectedNode.source_msg_ids.length > 0 && <p className="mono">来源消息 {selectedNode.source_msg_ids.join("、")}</p>}
          <h3>L4-b 归因</h3>
          {audit?.attributions?.length ? <ul>{audit.attributions.map(item => (
            <li key={item.id}>{VERDICTS[item.verdict]} · 群 {item.group_id} · m{item.reply_msg_id}{item.reason && ` · ${item.reason}`}</li>
          ))}</ul> : <p>{audit ? "暂无归因记录。" : "正在读取归因…"}</p>}
          <h3>L4-d 调权</h3>
          {audit ? <DreamingList logs={audit.dreaming ?? []} /> : <p>正在读取整理记录…</p>}
        </aside>}
      </div> : <p className="panel empty-state" role="status">{scopeId ? "正在读取记忆树…" : scope === "user" ? "输入 QQ 或从搜索结果打开个人树。" : "选择群聊查看记忆树。"}</p>}
    </>}
    {tab === "scratchpad" && (notes ? noteRows(notes) : <p className="panel empty-state" role="status">{selectedGroup ? "正在读取工作台…" : "选择群聊查看工作台。"}</p>)}
    {tab === "dreaming" && (logs ? <DreamingList logs={logs} /> : <p className="panel empty-state" role="status">正在读取整理记录…</p>)}
  </section>;
}
