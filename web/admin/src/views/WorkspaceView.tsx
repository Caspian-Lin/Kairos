import { useEffect, useState } from "react";
import { RefreshCw } from "lucide-react";
import type { ApiClient } from "../api";
import { WorkspaceImage } from "../components/WorkspaceImage";
import type { BotStatus, WorkspaceCategory, WorkspacePayload } from "../types";
import { formatBytes, formatTime } from "../utils";

const CATEGORY_LABELS: Record<WorkspaceCategory, string> = {
  artworks: "画作",
  stickers: "表情包",
  notes: "笔记",
};
const PAGE_SIZE = 12;

interface WorkspaceViewProps {
  api: ApiClient;
  authNonce: number;
  selectedBot: string;
  onSelectBot: (botId: string) => void;
  onError: (message: string) => void;
}

export function WorkspaceView({ api, authNonce, selectedBot, onSelectBot, onError }: WorkspaceViewProps) {
  const [bots, setBots] = useState<BotStatus[] | null>(null);
  const [workspace, setWorkspace] = useState<WorkspacePayload | null>(null);
  const [category, setCategory] = useState<WorkspaceCategory>("artworks");
  const [page, setPage] = useState(0);
  const [revision, setRevision] = useState(0);
  const [loadedBot, setLoadedBot] = useState("");
  const bot = bots?.find((item) => item.bot_id === selectedBot) ?? bots?.[0];
  const botId = bot?.bot_id;
  const enabled = bot?.features.workspace ?? false;

  useEffect(() => {
    const controller = new AbortController();
    void api.getStatus(controller.signal).then(({ bots }) => {
      if (!controller.signal.aborted) setBots(bots);
    }).catch((err: Error) => {
      if (!controller.signal.aborted) onError(err.message);
    });
    return () => controller.abort();
  }, [api, authNonce, revision, onError]);

  useEffect(() => {
    if (!botId || !enabled) return;
    const controller = new AbortController();
    setPage(0);
    setLoadedBot("");
    setWorkspace(null);
    void api.getWorkspace(botId, controller.signal).then((result) => {
      if (!controller.signal.aborted) setWorkspace(result);
    }).catch((err: Error) => {
      if (!controller.signal.aborted) onError(err.message);
    }).finally(() => {
      if (!controller.signal.aborted) setLoadedBot(botId);
    });
    return () => controller.abort();
  }, [api, authNonce, botId, enabled, revision, onError]);

  const active = workspace && workspace.bot_id === botId && enabled ? workspace : null;
  const files = active?.files.filter((entry) => entry.category === category) ?? [];
  const totalPages = Math.max(1, Math.ceil(files.length / PAGE_SIZE));
  const currentPage = Math.min(page, totalPages - 1);

  return (
    <section>
      <div className="view-header">
        <div>
          <h1>沙箱工作区</h1>
          <p>查看 Bot 的画作、表情包、笔记及磁盘占用。</p>
        </div>
        <button type="button" onClick={() => setRevision((value) => value + 1)}>
          <RefreshCw size={14} />
          刷新工作区
        </button>
      </div>
      <div className="filter-bar">
        <label className="field">
          <span>选择 Bot</span>
          <select value={botId ?? ""} onChange={(e) => onSelectBot(e.target.value)}>
            {bots?.map((item) => <option key={item.bot_id} value={item.bot_id}>{item.nickname} · {item.bot_id}</option>)}
          </select>
        </label>
        {active && (
          <div className="workspace-usage">
            <span>使用量</span>
            <strong>{formatBytes(active.usage.total_bytes)} / {formatBytes(active.usage.max_total_bytes)} · {active.usage.files} / {active.usage.max_files} 个文件</strong>
          </div>
        )}
      </div>
      {!active || !botId ? (
        <div className="panel empty-state">
          {!bots ? "正在读取 Bot 状态…" : !botId ? "当前没有运行中的 Bot。"
            : !enabled ? "该 Bot 未启用工作区。可在 Bot 配置中启用并热重载。"
            : loadedBot === botId ? "工作区读取失败。" : "正在加载工作区…"}
        </div>
      ) : (
        <>
          <div className="actions-row workspace-categories" aria-label="工作区分类">
            {(Object.keys(CATEGORY_LABELS) as WorkspaceCategory[]).map((key) => (
              <button
                key={key}
                type="button"
                className={key === category ? "primary" : undefined}
                aria-pressed={key === category}
                onClick={() => { setCategory(key); setPage(0); }}
              >
                {CATEGORY_LABELS[key]}
              </button>
            ))}
          </div>
          {files.length === 0 ? (
            <div className="panel empty-state">暂无{CATEGORY_LABELS[category]}。</div>
          ) : (
            <ul className={`workspace-files ${category === "notes" ? "as-list" : ""}`}>
              {files.slice(currentPage * PAGE_SIZE, (currentPage + 1) * PAGE_SIZE).map((item) => (
                <li className="panel workspace-file" key={item.rel_path}>
                  {category !== "notes" && (
                    <WorkspaceImage api={api} botId={botId} relPath={item.rel_path} alt={item.caption || item.rel_path} />
                  )}
                  <div className="workspace-file-text">
                    <strong title={item.rel_path}>{item.rel_path.slice(item.rel_path.indexOf("/") + 1)}</strong>
                    <div className="kv-label">{formatBytes(item.size_bytes)} · {formatTime(item.created_at)}{item.shared ? " · 已分享" : ""}</div>
                    {item.caption && <p>{item.caption}</p>}
                    {item.tags.length > 0 && <div className="chips-row">{item.tags.map((tag) => <span className="badge" key={tag}>{tag}</span>)}</div>}
                  </div>
                </li>
              ))}
            </ul>
          )}
          {totalPages > 1 && (
            <div className="actions-row workspace-pagination">
              <button type="button" disabled={currentPage === 0} onClick={() => setPage(currentPage - 1)}>上一页</button>
              <span role="status">{currentPage + 1} / {totalPages} 页</span>
              <button type="button" disabled={currentPage + 1 >= totalPages} onClick={() => setPage(currentPage + 1)}>下一页</button>
            </div>
          )}
        </>
      )}
    </section>
  );
}
