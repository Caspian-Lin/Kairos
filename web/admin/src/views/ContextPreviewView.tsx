import { useCallback, useEffect, useState } from "react";
import { Play } from "lucide-react";
import type { ApiClient } from "../api";
import { ContextInspector } from "../components/ContextInspector";
import type { RequestContext } from "../types";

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
  const [botIds, setBotIds] = useState<string[]>([]);
  const [groupId, setGroupId] = useState("");
  const [result, setResult] = useState<RequestContext | null>(null);
  const [loading, setLoading] = useState(false);

  const runPreview = useCallback(
    async (botId: string, grp: string) => {
      if (!botId) return;
      setLoading(true);
      try {
        const payload: { patch: Record<string, unknown>; group_id?: number } = {
          patch: draftPatch,
        };
        if (grp.trim() && /^[0-9]+$/.test(grp.trim())) {
          payload.group_id = Number(grp.trim());
        }
        const data = await api.previewContext(botId, payload);
        setResult(data);
      } catch (err) {
        onError((err as Error).message || "生成 Context 预览失败。");
      } finally {
        setLoading(false);
      }
    },
    [api, draftPatch, onError]
  );

  useEffect(() => {
    const controller = new AbortController();
    (async () => {
      try {
        const status = await api.getStatus(controller.signal);
        if (controller.signal.aborted) return;
        setBotIds(status.configurable_bots);
        const target =
          selectedBot && status.configurable_bots.includes(selectedBot)
            ? selectedBot
            : status.configurable_bots[0] ?? "";
        if (target && target !== selectedBot) onSelectBot(target);
        if (target) {
          await runPreview(target, groupId);
        }
      } catch (err) {
        if ((err as Error).name !== "AbortError") {
          onError((err as Error).message || "初始化预览失败。");
        }
      }
    })();
    return () => controller.abort();
  }, [api, authNonce, selectedBot, onSelectBot, runPreview, groupId, onError]);

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    void runPreview(selectedBot, groupId);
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
          <select value={selectedBot} onChange={(e) => onSelectBot(e.target.value)}>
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
            placeholder="默认最近活跃群"
            inputMode="numeric"
            pattern="[0-9]*"
          />
        </label>
        <button type="submit" className="primary" disabled={loading || !selectedBot}>
          <Play size={14} />
          {loading ? "拼装中…" : "重新预览"}
        </button>
      </form>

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
        <div className="panel empty-state">点击「重新预览」生成模型请求快照。</div>
      )}
    </section>
  );
}
