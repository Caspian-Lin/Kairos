import { useCallback, useEffect, useMemo, useState } from "react";
import { Eye, RefreshCw, Save } from "lucide-react";
import type { ApiClient } from "../api";
import type { BotConfigFormValues } from "../types";

export const CONFIG_DEFAULTS: BotConfigFormValues = {
  nickname: "",
  trigger_names: [],
  poke_reply: "QAQ",
  trigger_mode: null,
  prompt_style: "companion",
  persona_prompt: "",
  instruction_reminder: "",
  "reply_split.enabled": false,
  "reply_split.split_paragraphs": true,
  "reply_split.max_bubbles": 3,
  "gate.enabled": false,
  "gate.persona_card": "",
  "gate.energy_max": 100,
  "gate.energy_recover_per_min": 5,
  "gate.energy_cost_reply": 25,
  "gate.energy_cost_react": 5,
  "rate_limit.cooldown_seconds": 3,
  "rate_limit.peer_bot_max_turns": 2,
  "compaction.enabled": false,
  "compaction.input_token_budget": 65536,
  "compaction.trigger_tokens": 65536,
  "compaction.target_summary_tokens": 16384,
  "compaction.max_retries": 3,
  "memory.enabled": false,
  "memory.warm_trigger_messages": 6,
  "memory.max_notes_recalled": 5,
  "schedule.enabled": false,
  "schedule.timezone": "Asia/Shanghai",
  "schedule.sleep_hours": [1, 8],
  "schedule.wake_on_direct_address": true,
  "schedule.browsing_interval_minutes": 45,
  "workspace.enabled": false,
  "workspace.max_files": 500,
  "workspace.max_file_bytes": 5 * 1024 * 1024,
  "workspace.max_total_bytes": 128 * 1024 * 1024,
  "activity.enabled": false,
  "activity.max_daily_shares_per_group": 2,
  "activity.min_share_gap_hours": 4,
  "activity.quiet_window_minutes": [15, 45],
  "activity.min_interest_score": 8.5,
  "activity.default_ttl_hours": 8,
  "image_gen.enabled": false,
  "image_gen.model": "",
  "image_gen.base_url": null,
  "image_gen.cooldown_minutes": 60,
  "image_gen.timeout_seconds": 30,
};

type NumberField = {
  [Key in keyof BotConfigFormValues]: BotConfigFormValues[Key] extends number ? Key : never;
}[keyof BotConfigFormValues];
type ToggleField = {
  [Key in keyof BotConfigFormValues]: BotConfigFormValues[Key] extends boolean ? Key : never;
}[keyof BotConfigFormValues];
type IntervalField = "schedule.sleep_hours" | "activity.quiet_window_minutes";

export function extractFormValues(data: Record<string, unknown>): BotConfigFormValues {
  const getPath = (path: keyof BotConfigFormValues) => {
    const [root, key] = path.split(".");
    if (!key) return data[root];
    const nested = data[root];
    if (nested && typeof nested === "object") {
      return (nested as Record<string, unknown>)[key];
    }
    return undefined;
  };
  const next = { ...CONFIG_DEFAULTS };
  (Object.keys(CONFIG_DEFAULTS) as (keyof BotConfigFormValues)[]).forEach((k) => {
    const v = getPath(k);
    if (v !== undefined && v !== null) {
      if (k === "trigger_names") {
        next.trigger_names = Array.isArray(v)
          ? v.filter((item): item is string => typeof item === "string")
          : [];
      } else if (k === "schedule.sleep_hours" || k === "activity.quiet_window_minutes") {
        if (Array.isArray(v) && v.length === 2 && v.every((item) => typeof item === "number")) {
          next[k] = [v[0], v[1]];
        }
      } else {
        (next as Record<string, unknown>)[k] = v;
      }
    }
  });
  return next;
}

function valuesEqual(a: unknown, b: unknown): boolean {
  if (Array.isArray(a) && Array.isArray(b)) {
    return a.length === b.length && a.every((item, idx) => item === b[idx]);
  }
  return a === b;
}

export function buildConfigPatch(
  current: BotConfigFormValues,
  baseline: BotConfigFormValues
): Record<string, unknown> {
  const patch: Record<string, unknown> = {};
  (Object.keys(CONFIG_DEFAULTS) as (keyof BotConfigFormValues)[]).forEach((path) => {
    if (!valuesEqual(current[path], baseline[path])) {
      const [root, key] = path.split(".");
      if (key) {
        const group = (patch[root] as Record<string, unknown> | undefined) ?? {};
        group[key] = current[path];
        patch[root] = group;
      } else {
        patch[root] = current[path];
      }
    }
  });
  return patch;
}

function parseTriggerNames(raw: string): string[] {
  const seen = new Set<string>();
  const parsed: string[] = [];
  for (const part of raw.split(/[,，]+/)) {
    const trimmed = part.trim();
    const folded = trimmed.toLowerCase();
    if (trimmed && !seen.has(folded)) {
      seen.add(folded);
      parsed.push(trimmed);
    }
  }
  return parsed;
}

interface ConfigViewProps {
  api: ApiClient;
  authNonce: number;
  selectedBot: string;
  onSelectBot: (botId: string) => void;
  onDraftChange: (botId: string, patch: Record<string, unknown>) => void;
  onOpenPreview: () => void;
  onError: (msg: string) => void;
}

export function ConfigView({
  api,
  authNonce,
  selectedBot,
  onSelectBot,
  onDraftChange,
  onOpenPreview,
  onError,
}: ConfigViewProps) {
  const [botIds, setBotIds] = useState<string[]>([]);
  const [baseline, setBaseline] = useState<BotConfigFormValues | null>(null);
  const [form, setForm] = useState<BotConfigFormValues>(CONFIG_DEFAULTS);
  const [triggerNamesText, setTriggerNamesText] = useState("");
  const [saving, setSaving] = useState(false);
  const [reloading, setReloading] = useState(false);
  const [feedback, setFeedback] = useState<{ text: string; tone: "ok" | "error" | "" }>({
    text: "",
    tone: "",
  });

  const loadConfig = useCallback(
    async (id: string, signal?: AbortSignal) => {
      if (!id) {
        setBaseline(null);
        return;
      }
      try {
        const raw = await api.getBotConfig(id, signal);
        if (signal?.aborted) return;
        const parsed = extractFormValues(raw);
        setBaseline(parsed);
        setForm(parsed);
        setTriggerNamesText(parsed.trigger_names.join(", "));
        onDraftChange(id, {});
        setFeedback({ text: "", tone: "" });
      } catch (err) {
        if ((err as Error).name !== "AbortError") {
          onError((err as Error).message || "读取 Bot 配置失败。");
        }
      }
    },
    [api, onDraftChange, onError]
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
        if (target !== selectedBot) {
          onSelectBot(target);
        }
        if (target) {
          await loadConfig(target, controller.signal);
        }
      } catch (err) {
        if ((err as Error).name !== "AbortError") {
          onError((err as Error).message || "无法获取可配置 Bot 列表。");
        }
      }
    })();
    return () => controller.abort();
  }, [api, authNonce, selectedBot, onSelectBot, loadConfig, onError]);

  const patch = useMemo(
    () => (baseline ? buildConfigPatch(form, baseline) : {}),
    [form, baseline]
  );
  const dirtyCount = Object.keys(patch).length;

  const updateField = <K extends keyof BotConfigFormValues>(
    key: K,
    value: BotConfigFormValues[K]
  ) => {
    const next = { ...form, [key]: value };
    setForm(next);
    if (baseline && selectedBot) onDraftChange(selectedBot, buildConfigPatch(next, baseline));
  };

  const numberField = (
    key: NumberField,
    label: string,
    options: { min?: number; max?: number; step?: number | "any" } = {},
  ) => (
    <label className="field">
      <span>{label}</span>
      <input
        type="number"
        min={options.min ?? 0}
        max={options.max}
        step={options.step ?? 1}
        required
        value={Number.isFinite(form[key]) ? form[key] : ""}
        onChange={(e) => updateField(key, e.target.valueAsNumber)}
      />
    </label>
  );

  const toggleField = (key: ToggleField, label: string) => (
    <label className="toggle-row">
      <input type="checkbox" checked={form[key]} onChange={(e) => updateField(key, e.target.checked)} />
      {label}
    </label>
  );

  const intervalField = (key: IntervalField, index: 0 | 1, label: string, max?: number) => (
    <label className="field">
      <span>{label}</span>
      <input
        type="number"
        min={0}
        max={max}
        required
        value={Number.isFinite(form[key][index]) ? form[key][index] : ""}
        onChange={(e) => {
          const next: [number, number] = [...form[key]];
          next[index] = e.target.valueAsNumber;
          updateField(key, next);
        }}
      />
    </label>
  );

  const handleSave = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedBot || !baseline) return;
    if (form["compaction.target_summary_tokens"] >= form["compaction.trigger_tokens"]) {
      setFeedback({ text: "摘要 Token 上限必须小于压缩触发 Token。", tone: "error" });
      return;
    }
    setSaving(true);
    setFeedback({ text: "", tone: "" });
    try {
      await api.putBotConfig(selectedBot, patch);
      await loadConfig(selectedBot);
      setFeedback({ text: "已保存到 Bot YAML，点击「热重载生效」即可应用到运行中实例。", tone: "ok" });
    } catch (err) {
      setFeedback({ text: (err as Error).message || "保存配置失败。", tone: "error" });
    } finally {
      setSaving(false);
    }
  };

  const handleReload = async () => {
    setReloading(true);
    try {
      await api.reloadProfiles();
      setFeedback({ text: "Bot 配置已热重载生效。", tone: "ok" });
    } catch (err) {
      setFeedback({ text: (err as Error).message || "热重载失败。", tone: "error" });
    } finally {
      setReloading(false);
    }
  };

  return (
    <section>
      <div className="view-header">
        <div>
          <h1>Bot 配置</h1>
          <p>编辑非敏感字段并安全写回 Bot YAML（保留注释和密钥占位符）。</p>
        </div>
        <label className="field" style={{ minWidth: 160 }}>
          <span>选择 Bot ID</span>
          <select value={selectedBot} onChange={(e) => onSelectBot(e.target.value)}>
            {botIds.map((id) => (
              <option key={id} value={id}>
                Bot {id}
              </option>
            ))}
          </select>
        </label>
      </div>

      {!baseline ? (
        <div className="panel empty-state">选择要编辑的 Bot。</div>
      ) : (
        <form className="panel panel-pad" onSubmit={handleSave}>
          <div className="form-grid">
            <label className="field">
              <span>群聊显示名</span>
              <input
                required
                value={form.nickname}
                onChange={(e) => updateField("nickname", e.target.value)}
              />
            </label>
            <label className="field">
              <span>触发词别名（逗号分隔，大小写不敏感）</span>
              <input
                placeholder="例如：anya, 安雅"
                value={triggerNamesText}
                onChange={(e) => {
                  const text = e.target.value;
                  setTriggerNamesText(text);
                  updateField("trigger_names", parseTriggerNames(text));
                }}
              />
            </label>
            <label className="field">
              <span>控制面风格 (prompt_style)</span>
              <select
                value={form.prompt_style}
                onChange={(e) =>
                  updateField("prompt_style", e.target.value as "companion" | "strict")
                }
              >
                <option value="companion">Companion（群友伴聊）</option>
                <option value="strict">Strict（严格格式遵循）</option>
              </select>
            </label>
            <label className="field">
              <span>群聊触发模式</span>
              <select
                value={form.trigger_mode ?? "mention_only"}
                onChange={(e) => updateField("trigger_mode", e.target.value as "mention_only" | "all_with_veto")}
              >
                <option value="mention_only">仅响应直接提及</option>
                <option value="all_with_veto">普通群聊也参与门控</option>
              </select>
            </label>
            <label className="field">
              <span>戳一戳回复（留空则忽略）</span>
              <input
                maxLength={80}
                placeholder="留空表示不回复"
                value={form.poke_reply}
                onChange={(e) => updateField("poke_reply", e.target.value)}
              />
            </label>
            <label className="field span-all">
              <span>人设提示词 (persona_prompt)</span>
              <textarea
                rows={5}
                required
                value={form.persona_prompt}
                onChange={(e) => updateField("persona_prompt", e.target.value)}
              />
            </label>
            <label className="field span-all">
              <span>瞬态指令提醒 (instruction_reminder，附加在末条 user 消息)</span>
              <textarea
                rows={2}
                maxLength={500}
                value={form.instruction_reminder}
                onChange={(e) => updateField("instruction_reminder", e.target.value)}
              />
            </label>
          </div>

          <div style={{ display: "grid", gap: "0.7rem", marginTop: "0.9rem" }}>
            <details className="section-box">
              <summary>短句分段发送 (Reply Split)</summary>
              <div className="section-box-body">
                <label className="toggle-row">
                  <input
                    type="checkbox"
                    checked={form["reply_split.enabled"]}
                    onChange={(e) => updateField("reply_split.enabled", e.target.checked)}
                  />
                  启用短句分段发送 (reply_split.enabled)
                </label>
                <label className="toggle-row">
                  <input
                    type="checkbox"
                    checked={form["reply_split.split_paragraphs"]}
                    onChange={(e) => updateField("reply_split.split_paragraphs", e.target.checked)}
                  />
                  无 || 时按空行分段 (reply_split.split_paragraphs)
                </label>
                <div className="form-grid">
                  <label className="field">
                    <span>单轮最大气泡数 (1~5)</span>
                    <input
                      type="number"
                      min={1}
                      max={5}
                      required
                      value={form["reply_split.max_bubbles"]}
                      onChange={(e) =>
                        updateField("reply_split.max_bubbles", Number(e.target.value))
                      }
                    />
                  </label>
                </div>
              </div>
            </details>

            <details className="section-box">
              <summary>门控与限流 (L1-a / L1-b)</summary>
              <div className="section-box-body">
                <label className="toggle-row">
                  <input
                    type="checkbox"
                    checked={form["gate.enabled"]}
                    onChange={(e) => updateField("gate.enabled", e.target.checked)}
                  />
                  启用轻量模型门控 (gate.enabled)
                </label>
                <div className="form-grid">
                  <label className="field span-all">
                    <span>门控精简人设卡 (gate.persona_card，限 200 字)</span>
                    <textarea
                      rows={2}
                      maxLength={200}
                      value={form["gate.persona_card"]}
                      onChange={(e) => updateField("gate.persona_card", e.target.value)}
                    />
                  </label>
                  <label className="field">
                    <span>普通回复冷却（秒）</span>
                    <input
                      type="number"
                      min={0}
                      step={0.1}
                      required
                      value={form["rate_limit.cooldown_seconds"]}
                      onChange={(e) =>
                        updateField("rate_limit.cooldown_seconds", Number(e.target.value))
                      }
                    />
                  </label>
                  <label className="field">
                    <span>同群 Bot 连续互聊上限</span>
                    <input
                      type="number"
                      min={0}
                      required
                      value={form["rate_limit.peer_bot_max_turns"]}
                      onChange={(e) =>
                        updateField("rate_limit.peer_bot_max_turns", Number(e.target.value))
                      }
                    />
                  </label>
                  {numberField("gate.energy_max", "精力上限", { step: "any" })}
                  {numberField("gate.energy_recover_per_min", "每分钟恢复精力", { step: "any" })}
                  {numberField("gate.energy_cost_reply", "回复消耗精力", { step: "any" })}
                  {numberField("gate.energy_cost_react", "贴表情消耗精力", { step: "any" })}
                </div>
              </div>
            </details>

            <details className="section-box">
              <summary>Bot 作息</summary>
              <div className="section-box-body">
                {toggleField("schedule.enabled", "启用休眠时段")}
                {toggleField("schedule.wake_on_direct_address", "休眠时允许直接提及唤醒")}
                <div className="form-grid">
                  <label className="field">
                    <span>作息时区（IANA）</span>
                    <input required value={form["schedule.timezone"]} onChange={(e) => updateField("schedule.timezone", e.target.value)} />
                  </label>
                  {numberField("schedule.browsing_interval_minutes", "浏览间隔（分钟）", { min: 1 })}
                  {intervalField("schedule.sleep_hours", 0, "休眠开始小时", 23)}
                  {intervalField("schedule.sleep_hours", 1, "休眠结束小时", 23)}
                </div>
              </div>
            </details>

            <details className="section-box">
              <summary>慢脑活动与工作区</summary>
              <div className="section-box-body">
                {toggleField("workspace.enabled", "启用 Bot 沙箱工作区")}
                {toggleField("activity.enabled", "启用慢脑活动与潜伏灵感分享")}
                <div className="form-grid">
                  {numberField("workspace.max_files", "工作区文件数上限", { min: 1 })}
                  {numberField("workspace.max_file_bytes", "单文件大小上限（B）", { min: 1 })}
                  {numberField("workspace.max_total_bytes", "工作区容量上限（B）", { min: 1 })}
                  {numberField("activity.max_daily_shares_per_group", "每群每日分享上限")}
                  {numberField("activity.min_share_gap_hours", "最短分享间隔（小时）", { step: "any" })}
                  {numberField("activity.min_interest_score", "最低兴趣分", { max: 10, step: "any" })}
                  {intervalField("activity.quiet_window_minutes", 0, "群静默窗口下限（分钟）")}
                  {intervalField("activity.quiet_window_minutes", 1, "群静默窗口上限（分钟）")}
                  {numberField("activity.default_ttl_hours", "灵感有效期（小时）", { min: 1 })}
                </div>
                {toggleField("image_gen.enabled", "启用异步生图")}
                <div className="form-grid">
                  <label className="field">
                    <span>生图模型</span>
                    <input value={form["image_gen.model"]} onChange={(e) => updateField("image_gen.model", e.target.value)} />
                  </label>
                  <label className="field">
                    <span>生图 API 地址</span>
                    <input
                      inputMode="url"
                      value={form["image_gen.base_url"] ?? ""}
                      onChange={(e) => updateField("image_gen.base_url", e.target.value || null)}
                    />
                  </label>
                  {numberField("image_gen.cooldown_minutes", "生图冷却（分钟）")}
                  {numberField("image_gen.timeout_seconds", "生图请求超时（秒）", { step: "any" })}
                </div>
                <p className="note">RSS 地址、生图密钥与工作区根目录在 Bot YAML 中配置。</p>
              </div>
            </details>

            <details className="section-box" open>
              <summary>上下文压缩 (Compaction)</summary>
              <div className="section-box-body">
                <label className="toggle-row">
                  <input
                    type="checkbox"
                    checked={form["compaction.enabled"]}
                    onChange={(e) => updateField("compaction.enabled", e.target.checked)}
                  />
                  启用后台上下文压缩
                </label>
                <div className="form-grid">
                  <label className="field">
                    <span>输入预算 (input_token_budget)</span>
                    <input
                      type="number"
                      min={512}
                      required
                      value={form["compaction.input_token_budget"]}
                      onChange={(e) =>
                        updateField("compaction.input_token_budget", Number(e.target.value))
                      }
                    />
                  </label>
                  <label className="field">
                    <span>触发压缩 Token (trigger_tokens)</span>
                    <input
                      type="number"
                      min={512}
                      required
                      value={form["compaction.trigger_tokens"]}
                      onChange={(e) =>
                        updateField("compaction.trigger_tokens", Number(e.target.value))
                      }
                    />
                  </label>
                  <label className="field">
                    <span>摘要上限 (target_summary_tokens)</span>
                    <input
                      type="number"
                      min={128}
                      required
                      value={form["compaction.target_summary_tokens"]}
                      onChange={(e) =>
                        updateField("compaction.target_summary_tokens", Number(e.target.value))
                      }
                    />
                  </label>
                  <label className="field">
                    <span>最大重试次数 (max_retries)</span>
                    <input
                      type="number"
                      min={1}
                      max={5}
                      required
                      value={form["compaction.max_retries"]}
                      onChange={(e) =>
                        updateField("compaction.max_retries", Number(e.target.value))
                      }
                    />
                  </label>
                </div>
              </div>
            </details>

            <details className="section-box">
              <summary>后台热记忆 (Memory)</summary>
              <div className="section-box-body">
                <label className="toggle-row">
                  <input
                    type="checkbox"
                    checked={form["memory.enabled"]}
                    onChange={(e) => updateField("memory.enabled", e.target.checked)}
                  />
                  启用群友画像与事件笔记召回
                </label>
                <div className="form-grid">
                  <label className="field">
                    <span>预热触发消息数</span>
                    <input
                      type="number"
                      min={1}
                      required
                      value={form["memory.warm_trigger_messages"]}
                      onChange={(e) =>
                        updateField("memory.warm_trigger_messages", Number(e.target.value))
                      }
                    />
                  </label>
                  <label className="field">
                    <span>召回笔记条数上限</span>
                    <input
                      type="number"
                      min={0}
                      required
                      value={form["memory.max_notes_recalled"]}
                      onChange={(e) =>
                        updateField("memory.max_notes_recalled", Number(e.target.value))
                      }
                    />
                  </label>
                </div>
              </div>
            </details>
          </div>

          <div className="sticky-footer">
            <div className="actions-row">
              <button type="submit" className="primary" disabled={saving}>
                <Save size={14} />
                {saving ? "保存中…" : dirtyCount > 0 ? `保存配置 (${dirtyCount} 项变更)` : "保存配置"}
              </button>
              <button type="button" onClick={onOpenPreview}>
                <Eye size={14} />
                用草稿预览 Context
              </button>
              <button type="button" onClick={handleReload} disabled={reloading}>
                <RefreshCw size={14} />
                {reloading ? "重载中…" : "热重载生效"}
              </button>
            </div>
            <div className={`feedback-line ${feedback.tone}`} role="status">
              {feedback.text}
            </div>
          </div>
        </form>
      )}
    </section>
  );
}
