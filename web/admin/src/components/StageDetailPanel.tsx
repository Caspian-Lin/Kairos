import { useState } from "react";
import type { ReactNode } from "react";
import { Code2, Layers } from "lucide-react";
import type { ApiClient } from "../api";
import type { PipelineStep, PipelineTrace } from "../types";
import {
  OUTCOME_LABELS, REACTION_STATUS_LABELS, TOOL_LABELS, TOOL_STATUS_LABELS,
  emojiLabel, exactGroupId, formatGroupLabel, formatMs, formatTime, gateActionLabel, getStageMeta,
  isSubagentLlmStage, isSubagentToolStage, prettyJson, reasonLabel, stepErrorSummary,
} from "../utils";
import { WorkspaceImage } from "./WorkspaceImage";

const emojiSources: Record<string, string> = {
  built_in_qq: "内置 QQ 常用表情",
  qface: "本地 QFace 索引",
  napcat: "NapCat / QQNT 表情索引",
  unicode: "内置 Unicode 表情",
  observed: "群内 OneBot 表情通知",
};

const memoryMetrics: Record<string, [string, string][]> = {
  epoch_compact: [["trigger", "触发方式"], ["messages", "处理消息"], ["attempts", "尝试次数"], ["result", "压缩结果"], ["reason", "原因"], ["model_slot", "模型槽"], ["summary_tokens", "摘要 Token"], ["evicted_count", "压缩消息"]],
  epoch_commit: [["evicted", "移出 M0 的消息"], ["remaining_messages", "保留消息"]],
  epoch_watermark: [["cleared_messages", "清理消息"], ["before_tokens", "重置前 Token"], ["after_tokens", "重置后 Token"], ["clear_hot_memory", "清理热记忆"]],
  memory_load: [["requested_messages", "待提取消息"], ["messages", "实际读取消息"], ["records", "待评估记录"], ["working_items", "M1 条目"], ["topics_count", "主题数"]],
  memory_model: [["model_slot", "模型槽"], ["working_items", "带入的 M1 条目"], ["raw_facts_count", "模型提取数"], ["hops_run", "联想跳数"]],
  memory_commit: [["facts", "校验通过的事实"], ["watermark_msg_id", "提取水位"]],
  memory_register: [["records", "登记记录"]],
  memory_search: [["hits", "记忆命中"], ["hops_run", "联想跳数"]],
  dreaming_scan: [["mode", "运行模式"]],
  dreaming_plan: [["model_slot", "模型槽"], ["groups", "处理群聊"], ["promotions_count", "提升"], ["drops_count", "丢弃"], ["compactions_count", "合并"]],
  dreaming_commit: [["mode", "运行模式"], ["proposals", "合并建议"]],
};
const metricLabels: Record<string, string> = {
  manual: "手动", threshold: "达到压缩阈值", compaction_failed: "压缩失败",
  succeeded: "成功", skipped: "跳过", reset_required: "需要重置",
  active: "写入记忆", dry_run: "预演",
};

interface StageDetailPanelProps {
  step: PipelineStep;
  api: ApiClient;
  trace: PipelineTrace;
  hasIndividualSends: boolean;
  groupNames?: Record<string, string>;
  onOpenTrace?: (traceId: string) => void;
  children?: ReactNode;
}

function asNumber(v: unknown): number | null {
  return typeof v === "number" && Number.isFinite(v) ? v : null;
}

function asString(v: unknown): string {
  return typeof v === "string" ? v : "";
}

function asBool(v: unknown): boolean {
  return v === true;
}

function asStringArray(v: unknown): string[] {
  return Array.isArray(v) ? v.filter((x): x is string => typeof x === "string") : [];
}

function asRecords(v: unknown): Record<string, unknown>[] {
  return Array.isArray(v)
    ? v.filter((x): x is Record<string, unknown> => x !== null && typeof x === "object" && !Array.isArray(x))
    : [];
}

function Kv({ label, value, mono = false }: { label: string; value: string | number; mono?: boolean }) {
  return (
    <div className="kv-item">
      <div className="kv-label">{label}</div>
      <div className={`kv-val ${mono ? "mono" : ""}`}>{value}</div>
    </div>
  );
}

function displayValue(value: unknown): string {
  return typeof value === "number" || typeof value === "string" ? String(value) : "";
}

function TextPreview({ title, value }: { title: string; value: unknown }) {
  const text = asString(value);
  return text ? <section className="section-box">
    <h3 className="kv-label">{title}</h3>
    <pre className="code-block">{text}</pre>
  </section> : null;
}

function PreviewCards({ title, cards }: {
  title: string;
  cards: { title: string; text: string; meta?: string[] }[];
}) {
  return cards.length ? <section className="section-box">
    <h3 className="kv-label">{title}</h3>
    <div className="tool-call-list">
      {cards.map((card, index) => <article className="tool-call-card" key={index}>
        {card.title && <strong>{card.title}</strong>}
        {card.text && <p className="tool-call-text">{card.text}</p>}
        {!!card.meta?.filter(Boolean).length && <div className="chips-row">
          {card.meta.filter(Boolean).map((label, i) => <span className="badge" key={i}>{label}</span>)}
        </div>}
      </article>)}
    </div>
  </section> : null;
}

const verdictLabels: Record<string, string> = {
  used_positive: "正向使用", ignored: "未使用", contradicted: "被反驳",
};

function BackgroundDetails({ step, groupNames }: {
  step: PipelineStep; groupNames?: Record<string, string>;
}) {
  const d = step.detail ?? {};
  const fields = memoryMetrics[step.stage].filter(([key]) => {
    const value = d[key];
    return value !== "" && ["string", "number", "boolean"].includes(typeof value);
  });
  const groupLabel = (id: unknown) => {
    const value = displayValue(id);
    return value ? formatGroupLabel(value, groupNames, "群") : "";
  };
  let details: ReactNode;
  switch (step.stage) {
    case "epoch_compact":
    case "epoch_commit":
      details = <>
        <TextPreview title="纪元摘要" value={d.summary_preview} />
        <PreviewCards title="压缩前的消息" cards={asRecords(d.evicted_preview).map((msg) => ({
          title: [displayValue(msg.msg_id) && `#${displayValue(msg.msg_id)}`, asString(msg.sender)].filter(Boolean).join(" · "),
          text: asString(msg.text),
        }))} />
      </>;
      break;
    case "memory_load":
      details = <>
        <TextPreview title="联想线索" value={d.hint} />
        <PreviewCards title="读取的群聊消息" cards={asRecords(d.messages_preview).map((msg) => ({
          title: [`#${displayValue(msg.id)}`, asString(msg.speaker), asString(msg.time)].filter(Boolean).join(" · "),
          text: asString(msg.text),
        }))} />
        <PreviewCards title="归因材料" cards={asRecords(d.cases_preview).map((item) => ({
          title: `归因 #${displayValue(item.id)} · 后续消息 ${displayValue(item.reactions_count)} 条`,
          text: `记忆　${asString(item.memory)}\n回复　${asString(item.reply)}`,
        }))} />
      </>;
      break;
    case "memory_model":
    case "memory_search": {
      const queries = asStringArray(d.queries);
      const verdicts = asRecords(d.verdicts);
      details = <>
        <PreviewCards title="提取事实" cards={asRecords(d.extracted_facts).map((fact) => ({
          title: asBool(fact.corrected) ? "纠正已有记忆" : "",
          text: asString(fact.summary_text),
          meta: [
            ...asStringArray(fact.cue_terms),
            ...(Array.isArray(fact.entity_qqs) ? fact.entity_qqs.map((qq) => `QQ ${displayValue(qq)}`) : []),
            fact.source_node_id == null ? "" : `来源节点 #${displayValue(fact.source_node_id)}`,
          ],
        }))} />
        {verdicts.length > 0 && <section className="section-box table-wrap">
          <h3 className="kv-label">归因裁决</h3>
          <table>
            <thead><tr><th>记录</th><th>裁决</th><th>依据</th></tr></thead>
            <tbody>{verdicts.map((row, index) => <tr key={index}>
              <td className="mono">#{displayValue(row.id)}</td>
              <td>{verdictLabels[asString(row.verdict)] ?? asString(row.verdict)}</td>
              <td>{asString(row.reason)}</td>
            </tr>)}</tbody>
          </table>
        </section>}
        {queries.length > 0 && <div className="chips-row">
          <span className="kv-label">联想检索词</span>
          {queries.map((query, index) => <span className="badge" key={index}>{query}</span>)}
        </div>}
        <PreviewCards title="召回节点" cards={asRecords(d.recalled_nodes).map((node) => ({
          title: `#${displayValue(node.node_id)} · ${asString(node.title)}`,
          text: asString(node.summary_text),
          meta: [node.path_cost == null ? "" : `路径成本 ${displayValue(node.path_cost)}`],
        }))} />
      </>;
      break;
    }
    case "memory_commit": {
      const counts = d.applied_counts && typeof d.applied_counts === "object" ? Object.entries(d.applied_counts) : [];
      details = <>
        <PreviewCards title="已写入的事实" cards={asStringArray(d.committed_previews).map((text) => ({ title: "", text }))} />
        {counts.length > 0 && <div className="kv-grid">
          {counts.map(([verdict, count]) => <Kv key={verdict} label={verdictLabels[verdict] ?? verdict} value={displayValue(count)} />)}
        </div>}
      </>;
      break;
    }
    case "dreaming_scan":
    case "dreaming_plan":
    case "dreaming_commit": {
      const groupIds = Array.isArray(d.group_ids) ? d.group_ids : [];
      const actions: Record<string, string> = {
        promote: "提升记忆", drop_low_salience: "丢弃低价值条目", compact_topic: "合并主题",
        adjust_edge: "调整关联", skip_recalled: "跳过召回条目", update_user_root_impression: "更新印象",
      };
      details = <>
        {groupIds.length > 0 && <div className="chips-row">
          {groupIds.map((id) => <span key={displayValue(id)} className="badge">{groupLabel(id)}</span>)}
        </div>}
        <PreviewCards title="计划提升的事实" cards={asRecords(d.promotions_preview).map((item) => ({
          title: asString(item.topic),
          text: asString(item.summary_text),
          meta: [groupLabel(item.group_id), item.scope_type === "user" ? "个人记忆" : "群记忆"],
        }))} />
        <PreviewCards title="整理变更" cards={asRecords(d.changes_preview).map((item) => ({
          title: actions[asString(item.action)] ?? asString(item.action),
          text: asString(item.summary_text) || asString(item.title),
          meta: [
            groupLabel(item.group_id ?? (item.scope_type === "group" ? item.scope_id : undefined)),
            ...([
              ["scratchpad_id", "M1"], ["node_id", "节点"], ["topic_id", "主题"],
              ["new_leaf_id", "新节点"], ["superseded_node_id", "替换节点"],
              ["edge_cost", "关联成本"], ["count", "数量"],
            ].flatMap(([field, label]) => item[field] == null ? [] : [`${label} ${displayValue(item[field])}`])),
            Array.isArray(item.compacted_leaf_ids) ? `合并 ${item.compacted_leaf_ids.length} 个节点` : "",
          ],
        }))} />
      </>;
      break;
    }
  }
  return <>
    {fields.length > 0 && <div className="kv-grid">
      {fields.map(([key, label]) => {
        const val = d[key];
        const value = typeof val === "boolean" ? (val ? "是" : "否") : metricLabels[String(val)] ?? String(val);
        return <Kv key={key} label={label} value={value} mono={typeof val === "number"} />;
      })}
    </div>}
    {details}
  </>;
}

function parseLegacyAsyncTools(rawOutput: string): { name: string; text: string; status: string; initiator?: string }[] {
  if (!rawOutput) return [];
  const results: { name: string; text: string; status: string }[] = [];
  const pattern = /<\|tool:(web|draw):([\s\S]*?)\|>/g;
  let match: RegExpExecArray | null;
  while ((match = pattern.exec(rawOutput)) !== null) {
    const text = match[2].replace(/\s+/g, " ").trim();
    if (text) results.push({ name: match[1], text, status: "parsed" });
  }
  return results;
}

export function StageDetailPanel({ step, api, trace, hasIndividualSends, groupNames, onOpenTrace, children }: StageDetailPanelProps) {
  const [showRaw, setShowRaw] = useState(false);
  const meta = getStageMeta(step);
  const d = step.detail || {};

  const renderTraceJump = (label: string, traceId: string) => {
    if (!traceId || !onOpenTrace || traceId === trace.trace_id) return null;
    return (
      <button type="button" className="ghost trace-link-btn" onClick={() => onOpenTrace(traceId)}>
        {label}
      </button>
    );
  };

  const renderSubmittedJobs = (jobs: Record<string, unknown>[], heading: string) => {
    if (jobs.length === 0) return null;
    return (
      <div className="section-box">
        <div className="kv-label" style={{ marginBottom: 6 }}>{heading} ({jobs.length})</div>
        <div className="tool-call-list">
          {jobs.map((job, idx) => {
            const tool = asString(job.tool);
            const jobId = asString(job.job_id);
            const reqText = asString(job.request_text);
            const jobTraceId = asString(job.job_trace_id) || (jobId ? `${jobId}-job` : "");
            const callbackTraceId = asString(job.callback_trace_id) || (jobId ? `${jobId}-callback` : "");
            return (
              <div key={jobId || idx} className="tool-call-card">
                <div className="tool-call-head">
                  <div className="chips-row">
                    <span className="badge info-blue">{TOOL_LABELS[tool] ?? (tool || "tool")}</span>
                    {jobId && <span className="mono stage-status-note">#{jobId.slice(0, 8)}</span>}
                  </div>
                  <div className="chips-row">
                    {renderTraceJump("查看后台任务 →", jobTraceId)}
                    {renderTraceJump("查看回调发言 →", callbackTraceId)}
                  </div>
                </div>
                {reqText && <p className="tool-call-text">{reqText}</p>}
              </div>
            );
          })}
        </div>
      </div>
    );
  };

  const renderStructured = () => {
    switch (step.stage) {
      case "onebot_event": {
        const qqSentAt = asString(d.qq_sent_at);
        const receivedAt = asString(d.received_at) || trace.started_at;
        const lagMs = asNumber(d.delivery_lag_ms);
        const content = asString(d.content) || trace.input_preview;
        const imgCount = asNumber(d.image_count) ?? 0;
        const lagText = lagMs === null ? "—" : lagMs >= 0 ? `+${lagMs} ms` : `${lagMs} ms（时钟偏移）`;
        return (
          <>
            <div className="stage-focus-banner">
              <div className="stage-focus-title">
                <strong>{asString(d.event_type) === "message.group" ? "收到 OneBot 群消息事件" : "收到群消息"}</strong>
                {lagMs !== null && (
                  <span className={`badge mono ${lagMs > 3000 ? "filtered" : "ok"}`}>
                    发出→到达 {lagText}
                  </span>
                )}
              </div>
              <div className="stage-focus-meta tabular">
                {qqSentAt && <span>QQ 客户端发出 <strong>{formatTime(qqSentAt)}</strong></span>}
                <span>Kairos 收到 <strong>{formatTime(receivedAt)}</strong></span>
              </div>
            </div>
            <div className="kv-grid">
              <Kv label="消息 ID" value={`m${asString(d.msg_id) || trace.msg_id}`} mono />
              {exactGroupId(trace) && <Kv label="群" value={formatGroupLabel(exactGroupId(trace) ?? "", groupNames)} mono />}
              {(asString(d.sender_alias) || trace.sender_alias) && (
                <Kv label="发言人" value={asString(d.sender_alias) || trace.sender_alias} />
              )}
              {asNumber(d.sender_qq) !== null && <Kv label="发言人 QQ" value={asNumber(d.sender_qq) ?? ""} mono />}
              {d.reply_to_msg_id ? <Kv label="引用消息" value={`m${String(d.reply_to_msg_id)}`} mono /> : null}
              {imgCount > 0 && <Kv label="附带图片/表情包" value={`${imgCount} 张`} mono />}
            </div>
            <div className="chips-row">
              {asBool(d.is_at_bot) && <span className="badge accent">✓ @Bot</span>}
              {asBool(d.is_reply_to_bot) && <span className="badge accent">✓ 引用 Bot</span>}
              {imgCount > 0 && <span className="badge info-blue">含视觉媒体 ({imgCount})</span>}
            </div>
            {content && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>收到的原始消息内容</div>
                <pre className="code-block">{content}</pre>
              </div>
            )}
          </>
        );
      }
      case "L0_coalesce": {
        if (step.status === "skipped") return <p className="stage-status-note">该阶段未执行。</p>;
        const tiers: Record<string, string> = { calm: "平稳", active: "活跃", burst: "突发", fast: "快速通道" };
        const quiet = asNumber(d.quiet_wait_seconds);
        const maximum = asNumber(d.max_wait_seconds);
        return <div className="kv-grid">
          <Kv label="窗口档位" value={tiers[asString(d.tier)] ?? asString(d.tier)} />
          {quiet !== null && <Kv label="静默等待" value={`${quiet} s`} />}
          {maximum !== null && <Kv label="最长等待" value={`${maximum} s`} />}
          <Kv label="近 60 秒入站" value={`${asNumber(d.inbound_rate_per_min) ?? "—"} 条`} />
        </div>;
      }
      case "shared_context":
        return step.status === "skipped" ? <p className="stage-status-note">该阶段未执行。</p> : <div className="kv-grid">
          <Kv label="历史消息" value={asNumber(d.history_messages) ?? "—"} mono />
          <Kv label="挂载工具" value={asStringArray(d.attached_tools).join("、") || "无"} />
        </div>;
      case "archive":
        return asNumber(d.completed_writes) !== null
          ? <div className="group-send-receipt tabular">
              <span>完成写入 {String(d.completed_writes)} 条</span>
              {!!d.duplicate_writes && <span>重复记录 {String(d.duplicate_writes)} 条</span>}
              {!!d.failed_writes && <span>失败 {String(d.failed_writes)} 条</span>}
            </div>
          : <p className="stage-status-note">{step.status === "skipped" ? "本阶段没有归档任务。" : "归档已进入写入队列。"}</p>;
      case "note_commit":
        return <p className="stage-status-note">{step.status === "ok" ? "便签已写入 M1 工作台。" : "本次便签未写入 M1。"}</p>;
      case "L0_ingest": {
        const buf = asNumber(d.buffer_size);
        const cap = asNumber(d.ring_buffer_limit);
        const signals = [
          { label: "直接 @Bot", active: asBool(d.is_at_bot) },
          { label: "引用 Bot 消息", active: asBool(d.is_reply_to_bot) },
          { label: "正文提及名字", active: asBool(d.mentions_bot_name) },
          { label: "同伴 Bot 发言", active: asBool(d.is_peer_bot) },
          { label: "10s 同人连发合并", active: asBool(d.merged) },
        ];
        return (
          <>
            <div className="chips-row">
              {signals.map((sig) => (
                <span key={sig.label} className={`badge ${sig.active ? "accent" : "skipped"}`}>
                  {sig.active ? "✓ " : ""}
                  {sig.label}
                </span>
              ))}
            </div>
            <div className="kv-grid">
              <Kv label="消息 ID 区间" value={d.msg_id === d.last_msg_id ? `m${d.msg_id ?? "—"}` : `m${d.msg_id} → m${d.last_msg_id}`} mono />
              <Kv label="规范化发言人" value={asString(d.sender_alias) || "—"} />
              <Kv label="会话序号 seq" value={asNumber(d.seq) ?? "—"} mono />
              <Kv
                label="RingBuffer 占用"
                value={buf !== null && cap !== null ? `${buf} / ${cap}` : "—"}
                mono
              />
              {d.reply_to_msg_id ? (
                <Kv label="引用目标消息" value={`m${String(d.reply_to_msg_id)}`} mono />
              ) : null}
            </div>
          </>
        );
      }

      case "L1a_rule_gate": {
        const forcedReply = d.forced_reply;
        if (typeof forcedReply !== "boolean") {
          return (
            <div className="kv-grid">
              <Kv label="规则裁决" value={step.status === "skipped" ? "已跳过" : asBool(d.allowed) ? "放行" : "拦截"} />
              <Kv label="裁决理由" value={reasonLabel(d.reason)} />
            </div>
          );
        }
        const names = asStringArray(d.trigger_names);
        return (
          <div className="kv-grid">
            <Kv label="本次路径" value={forcedReply ? "直达 L2 · 要求回复" : "进入 L1-b 模型门控"} />
            <Kv label="裁决理由" value={reasonLabel(d.reason)} />
            <Kv label="@ Bot" value={asBool(d.is_at_bot) ? "命中" : "未命中"} />
            <Kv label="触发词匹配" value={asBool(d.mentions_bot_name) ? "命中" : "未命中"} />
            <Kv label="当前触发词" value={names.join("、") || "未配置"} />
          </div>
        );
      }

      case "L1b_model_gate": {
        if (step.status === "skipped") {
          return (
            <div className="kv-grid">
              <Kv label="状态" value="已跳过" />
              <Kv
                label="原因"
                value={d.skip_reason ? reasonLabel(d.skip_reason) : "前置阶段分流或流水线已结束"}
              />
            </div>
          );
        }
        const intents = asRecords(d.react_intents);
        const rawOutput = asString(d.raw_output);
        const decisionBadge =
          d.speak === true ? "放行发言 (speak=true)" : intents.length > 0 ? "仅贴表情 (speak=false)" : "保持沉默 (speak=false)";

        return (
          <>
            <div className="stage-focus-banner">
              <div className="stage-focus-title">
                <strong>本阶段决策：{decisionBadge}</strong>
                <span className={`badge ${d.speak === true ? "ok" : "filtered"}`}>{gateActionLabel(d.action)}</span>
              </div>
              {asString(d.reason) && <p className="stage-focus-reason">{reasonLabel(d.reason)}</p>}
            </div>

            <div className="kv-grid">
              <Kv label="最终门控动作" value={gateActionLabel(d.action)} />
              <Kv label="生成回复" value={typeof d.speak === "boolean" ? (d.speak ? "是" : "否") : "—"} />
              <Kv label="表情意图数" value={intents.length} mono />
              <Kv label="门控模型槽" value={asString(d.model_slot) || "—"} mono />
              {typeof d.is_reply_to_bot === "boolean" && (
                <Kv label="回复给 Bot" value={d.is_reply_to_bot ? "是" : "否"} />
              )}
            </div>

            {intents.length > 0 && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>解析后的表情意图</div>
                <ul className="check-list" aria-label="表情意图">
                  {intents.map((intent, index) => (
                    <li className="check-row" key={index}>
                      <span className="mono">m{asString(intent.target_msg_id).replace(/^m/, "")}</span> · {asString(intent.mood)}
                    </li>
                  ))}
                </ul>
              </div>
            )}

            {rawOutput && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>门控模型原始输出</div>
                <pre className="code-block">{rawOutput}</pre>
              </div>
            )}
          </>
        );
      }

      case "L1c_reaction": {
        const reactions = asRecords(d.reactions);
        const candidates = asRecords(d.candidate_emojis);
        if (step.status === "skipped") return <div className="note">本轮未触发表情反馈。</div>;
        if (reactions.length === 0) return <div className="note">暂无表情反馈结果。</div>;
        return (
          <>
          {candidates.length > 0 && (
            <details className="section-box">
              <summary>候选表情与来源 ({candidates.length})</summary>
              <div className="table-wrap reaction-candidates" tabIndex={0} aria-label="候选表情与来源">
                <table>
                  <thead><tr><th>表情</th><th>ID / 类型</th><th>情绪</th><th>含义说明</th><th>来源</th></tr></thead>
                  <tbody>
                    {candidates.map((item) => (
                      <tr key={`${item.emoji_id}-${item.emoji_type}`}>
                        <td>{asString(item.name)}</td>
                        <td className="mono">{asString(item.emoji_id)} / {asString(item.emoji_type)}</td>
                        <td>{asString(item.mood)}</td>
                        <td>{asString(item.caption) || "—"}</td>
                        <td>{emojiSources[asString(item.source)] ?? asString(item.source)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </details>
          )}
          <div className="table-wrap panel" tabIndex={0} aria-label="批量表情派发结果">
            <table>
              <caption>批量表情派发结果{d.model_slot ? ` · 模型槽 ${String(d.model_slot)}` : ""}</caption>
              <thead>
                <tr>
                  <th scope="col">执行结果</th>
                  <th scope="col">目标消息</th>
                  <th scope="col">表情</th>
                </tr>
              </thead>
              <tbody>
                {reactions.map((item, index) => {
                  const status = asString(item.status);
                  const preview = asString(item.preview);
                  const summary = asString(item.summary);
                  return (
                    <tr key={index}>
                      <td>
                        <span className={`badge ${status === "sent" ? "ok" : status === "failed" ? "error" : "filtered"}`}>
                          {REACTION_STATUS_LABELS[status] ?? (status || "—")}
                        </span>
                        {summary && <div>{summary}</div>}
                      </td>
                      <td className="mono">{item.target_msg_id ? `m${String(item.target_msg_id)}` : "—"}</td>
                      <td>{preview && item.emoji_id ? `${preview} · #${String(item.emoji_id)}` : emojiLabel(item.emoji_id)}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
          </>
        );
      }

      case "hot_memory_and_tools": {
        if (step.status === "skipped") {
          return <div className="note">流水线在此阶段前已结束。</div>;
        }
        const attached = asStringArray(d.attached_tools);
        const enabled = asStringArray(d.enabled_tools);
        const users = asStringArray(d.impression_users);
        const impressions = asRecords(d.impressions);
        const scratchpadItems = asRecords(d.scratchpad_items);
        const notes = asStringArray(d.note_previews);
        const summaryPreviews = asStringArray(d.summary_previews);
        const inspirationPreviews = asStringArray(d.inspiration_previews);
        const workspaceFiles = asStringArray(d.workspace_files);
        const recallTrace =
          d.recall_trace && typeof d.recall_trace === "object" && !Array.isArray(d.recall_trace)
            ? (d.recall_trace as Record<string, unknown>)
            : null;
        const extractedTerms = recallTrace ? asStringArray(recallTrace.extracted_terms) : [];
        const priorityTerms = recallTrace ? asStringArray(recallTrace.priority_terms) : [];
        const lexiconHits = recallTrace ? asStringArray(recallTrace.lexicon_hits) : [];
        const recalledHits = recallTrace ? asRecords(recallTrace.recalled_hits) : [];
        const threads = Array.isArray(d.active_threads)
          ? (d.active_threads as Record<string, unknown>[])
          : [];
        const originLabels: Record<string, string> = {
          l2_note: "L2 短期便签",
          l4a_fact: "L4-a 短期事实",
          m2_recalled: "M2 树召回",
          l4c_assoc: "L4-c 后台联想",
        };

        return (
          <>
            <PreviewCards title="媒体候选" cards={asRecords(d.recalled_media).map((asset) => ({
              title: `media:${displayValue(asset.id)} · ${asString(asset.asset_kind)}`,
              text: [asString(asset.caption), asString(asset.usage_hint)].filter(Boolean).join("\n"),
              meta: [`本群已发 ${displayValue(asset.share_count)} 次`],
            }))} />
            <div className="stage-focus-banner">
              <div className="stage-focus-title">
                <strong>
                  {asBool(d.on_demand_recalled) ? "已执行按需召回并读取热记忆" : "已读取热记忆缓存"}
                </strong>
                <span className="badge mono">
                  M1 {asNumber(d.notes_count) ?? 0} 条 · 印象 {asNumber(d.impressions_count) ?? 0} 人 · 摘要 {asNumber(d.summaries_count) ?? 0} 段
                </span>
              </div>
              {recallTrace && (
                <div className="stage-focus-meta tabular">
                  <span>预算 B={String(recallTrace.budget ?? "—")}</span>
                  <span>候选节点 {String(recallTrace.candidate_count ?? 0)} → 命中 {recalledHits.length}</span>
                  <span>
                    {asBool(recallTrace.embedding_used)
                      ? `混合检索 (BM25F + ${String(recallTrace.embedding_dim ?? "?")}d 向量)`
                      : "纯词法检索 (语料级 BM25F)"}
                  </span>
                </div>
              )}
            </div>

            {recallTrace && (
              <div className="section-box memory-trace-box">
                <div className="kv-label" style={{ marginBottom: 6 }}>分词取词与检索过程</div>
                {asString(recallTrace.semantic_query) && (
                  <p className="memory-trace-query">
                    <strong>检索语义句：</strong>{asString(recallTrace.semantic_query)}
                  </p>
                )}
                <div className="memory-term-groups">
                  <div>
                    <span className="kv-label">提取关键词 ({extractedTerms.length})：</span>
                    <div className="chips-row">
                      {extractedTerms.length > 0 ? extractedTerms.map((term) => (
                        <span
                          key={term}
                          className={`badge mono ${priorityTerms.includes(term) ? "accent" : ""}`}
                          title={priorityTerms.includes(term) ? "触发消息高权词 (3×)" : "背景上下文词"}
                        >
                          {term}
                        </span>
                      )) : <span className="stage-status-note">无有效关键词</span>}
                    </div>
                  </div>
                  {lexiconHits.length > 0 && (
                    <div>
                      <span className="kv-label">命中群内领域词典：</span>
                      <div className="chips-row">
                        {lexiconHits.map((term) => (
                          <span key={term} className="badge info-blue mono">{term}</span>
                        ))}
                      </div>
                    </div>
                  )}
                </div>
                {recalledHits.length > 0 ? (
                  <div className="table-wrap panel" style={{ marginTop: 8 }}>
                    <table>
                      <thead>
                        <tr>
                          <th>命中节点</th>
                          <th>词法 BM25F</th>
                          <th>向量余弦</th>
                          <th>路径代价</th>
                          <th>总分</th>
                        </tr>
                      </thead>
                      <tbody>
                        {recalledHits.map((hit, idx) => (
                          <tr key={`${String(hit.node_id)}-${idx}`}>
                            <td>
                              <div>
                                <strong>{asString(hit.title) || `#${String(hit.node_id ?? "")}`}</strong>{" "}
                                <span className="badge mono">{asString(hit.scope_type)}/{asString(hit.node_type)}</span>
                              </div>
                              <div className="stage-status-note">{asString(hit.summary_text)}</div>
                            </td>
                            <td className="mono">{asNumber(hit.lexical)?.toFixed(3) ?? "—"}</td>
                            <td className="mono">{asNumber(hit.dense)?.toFixed(3) ?? "—"}</td>
                            <td className="mono">{asNumber(hit.path_cost)?.toFixed(2) ?? "—"}</td>
                            <td className="mono"><strong>{asNumber(hit.score)?.toFixed(3) ?? "—"}</strong></td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                ) : (
                  <p className="stage-status-note" style={{ marginTop: 6 }}>本轮按需树检索无命中节点。</p>
                )}
              </div>
            )}

            {scratchpadItems.length > 0 ? (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>读到的 M1 工作台条目 ({scratchpadItems.length})</div>
                <div className="check-list">
                  {scratchpadItems.map((item, i) => (
                    <div key={i} className="check-row memory-read-row">
                      <span className="badge mono">{originLabels[asString(item.origin)] ?? asString(item.origin)}</span>
                      <span>{asString(item.summary_text)}</span>
                    </div>
                  ))}
                </div>
              </div>
            ) : notes.length > 0 ? (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>读到的 M1 预览 ({notes.length})</div>
                <div className="check-list">
                  {notes.map((n, i) => (
                    <div key={i} className="check-row">{n}</div>
                  ))}
                </div>
              </div>
            ) : (
              <p className="stage-status-note">当前 M1 工作台为空。</p>
            )}

            {impressions.length > 0 ? (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>读到的活跃群友印象 ({impressions.length})</div>
                <div className="check-list">
                  {impressions.map((imp, idx) => (
                    <div key={idx} className="check-row memory-read-row">
                      <strong>{asString(imp.nickname) || String(imp.user_qq ?? "")}</strong>
                      <span>{asString(imp.summary) || "（无印象文本）"}</span>
                    </div>
                  ))}
                </div>
              </div>
            ) : users.length > 0 ? (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>已注入画像的活跃群友</div>
                <div className="chips-row">
                  {users.map((u) => (
                    <span key={u} className="badge">{u}</span>
                  ))}
                </div>
              </div>
            ) : null}

            {summaryPreviews.length > 0 && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>读到的历史滚动摘要 ({summaryPreviews.length})</div>
                <div className="check-list">
                  {summaryPreviews.map((text, idx) => (
                    <div key={idx} className="check-row">{text}</div>
                  ))}
                </div>
              </div>
            )}

            {inspirationPreviews.length > 0 && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>命中潜伏灵感 ({inspirationPreviews.length})</div>
                <div className="check-list">
                  {inspirationPreviews.map((text, idx) => (
                    <div key={idx} className="check-row">{text}</div>
                  ))}
                </div>
              </div>
            )}

            {(attached.length > 0 || workspaceFiles.length > 0) && (
              <div className="kv-grid">
                <Kv label="按需挂载工具" value={attached.join("、") || `无 (已启用 ${enabled.length})`} />
                {workspaceFiles.length > 0 && <Kv label="工作区参考文件" value={workspaceFiles.join("、")} mono />}
              </div>
            )}

            {threads.length > 0 && (
              <div className="table-wrap panel">
                <table>
                  <thead>
                    <tr>
                      <th>线程 ID</th>
                      <th>根消息 → 最新</th>
                      <th>消息数</th>
                      <th>热度</th>
                    </tr>
                  </thead>
                  <tbody>
                    {threads.map((t, i) => (
                      <tr key={i}>
                        <td className="mono">{String(t.thread_id ?? "")}</td>
                        <td className="mono">
                          m{String(t.root_msg_id ?? "")} → m{String(t.latest_msg_id ?? "")}
                        </td>
                        <td className="mono">{String(t.message_count ?? 0)}</td>
                        <td className="mono">{String(t.heat ?? 0)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </>
        );
      }

      case "L2_context_build": {
        if (step.status === "skipped") return <div className="note">流水线在此阶段前已结束。</div>;
        const est = asNumber(d.estimated_usage);
        const budget = asNumber(d.budget_limit);
        const sections =
          d.section_usage && typeof d.section_usage === "object"
            ? (d.section_usage as Record<string, number>)
            : {};
        const roster = asStringArray(d.roster);

        return (
          <>
            <div className="kv-grid">
              <Kv label="Role-Split 轮次" value={asNumber(d.turns) ?? "—"} mono />
              <Kv label="历史消息块" value={asNumber(d.history_messages) ?? "—"} mono />
              <Kv
                label="估算 Token / 预算"
                value={
                  est !== null
                    ? `${est.toLocaleString()}${budget ? ` / ${budget.toLocaleString()}` : "（未设上限）"}`
                    : "—"
                }
                mono
              />
              <Kv label="控制面风格" value={asString(d.prompt_style) || "companion"} mono />
              {asString(d.action_protocol) && <Kv label="动作协议" value={asString(d.action_protocol)} mono />}
              <Kv label="瞬态指令提醒" value={asBool(d.has_reminder) ? "已注入 <system-reminder>" : "未设置"} />
              {typeof d.forced_reply === "boolean" ? (
                <Kv label="回复要求" value={d.forced_reply ? "命中必回触发" : "由门控放行"} />
              ) : typeof d.enable_react === "boolean" && (
                <Kv label="允许主模型贴表情" value={d.enable_react ? "是" : "否"} />
              )}
              {asNumber(d.reaction_count) !== null && (
                <Kv label="带入成功反馈" value={asNumber(d.reaction_count) ?? 0} mono />
              )}
            </div>

            {est !== null && budget !== null && budget > 0 && (
              <div>
                <div className="kv-label">
                  上下文预算占用（{((est / budget) * 100).toFixed(1)}%）
                </div>
                <div className="progress-track">
                  <div
                    className={`progress-fill ${est / budget > 0.85 ? "warn" : ""}`}
                    style={{ width: `${Math.min(100, (est / budget) * 100)}%` }}
                  />
                </div>
              </div>
            )}

            {Object.keys(sections).length > 0 && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>系统分段 Token 分布</div>
                <div className="chips-row">
                  {Object.entries(sections).map(([name, count]) => (
                    <span key={name} className="badge mono">
                      {name}: {count}
                    </span>
                  ))}
                </div>
              </div>
            )}

            {roster.length > 0 && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>活跃群友名册</div>
                <div className="chips-row">
                  {roster.map((r) => (
                    <span key={r} className="badge">{r}</span>
                  ))}
                </div>
              </div>
            )}
          </>
        );
      }

      case "main_llm": {
        if (step.status === "skipped") return <div className="note">未调用主模型（已在前置阶段分流）。</div>;
        const toolCalls = asStringArray(d.tool_calls);
        const toolResults = Array.isArray(d.tool_results)
          ? d.tool_results.filter((item): item is Record<string, unknown> => typeof item === "object" && item !== null)
          : [];
        const deepQuery = asString(d.deep_recall_action_query);
        return (
          <>
            <div className="stage-focus-banner">
              <div className="stage-focus-title">
                <strong>主模型完成生成 · {asString(d.model) || asString(d.model_slot) || "chat"}</strong>
                <span className="badge mono">
                  输入 {asNumber(d.prompt_usage)?.toLocaleString() ?? "—"} / 输出 {asNumber(d.completion_usage)?.toLocaleString() ?? "—"} tok
                </span>
              </div>
              {deepQuery && (
                <div className="stage-focus-meta">
                  <span>
                    触发同步深挖 <code className="mono">{deepQuery}</code> · 命中 {asNumber(d.deep_recall_action_hits) ?? 0} 条
                    {asBool(d.deep_recall_reinvoked) ? " · 已重调 L2" : ""}
                  </span>
                </div>
              )}
            </div>

            {asString(d.raw_output_preview) && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>模型原始输出</div>
                <pre className="code-block">{asString(d.raw_output_preview)}</pre>
              </div>
            )}

            <div className="kv-grid">
              <Kv label="实际模型" value={asString(d.model) || "—"} mono />
              <Kv label="配置槽位" value={asString(d.model_slot) || "chat"} mono />
              <Kv label="输出字符数" value={asNumber(d.output_chars) ?? "—"} mono />
              {asBool(d.forced_reply_retried) && <Kv label="必回重试" value="已触发重试" />}
              {asBool(d.forced_reply_fallback) && <Kv label="兜底回复" value="已使用兜底文本" />}
            </div>
            {toolCalls.length > 0 && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>模型发起的工具调用</div>
                <div className="chips-row">
                  {toolCalls.map((name) => (
                    <span key={name} className="badge info-blue mono">{name}</span>
                  ))}
                </div>
              </div>
            )}
            {toolResults.length > 0 && (
              <div>
                <div className="kv-label">工具沙箱事实摘要</div>
                <ul className="tool-sandbox-results">
                  {toolResults.map((result, index) => (
                    <li key={`${asString(result.tool_name)}:${index}`}>
                      <div className="chips-row">
                        <strong className="mono">{asString(result.tool_name)}</strong>
                        <span className={`badge ${asBool(result.ok) ? "ok" : "error"}`}>{asBool(result.ok) ? "成功" : "失败"}</span>
                        {asBool(result.truncated) && <span className="badge filtered">已截断</span>}
                      </div>
                      <p>{asString(result.fact_summary) || asString(result.error_type) || "—"}</p>
                    </li>
                  ))}
                </ul>
              </div>
            )}
          </>
        );
      }

      case "postprocess": {
        if (step.status === "skipped") {
          return <div className="note">跳过后处理（{reasonLabel(d.reason || "")}）。</div>;
        }
        const sim = asNumber(d.max_similarity) ?? 0;
        const threshold = asNumber(d.similarity_threshold) ?? 0.7;
        const rawPreview = asString(d.raw_output_preview);
        const replyPreview = asString(d.reply_preview);
        const actionLabel = asString(d.action).toUpperCase() || "—";
        const recordedAsyncTools = asRecords(d.async_tools);
        const parsedAsyncTools = recordedAsyncTools.length > 0
          ? recordedAsyncTools.map((item) => ({
              name: asString(item.name),
              text: asString(item.text),
              status: asString(item.status),
              initiator: asString(item.initiator),
            }))
          : parseLegacyAsyncTools(rawPreview);
        const submittedJobs = asRecords(d.submitted_jobs);
        return (
          <>
            <div className="stage-focus-banner">
              <div className="stage-focus-title">
                <strong>解析结果：{actionLabel}</strong>
                {asString(d.action_protocol) && <span className="badge mono">{asString(d.action_protocol)}</span>}
                {asString(d.media_asset_id) && <span className="badge">媒体 {asString(d.media_asset_id)}</span>}
                {asRecords(d.reactions).map((reaction, index) => (
                  <span key={index} className="badge">贴表情 {asString(reaction.emoji_name)} → {asString(reaction.target_msg_id)}</span>
                ))}
                {asBool(d.vetoed) && <span className="badge filtered">主模型沉默</span>}
                {asBool(d.repeated) && <span className="badge filtered">防复读拦截</span>}
                {parsedAsyncTools.map((tool, idx) => (
                  <span key={`${tool.name}-${idx}`} className="badge info-blue">
                    后台工具: {TOOL_LABELS[tool.name] ?? tool.name}
                    {tool.status && TOOL_STATUS_LABELS[tool.status] ? ` · ${TOOL_STATUS_LABELS[tool.status]}` : ""}
                  </span>
                ))}
                {asString(d.recall_query) && <span className="badge info-blue">同步检索: {asString(d.recall_query)}</span>}
                {asString(d.note_text) && <span className="badge accent">写入便签: {asString(d.note_text)}</span>}
                {asString(d.think_hint) && <span className="badge accent">后台联想: {asString(d.think_hint)}</span>}
              </div>
            </div>

            {parsedAsyncTools.length > 0 && (
              <div className="section-box">
                <div className="kv-label" style={{ marginBottom: 6 }}>
                  解析出的异步工具调用 ({parsedAsyncTools.length})
                </div>
                <div className="tool-call-list">
                  {parsedAsyncTools.map((tool, idx) => {
                    const matchedJob = submittedJobs.find(
                      (job) => asString(job.tool) === tool.name && asString(job.request_text) === tool.text,
                    ) ?? submittedJobs.find((job) => asString(job.tool) === tool.name);
                    const jobId = matchedJob ? asString(matchedJob.job_id) : "";
                    const jobTraceId = matchedJob
                      ? asString(matchedJob.job_trace_id) || (jobId ? `${jobId}-job` : "")
                      : "";
                    const callbackTraceId = matchedJob
                      ? asString(matchedJob.callback_trace_id) || (jobId ? `${jobId}-callback` : "")
                      : "";
                    return (
                      <div key={`${tool.name}-${idx}`} className="tool-call-card">
                        <div className="tool-call-head">
                          <div className="chips-row">
                            <span className="badge info-blue mono">tool:{tool.name}</span>
                            <span>{TOOL_LABELS[tool.name] ?? tool.name}</span>
                            {tool.name === "draw" && tool.initiator && (
                              <span className="badge">{tool.initiator === "bot_autonomous" ? "主动创作" : "群友点图"}</span>
                            )}
                            {tool.status && TOOL_STATUS_LABELS[tool.status] && (
                              <span className={`badge ${tool.status === "admitted" ? "ok" : "filtered"}`}>
                                {TOOL_STATUS_LABELS[tool.status]}
                              </span>
                            )}
                            {jobId && <span className="mono stage-status-note">#{jobId.slice(0, 8)}</span>}
                          </div>
                          <div className="chips-row">
                            {renderTraceJump("查看后台任务 →", jobTraceId)}
                            {renderTraceJump("查看回调发言 →", callbackTraceId)}
                          </div>
                        </div>
                        <pre className="code-block" style={{ marginTop: 6 }}>{tool.text}</pre>
                      </div>
                    );
                  })}
                </div>
              </div>
            )}

            {(rawPreview || replyPreview) && (
              <div className="raw-vs-parsed-grid">
                {rawPreview && (
                  <div>
                    <div className="kv-label" style={{ marginBottom: 4 }}>模型原始输出</div>
                    <pre className="code-block">{rawPreview}</pre>
                  </div>
                )}
                <div>
                  <div className="kv-label" style={{ marginBottom: 4 }}>解析后待发正文</div>
                  <pre className="code-block">{replyPreview || "（无正文输出）"}</pre>
                </div>
              </div>
            )}

            <div className="kv-grid">
              <Kv label="解析动作" value={actionLabel} mono />
              <Kv label="最高二元组相似度" value={`${sim.toFixed(3)} / ${threshold.toFixed(2)}`} mono />
              {d.target_msg_id ? (
                <Kv label="表情目标" value={`m${String(d.target_msg_id)}`} mono />
              ) : null}
              {d.emoji_id ? <Kv label="表情 ID" value={emojiLabel(d.emoji_id)} /> : null}
              {asBool(d.forced_reply) && (
                <Kv label="必回处理" value={
                  d.forced_reply_fallback ? "已采用兜底回复" : d.forced_reply_retried ? "已重新生成" : "正常生成"
                } />
              )}
            </div>
            <div>
              <div className="kv-label">
                与最近 2 条 Bot 发言的 Jaccard 相似度（竖线为拦截阈值 {threshold.toFixed(2)}）
              </div>
              <div className="progress-track">
                <div
                  className={`progress-fill ${sim > threshold ? "warn" : ""}`}
                  style={{ width: `${Math.min(100, sim * 100)}%` }}
                />
                <div className="threshold-mark" style={{ left: `${threshold * 100}%` }} />
              </div>
            </div>
          </>
        );
      }

      case "L3_stale_check": {
        if (step.status === "skipped") {
          return (
            <div className="kv-grid">
              <Kv label="状态" value="已跳过" />
              <Kv label="原因" value={reasonLabel(d.skip_reason || "")} />
            </div>
          );
        }
        const delta = asNumber(d.delta) ?? 0;
        const directMax = asNumber(d.direct_max_delta) ?? 1;
        const replyMax = asNumber(d.reply_max_delta) ?? 5;
        const act = asString(d.action);
        const replyReference = asString(d.explicit_reply_reference);
        return (
          <>
            <div className="kv-grid">
              <Kv label="触发时序号 trigger_seq" value={asNumber(d.trigger_seq) ?? "—"} mono />
              <Kv label="发送前序号 current_seq" value={asNumber(d.current_seq) ?? "—"} mono />
              <Kv label="期间新消息增量 Δ" value={delta} mono />
              <Kv label="过期校验裁决" value={OUTCOME_LABELS[act] || act || "—"} />
              <Kv
                label="挂载引用目标"
                value={d.reply_to_msg_id ? String(d.reply_to_msg_id) : "无"}
                mono
              />
              {replyReference && <Kv label="L2 指定引用" value={replyReference} mono />}
            </div>
            <div className="stale-zones">
              <div className="stale-zone" data-active={delta <= directMax}>
                <div>安静区 · Δ ≤ {directMax}</div>
                <div style={{ fontSize: "0.75rem", marginTop: 2 }}>默认直接发送正文</div>
              </div>
              <div className="stale-zone" data-active={delta > directMax && delta <= replyMax}>
                <div>被顶起 · {directMax + 1} ≤ Δ ≤ {replyMax}</div>
                <div style={{ fontSize: "0.75rem", marginTop: 2 }}>默认引用触发消息</div>
              </div>
              <div className="stale-zone" data-active={delta > replyMax} data-drop="true">
                <div>已过时 · Δ &gt; {replyMax}</div>
                <div style={{ fontSize: "0.75rem", marginTop: 2 }}>静默吞咽丢弃</div>
              </div>
            </div>
          </>
        );
      }

      case "dispatch": {
        if (step.status === "skipped") {
          return <div className="note">本轮未触发外部 OneBot 发送动作。</div>;
        }
        const act = asString(d.action);
        const mediaPath = asString(d.media_relpath);
        const messageIds = asStringArray(d.message_ids);
        const planned = asNumber(d.planned_bubbles);
        const confirmed = asNumber(d.sent_bubbles);
        return (
          <>
            <div className="kv-grid">
              <Kv label="最终派发动作" value={OUTCOME_LABELS[act] || act || "—"} />
              <Kv label="决策来源" value={asString(d.source) || "—"} />
              {confirmed !== null && (planned !== null || confirmed > 1) && (
                <Kv label="确认发送的气泡" value={planned === null ? String(confirmed) : `${confirmed} / ${planned}`} mono />
              )}
              {!hasIndividualSends && (messageIds.length > 0 ? (
                <Kv label="OneBot 回执 ID" value={messageIds.map((id) => `m${id}`).join("、")} mono />
              ) : d.message_id ? (
                <Kv label="OneBot 回执 ID" value={`m${String(d.message_id)}`} mono />
              ) : null)}
              {!hasIndividualSends && d.reply_to_msg_id ? (
                <Kv label="引用消息 ID" value={`m${String(d.reply_to_msg_id)}`} mono />
              ) : null}
              {d.target_msg_id ? (
                <Kv label="表情目标 ID" value={`m${String(d.target_msg_id)}`} mono />
              ) : null}
              {d.emoji_id ? <Kv label="表情 ID" value={emojiLabel(d.emoji_id)} /> : null}
            </div>
            {mediaPath && (
              <figure className="dispatch-preview">
                <WorkspaceImage
                  key={`${trace.bot_id}:${mediaPath}`}
                  api={api}
                  botId={trace.bot_id}
                  relPath={mediaPath}
                  alt={asString(d.media_kind) === "sticker" ? "已派发表情包" : "已派发图片"}
                />
                <figcaption>{asString(d.media_kind) === "sticker" ? "表情包" : "图片"} · {mediaPath}</figcaption>
              </figure>
            )}
            {!hasIndividualSends && asString(d.sent_preview) && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>已发送群聊正文</div>
                <pre className="code-block">{asString(d.sent_preview)}</pre>
              </div>
            )}
            {renderSubmittedJobs(asRecords(d.submitted_jobs), "已派发的后台工具任务")}
          </>
        );
      }

      case "tool_job": {
        const tool = asString(d.tool);
        const jobId = asString(d.job_id);
        const summary = asString(d.summary);
        const reqText = asString(d.request_text) || trace.input_preview;
        const originTraceId = asString(d.origin_trace_id);
        const callbackTraceId = asString(d.callback_trace_id) || (jobId ? `${jobId}-callback` : "");
        const deliverable =
          d.deliverable && typeof d.deliverable === "object" && !Array.isArray(d.deliverable)
            ? (d.deliverable as Record<string, unknown>)
            : {};
        const artworkPath = asString(deliverable.artwork_path);
        const tags = asStringArray(deliverable.tags);
        const sources = asStringArray(deliverable.sources);
        return (
          <>
            <div className="stage-focus-banner">
              <div className="stage-focus-title">
                <strong>{TOOL_LABELS[tool] ?? (tool || "后台任务")} · {OUTCOME_LABELS[trace.outcome] ?? trace.outcome}</strong>
                {jobId && <span className="badge mono">#{jobId.slice(0, 8)}</span>}
                {asNumber(deliverable.attempts) !== null && (
                  <span className="badge mono">生成 {asNumber(deliverable.attempts)} 次</span>
                )}
              </div>
              <div className="chips-row" style={{ marginTop: 6 }}>
                {renderTraceJump("← 查看触发消息", originTraceId)}
                {renderTraceJump("查看回调发言 →", callbackTraceId)}
              </div>
            </div>

            <div className="kv-grid">
              <Kv label="工具类型" value={TOOL_LABELS[tool] ?? (tool || "—")} />
              <Kv label="任务 ID" value={jobId || "—"} mono />
              <Kv label="来源消息" value={asString(d.origin_msg_id) || trace.msg_id ? `m${asString(d.origin_msg_id) || trace.msg_id}` : "—"} mono />
              <Kv label="总耗时" value={formatMs(trace.total_latency_ms)} mono />
              {asString(d.error_type) && <Kv label="错误类型" value={asString(d.error_type)} mono />}
            </div>

            {reqText && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>任务需求</div>
                <pre className="code-block">{reqText}</pre>
              </div>
            )}

            {summary && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>任务结果摘要</div>
                <pre className="code-block">{summary}</pre>
              </div>
            )}

            {artworkPath && (
              <figure className="dispatch-preview">
                <WorkspaceImage
                  key={`${trace.bot_id}:${artworkPath}`}
                  api={api}
                  botId={trace.bot_id}
                  relPath={artworkPath}
                  alt={asString(deliverable.caption) || "生成的画作"}
                />
                <figcaption>
                  {asString(deliverable.caption) ? `${asString(deliverable.caption)} · ` : ""}
                  {artworkPath}
                </figcaption>
              </figure>
            )}

            {tags.length > 0 && (
              <div className="chips-row">
                {tags.map((tag) => <span key={tag} className="badge">{tag}</span>)}
              </div>
            )}

            {asString(deliverable.creative_notes) && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>画师创作说明</div>
                <pre className="code-block">{asString(deliverable.creative_notes)}</pre>
              </div>
            )}

            {asString(deliverable.review_notes) && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>VLM 自审记录</div>
                <pre className="code-block">{asString(deliverable.review_notes)}</pre>
              </div>
            )}

            {sources.length > 0 && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>参考来源 ({sources.length})</div>
                <ul className="check-list">
                  {sources.map((src, i) => <li key={i} className="check-row mono">{src}</li>)}
                </ul>
              </div>
            )}

            {asString(deliverable.caveats) && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>限定条件 / 备注</div>
                <pre className="code-block">{asString(deliverable.caveats)}</pre>
              </div>
            )}
          </>
        );
      }

      case "callback_context": {
        const tool = asString(d.tool);
        const jobId = asString(d.job_id);
        const artworkPath = asString(d.artwork_path);
        return (
          <>
            <div className="stage-focus-banner">
              <div className="stage-focus-title">
                <strong>组装 {TOOL_LABELS[tool] ?? tool} 回调上下文</strong>
                <span className="badge mono">
                  {asNumber(d.turns) ?? "—"} 轮 · {asNumber(d.estimated_usage)?.toLocaleString() ?? "—"} tok
                </span>
              </div>
              <div className="chips-row" style={{ marginTop: 6 }}>
                {renderTraceJump("← 查看触发消息", asString(d.origin_trace_id))}
                {renderTraceJump("← 查看后台任务", asString(d.job_trace_id) || (jobId ? `${jobId}-job` : ""))}
              </div>
            </div>
            <div className="kv-grid">
              <Kv label="任务 ID" value={jobId || "—"} mono />
              <Kv label="任务状态" value={OUTCOME_LABELS[asString(d.job_status)] ?? (asString(d.job_status) || "—")} />
              <Kv label="附带视觉图" value={`${asNumber(d.image_count) ?? 0} 张`} mono />
              <Kv label="来源消息" value={asString(d.origin_msg_id) ? `m${asString(d.origin_msg_id)}` : "—"} mono />
            </div>
            {asString(d.result_summary) && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>带入的任务结果摘要</div>
                <pre className="code-block">{asString(d.result_summary)}</pre>
              </div>
            )}
            {artworkPath && (
              <figure className="dispatch-preview">
                <WorkspaceImage
                  key={`${trace.bot_id}:${artworkPath}`}
                  api={api}
                  botId={trace.bot_id}
                  relPath={artworkPath}
                  alt="待回调发送的作品"
                />
                <figcaption>待发作品 · {artworkPath}</figcaption>
              </figure>
            )}
          </>
        );
      }

      case "callback_llm": {
        const rawPreview = asString(d.raw_output_preview);
        const replyPreview = asString(d.reply_preview);
        return (
          <>
            <div className="stage-focus-banner">
              <div className="stage-focus-title">
                <strong>回调主模型生成 · {asString(d.model) || asString(d.model_slot) || "chat"}</strong>
                <span className="badge mono">
                  输入 {asNumber(d.prompt_tokens)?.toLocaleString() ?? "—"} / 输出 {asNumber(d.completion_tokens)?.toLocaleString() ?? "—"} tok
                </span>
              </div>
            </div>
            {(rawPreview || replyPreview) && (
              <div className="raw-vs-parsed-grid">
                {rawPreview && (
                  <div>
                    <div className="kv-label" style={{ marginBottom: 4 }}>模型原始输出</div>
                    <pre className="code-block">{rawPreview}</pre>
                  </div>
                )}
                <div>
                  <div className="kv-label" style={{ marginBottom: 4 }}>解析后待发正文</div>
                  <pre className="code-block">{replyPreview || "（无文本正文，仅发图）"}</pre>
                </div>
              </div>
            )}
            <div className="kv-grid">
              <Kv label="实际模型" value={asString(d.model) || "—"} mono />
              <Kv label="配置槽位" value={asString(d.model_slot) || "chat"} mono />
              <Kv label="输出字符数" value={asNumber(d.output_chars) ?? "—"} mono />
              <Kv label="模型耗时" value={formatMs(asNumber(d.llm_latency_ms))} mono />
            </div>
          </>
        );
      }

      case "callback_dispatch":
      case "tool_callback": {
        const tool = asString(d.tool);
        const jobId = asString(d.job_id);
        const mediaPath = asString(d.media_relpath);
        const messageIds = asStringArray(d.message_ids);
        return (
          <>
            <div className="stage-focus-banner">
              <div className="stage-focus-title">
                <strong>{TOOL_LABELS[tool] ?? (tool || "工具")}回调 · {OUTCOME_LABELS[trace.outcome] ?? trace.outcome}</strong>
                {asNumber(d.prompt_tokens) !== null && (
                  <span className="badge mono">
                    输入 {asNumber(d.prompt_tokens)?.toLocaleString()} / 输出 {asNumber(d.completion_tokens)?.toLocaleString() ?? "—"} tok
                  </span>
                )}
              </div>
              <div className="chips-row" style={{ marginTop: 6 }}>
                {renderTraceJump("← 查看触发消息", asString(d.origin_trace_id))}
                {renderTraceJump("← 查看后台任务", asString(d.job_trace_id) || (jobId ? `${jobId}-job` : ""))}
              </div>
            </div>
            <div className="kv-grid">
              <Kv label="任务 ID" value={jobId || "—"} mono />
              <Kv label="工具类型" value={TOOL_LABELS[tool] ?? (tool || "—")} />
              {asString(d.model) && <Kv label="回调模型" value={asString(d.model)} mono />}
              {asNumber(d.delta) !== null && <Kv label="期间群消息增量 Δ" value={asNumber(d.delta) ?? 0} mono />}
              {!hasIndividualSends && (messageIds.length > 0 ? (
                <Kv label="OneBot 回执 ID" value={messageIds.map((id) => `m${id}`).join("、")} mono />
              ) : d.message_id ? (
                <Kv label="OneBot 回执 ID" value={`m${String(d.message_id)}`} mono />
              ) : null)}
              {d.reply_to_msg_id ? <Kv label="引用原消息" value={`m${String(d.reply_to_msg_id)}`} mono /> : null}
            </div>
            {mediaPath && (
              <figure className="dispatch-preview">
                <WorkspaceImage
                  key={`${trace.bot_id}:${mediaPath}`}
                  api={api}
                  botId={trace.bot_id}
                  relPath={mediaPath}
                  alt="回调发送的图片"
                />
                <figcaption>回调图片 · {mediaPath}</figcaption>
              </figure>
            )}
            {!hasIndividualSends && asString(d.sent_preview) && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>已发送回调正文</div>
                <pre className="code-block">{asString(d.sent_preview)}</pre>
              </div>
            )}
          </>
        );
      }

      default: {
        if (isSubagentLlmStage(step.stage, d)) {
          const turn = asNumber(d.turn);
          const contentPreview = asString(d.content_preview);
          const toolCalls = asStringArray(d.tool_calls);
          const toolCallDetails = asRecords(d.tool_call_details);
          return (
            <>
              <div className="stage-focus-banner">
                <div className="stage-focus-title">
                  <strong>
                    {turn ? `第 ${turn} 轮子代理决策` : "子代理模型决策"}
                    {asString(d.model) ? ` · ${asString(d.model)}` : ""}
                  </strong>
                  <span className="badge mono">
                    输入 {asNumber(d.prompt_tokens)?.toLocaleString() ?? "—"} / 输出 {asNumber(d.completion_tokens)?.toLocaleString() ?? "—"} tok
                  </span>
                </div>
              </div>
              <div className="kv-grid">
                <Kv label="轮次" value={turn ?? "—"} mono />
                <Kv label="模型" value={asString(d.model) || "—"} mono />
                <Kv label="发起工具调用" value={toolCalls.length > 0 ? toolCalls.join("、") : "无（仅文本回复）"} mono />
                <Kv label="本轮耗时" value={formatMs(step.latency_ms)} mono />
              </div>
              {contentPreview && (
                <div>
                  <div className="kv-label" style={{ marginBottom: 4 }}>模型思考 / 正文输出</div>
                  <pre className="code-block">{contentPreview}</pre>
                </div>
              )}
              {toolCallDetails.length > 0 && (
                <div className="section-box">
                  <div className="kv-label" style={{ marginBottom: 6 }}>本轮发起的工具调用 ({toolCallDetails.length})</div>
                  <div className="tool-call-list">
                    {toolCallDetails.map((call, idx) => {
                      const callName = asString(call.name);
                      const args = call.arguments && typeof call.arguments === "object"
                        ? (call.arguments as Record<string, unknown>)
                        : null;
                      return (
                        <div key={`${callName}-${idx}`} className="tool-call-card">
                          <div className="tool-call-head">
                            <span className="badge info-blue mono">{callName}</span>
                            {args && typeof args.width === "number" && typeof args.height === "number" && (
                              <span className="badge mono">{args.width}×{args.height}</span>
                            )}
                          </div>
                          {args && typeof args.prompt === "string" && (
                            <div style={{ marginTop: 6 }}>
                              <div className="kv-label">绘图提示词 Prompt</div>
                              <pre className="code-block">{args.prompt}</pre>
                            </div>
                          )}
                          {args && typeof args.rationale === "string" && args.rationale && (
                            <p className="stage-status-note" style={{ marginTop: 4 }}>构思：{args.rationale}</p>
                          )}
                          {args && (
                            <details className="section-box" style={{ marginTop: 6 }} open={typeof args.prompt !== "string"}>
                              <summary>工具参数 JSON</summary>
                              <pre className="code-block">{prettyJson(args)}</pre>
                            </details>
                          )}
                        </div>
                      );
                    })}
                  </div>
                </div>
              )}
            </>
          );
        }

        if (isSubagentToolStage(step.stage, d)) {
          const turn = asNumber(d.turn);
          const name = asString(d.name);
          const args = d.arguments && typeof d.arguments === "object" && !Array.isArray(d.arguments)
            ? (d.arguments as Record<string, unknown>)
            : null;
          const deliverable =
            d.deliverable_payload && typeof d.deliverable_payload === "object" && !Array.isArray(d.deliverable_payload)
              ? (d.deliverable_payload as Record<string, unknown>)
              : null;
          const artworkPath = deliverable ? asString(deliverable.artwork_path) : "";
          return (
            <>
              <div className="stage-focus-banner">
                <div className="stage-focus-title">
                  <strong>{turn ? `第 ${turn} 轮工具` : "子代理工具"} · {name || "tool"}</strong>
                  {asBool(d.deliverable) && <span className="badge ok">已提交最终交付</span>}
                  {asNumber(d.image_count) ? <span className="badge info-blue">回传视觉图 ×{asNumber(d.image_count)}</span> : null}
                </div>
              </div>
              <div className="kv-grid">
                <Kv label="工具名" value={name || "—"} mono />
                <Kv label="轮次" value={turn ?? "—"} mono />
                <Kv label="执行耗时" value={formatMs(step.latency_ms)} mono />
                {asString(d.error_type) && <Kv label="异常类型" value={asString(d.error_type)} mono />}
              </div>
              {args && typeof args.prompt === "string" && (
                <div>
                  <div className="kv-label" style={{ marginBottom: 4 }}>
                    绘图提示词 Prompt
                    {typeof args.width === "number" && typeof args.height === "number" ? ` (${args.width}×${args.height})` : ""}
                  </div>
                  <pre className="code-block">{args.prompt}</pre>
                </div>
              )}
              {args && typeof args.rationale === "string" && args.rationale && (
                <div>
                  <div className="kv-label" style={{ marginBottom: 4 }}>构思说明</div>
                  <pre className="code-block">{args.rationale}</pre>
                </div>
              )}
              {args && typeof args.review_notes === "string" && args.review_notes && (
                <div>
                  <div className="kv-label" style={{ marginBottom: 4 }}>VLM 自审意见</div>
                  <pre className="code-block">{args.review_notes}</pre>
                </div>
              )}
              {args && (
                <details className="section-box" open={typeof args.prompt !== "string" && typeof args.review_notes !== "string"}>
                  <summary>输入参数 JSON</summary>
                  <pre className="code-block">{prettyJson(args)}</pre>
                </details>
              )}
              {artworkPath && (
                <figure className="dispatch-preview">
                  <WorkspaceImage
                    key={`${trace.bot_id}:${artworkPath}`}
                    api={api}
                    botId={trace.bot_id}
                    relPath={artworkPath}
                    alt={deliverable ? asString(deliverable.caption) || "交付作品" : "交付作品"}
                  />
                  <figcaption>交付画作 · {artworkPath}</figcaption>
                </figure>
              )}
              {asString(d.output_preview) && (
                <div>
                  <div className="kv-label" style={{ marginBottom: 4 }}>工具返回内容</div>
                  <pre className="code-block">{asString(d.output_preview)}</pre>
                </div>
              )}
            </>
          );
        }

        return memoryMetrics[step.stage]
          ? <BackgroundDetails step={step} groupNames={groupNames} />
          : <pre className="code-block">{prettyJson(d)}</pre>;
      }
    }
  };

  return (
    <div className="panel stage-details-panel">
      <div className="panel-header stage-detail-heading">
        <div className="stage-heading-main">
          <h2 className="panel-title">
            <Layers size={15} />
            <span className="mono">{meta.code}</span>
            <span>{meta.title}</span>
          </h2>
          <span className={`badge ${step.status}`}>{({ ok: "完成", error: "失败", skipped: "跳过", filtered: "结束" })[step.status]}</span>
        </div>
        <button
          type="button"
          className="ghost"
          onClick={() => setShowRaw((prev) => !prev)}
        >
          <Code2 size={14} />
          {showRaw ? "结构化视图" : "阶段 JSON"}
        </button>
      </div>
      <div className="stage-detail-body">
        {(step.status === "error" || (step.stage === "L1b_model_gate" && !!d.error_type)) &&
          <div className="stage-warning" role="alert">
            {stepErrorSummary(step)}
            {typeof d.error_detail === "string" && d.error_detail &&
              <pre className="code-block stage-error-detail" aria-label="原始报错">{d.error_detail}</pre>}
          </div>}
        {showRaw ? (
          <pre className="code-block">{prettyJson(step)}</pre>
        ) : (
          renderStructured()
        )}
        {children}
      </div>
    </div>
  );
}
