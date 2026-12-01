import { useState } from "react";
import { Code2, Layers } from "lucide-react";
import type { ApiClient } from "../api";
import type { PipelineStep } from "../types";
import { STAGE_META, emojiLabel, formatMs, prettyJson, reasonLabel, OUTCOME_LABELS } from "../utils";
import { WorkspaceImage } from "./WorkspaceImage";

interface StageDetailPanelProps {
  step: PipelineStep;
  api: ApiClient;
  botId: string;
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

function Kv({ label, value, mono = false }: { label: string; value: string | number; mono?: boolean }) {
  return (
    <div className="kv-item">
      <div className="kv-label">{label}</div>
      <div className={`kv-val ${mono ? "mono" : ""}`}>{value}</div>
    </div>
  );
}

export function StageDetailPanel({ step, api, botId }: StageDetailPanelProps) {
  const [showRaw, setShowRaw] = useState(false);
  const meta = STAGE_META[step.stage] ?? {
    code: step.stage,
    title: step.stage,
    subtitle: "",
  };
  const d = step.detail || {};

  const renderStructured = () => {
    if (step.status === "error") {
      return (
        <div className="kv-grid">
          <Kv label="异常类型" value={asString(d.error_type) || "UnknownError"} mono />
          <Kv label="失败前耗时" value={formatMs(step.latency_ms)} mono />
        </div>
      );
    }

    switch (step.stage) {
      case "L0_ingest": {
        const buf = asNumber(d.buffer_size);
        const cap = asNumber(d.ring_buffer_limit);
        const debounceMs = asNumber(d.debounce_wait_ms);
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
              <Kv label="防抖等待耗时" value={debounceMs !== null ? formatMs(debounceMs) : "—"} mono />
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
        const energy = asNumber(d.energy);
        const energyMax = asNumber(d.energy_max);
        const minCost = asNumber(d.min_energy_cost);
        const cooldown = asNumber(d.cooldown_seconds);
        const sinceLast = asNumber(d.since_last_reply_s);
        const peerTurns = asNumber(d.peer_bot_turns);
        const peerMax = asNumber(d.peer_bot_max_turns);
        const reason = asString(d.reason);
        const fsmState = asString(d.fsm_state);

        const checks = [
          ...(fsmState ? [{
            name: "Bot 作息",
            detail: fsmState,
            pass: reason !== "fsm_sleeping",
          }] : []),
          {
            name: "触发模式 / 直接提及",
            detail: `${asString(d.trigger_mode) || "mention_only"} · addresses_bot=${String(Boolean(d.addresses_bot))}`,
            pass: reason !== "mention_only" && reason !== "not_addressed",
          },
          {
            name: "群精力值检查",
            detail: d.gate_enabled
              ? `${energy ?? "—"} / ${energyMax ?? "—"}（最低消耗 ${minCost ?? "—"}）`
              : "未启用精力限制（gate.enabled=false）",
            pass: reason !== "low_energy",
          },
          {
            name: "发言冷却检查",
            detail:
              cooldown !== null
                ? `间隔 ${sinceLast !== null ? `${sinceLast}s` : "首次发言"} / 冷却阈值 ${cooldown}s`
                : "—",
            pass: reason !== "cooldown",
          },
          {
            name: "同群同伴 Bot 轮次",
            detail:
              peerTurns !== null && peerMax !== null ? `已连续 ${peerTurns} / 上限 ${peerMax}` : "—",
            pass: reason !== "peer_bot_limit",
          },
        ];

        return (
          <>
            <div className="kv-grid">
              <Kv label="规则裁决" value={asBool(d.allowed) ? "放行（PASS）" : "拦截（FILTERED）"} />
              <Kv label="裁决理由" value={reasonLabel(reason)} />
              {energy !== null && energyMax !== null && (
                <Kv label="当前群精力" value={`${energy} / ${energyMax}`} mono />
              )}
            </div>
            {energy !== null && energyMax !== null && energyMax > 0 && (
              <div>
                <div className="kv-label">群精力水位</div>
                <div className="progress-track">
                  <div
                    className={`progress-fill ${reason === "low_energy" ? "warn" : ""}`}
                    style={{ width: `${Math.min(100, (energy / energyMax) * 100)}%` }}
                  />
                </div>
              </div>
            )}
            <div className="check-list">
              {checks.map((c, index) => (
                <div key={c.name} className="check-row" data-pass={c.pass}>
                  <div>
                    <strong>{c.name}</strong>
                    <div style={{ fontSize: "0.78rem", color: "var(--ink-secondary)" }}>{c.detail}</div>
                  </div>
                  <span className={`badge ${reason === "fsm_sleeping" && index > 0 ? "skipped" : c.pass ? "ok" : "filtered"}`}>
                    {reason === "fsm_sleeping" && index > 0 ? "未执行" : c.pass ? "通过" : "命中拦截"}
                  </span>
                </div>
              ))}
            </div>
          </>
        );
      }

      case "L1b_model_gate": {
        if (step.status === "skipped") {
          return (
            <div className="kv-grid">
              <Kv label="状态" value="已跳过" />
              <Kv label="原因" value={reasonLabel(d.skip_reason || "gate_disabled")} />
            </div>
          );
        }
        const needTools = asStringArray(d.need_tools);
        return (
          <>
            <div className="kv-grid">
              <Kv label="初筛动作" value={asString(d.action).toUpperCase() || "—"} mono />
              <Kv label="建议目标消息" value={d.candidate_target ? `m${String(d.candidate_target)}` : "无"} mono />
              <Kv label="建议表情" value={emojiLabel(d.emoji_id)} />
              <Kv label="门控模型槽位" value={asString(d.model_slot) || "—"} mono />
              <Kv label="直接提及直通" value={asBool(d.direct_bypass) ? "是（跳过小模型）" : "否"} />
              <Kv label="活跃线程数" value={asNumber(d.threads_count) ?? "—"} mono />
            </div>
            {asString(d.reason) && (
              <div className="kv-item">
                <div className="kv-label">初筛判断理由</div>
                <div className="kv-val">{asString(d.reason)}</div>
              </div>
            )}
            {needTools.length > 0 && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>初筛请求挂载的工具</div>
                <div className="chips-row">
                  {needTools.map((t) => (
                    <span key={t} className="badge info-blue mono">{t}</span>
                  ))}
                </div>
              </div>
            )}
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
        const notes = asStringArray(d.note_previews);
        const threads = Array.isArray(d.active_threads)
          ? (d.active_threads as Record<string, unknown>[])
          : [];

        return (
          <>
            <div className="kv-grid">
              <Kv label="热缓存状态" value={asBool(d.warm) ? "已命中热缓存" : "未读取热缓存"} />
              <Kv label="滚动摘要" value={asNumber(d.summaries_count) ?? 0} mono />
              <Kv label="群友画像" value={asNumber(d.impressions_count) ?? 0} mono />
              <Kv label="召回笔记" value={asNumber(d.notes_count) ?? 0} mono />
              <Kv label="活跃线程" value={asNumber(d.threads_count) ?? 0} mono />
              <Kv label="命中潜伏灵感" value={asNumber(d.inspiration_count) ?? 0} mono />
              <Kv label="工作区参考文件" value={asNumber(d.workspace_files_count) ?? 0} mono />
              <Kv label="按需挂载工具" value={`${attached.length} / ${enabled.length}`} mono />
            </div>

            {attached.length > 0 && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>本次挂载的工具 Schema</div>
                <div className="chips-row">
                  {attached.map((name) => (
                    <span key={name} className="badge info-blue mono">{name}</span>
                  ))}
                </div>
              </div>
            )}

            {users.length > 0 && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>已注入画像的活跃群友</div>
                <div className="chips-row">
                  {users.map((u) => (
                    <span key={u} className="badge">{u}</span>
                  ))}
                </div>
              </div>
            )}

            {notes.length > 0 && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>召回的事件笔记预览</div>
                <div className="check-list">
                  {notes.map((n, i) => (
                    <div key={i} className="check-row">{n}</div>
                  ))}
                </div>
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
              <Kv label="瞬态指令提醒" value={asBool(d.has_reminder) ? "已注入 <system-reminder>" : "未设置"} />
              <Kv label="允许主脑贴表情" value={asBool(d.enable_react) ? "是" : "否"} />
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
        return (
          <>
            <div className="kv-grid">
              <Kv label="实际模型" value={asString(d.model) || "—"} mono />
              <Kv label="配置槽位" value={asString(d.model_slot) || "chat"} mono />
              <Kv label="上游延迟" value={formatMs(asNumber(d.llm_latency_ms) ?? step.latency_ms)} mono />
              <Kv label="输入 Token" value={asNumber(d.prompt_usage)?.toLocaleString() ?? "—"} mono />
              <Kv label="输出 Token" value={asNumber(d.completion_usage)?.toLocaleString() ?? "—"} mono />
              <Kv label="输出字符数" value={asNumber(d.output_chars) ?? "—"} mono />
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
                        <span className="badge mono">{formatMs(asNumber(result.latency_ms))}</span>
                        {asBool(result.truncated) && <span className="badge filtered">已截断</span>}
                      </div>
                      <p>{asString(result.fact_summary) || asString(result.error_type) || "—"}</p>
                    </li>
                  ))}
                </ul>
              </div>
            )}
            {asString(d.raw_output_preview) && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>主模型原始输出预览</div>
                <pre className="code-block">{asString(d.raw_output_preview)}</pre>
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
        return (
          <>
            <div className="kv-grid">
              <Kv label="解析动作" value={asString(d.action).toUpperCase() || "—"} mono />
              <Kv label="主脑 Veto 沉默" value={asBool(d.vetoed) ? "是（主动放弃发言）" : "否"} />
              <Kv label="防复读拦截" value={asBool(d.repeated) ? "是（相似度超阈值）" : "否"} />
              <Kv label="最高二元组相似度" value={`${sim.toFixed(3)} / ${threshold.toFixed(2)}`} mono />
              {d.target_msg_id ? (
                <Kv label="表情目标" value={`m${String(d.target_msg_id)}`} mono />
              ) : null}
              {d.emoji_id ? <Kv label="表情 ID" value={emojiLabel(d.emoji_id)} /> : null}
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
            {asString(d.reply_preview) && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>通过后处理的待发正文</div>
                <pre className="code-block">{asString(d.reply_preview)}</pre>
              </div>
            )}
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
        return (
          <>
            <div className="kv-grid">
              <Kv label="触发时序号 trigger_seq" value={asNumber(d.trigger_seq) ?? "—"} mono />
              <Kv label="发送前序号 current_seq" value={asNumber(d.current_seq) ?? "—"} mono />
              <Kv label="期间新消息增量 Δ" value={delta} mono />
              <Kv label="过期校验裁决" value={OUTCOME_LABELS[act] || act || "—"} />
              <Kv
                label="挂载引用目标"
                value={d.reply_to_msg_id ? `m${String(d.reply_to_msg_id)}` : "无（直接发送）"}
                mono
              />
            </div>
            <div className="stale-zones">
              <div className="stale-zone" data-active={act === "SEND_DIRECT"}>
                <div>安静区 · Δ ≤ {directMax}</div>
                <div style={{ fontSize: "0.75rem", marginTop: 2 }}>直接发送正文</div>
              </div>
              <div className="stale-zone" data-active={act === "SEND_WITH_REPLY"}>
                <div>被顶起 · {directMax + 1} ≤ Δ ≤ {replyMax}</div>
                <div style={{ fontSize: "0.75rem", marginTop: 2 }}>强制补 QQ 引用回复</div>
              </div>
              <div className="stale-zone" data-active={act === "DROP_STALE"} data-drop="true">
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
        return (
          <>
            <div className="kv-grid">
              <Kv label="最终派发动作" value={OUTCOME_LABELS[act] || act || "—"} />
              <Kv label="决策来源" value={asString(d.source) || "—"} />
              {asNumber(d.sent_bubbles) !== null && (asNumber(d.sent_bubbles) ?? 0) > 1 && (
                <Kv label="拆分发送气泡数" value={String(d.sent_bubbles)} mono />
              )}
              {d.message_id ? <Kv label="OneBot 回执 ID" value={`m${String(d.message_id)}`} mono /> : null}
              {d.reply_to_msg_id ? (
                <Kv label="引用消息 ID" value={`m${String(d.reply_to_msg_id)}`} mono />
              ) : null}
              {d.target_msg_id ? (
                <Kv label="表情目标 ID" value={`m${String(d.target_msg_id)}`} mono />
              ) : null}
              {d.emoji_id ? <Kv label="表情 ID" value={emojiLabel(d.emoji_id)} /> : null}
              {asNumber(d.energy_cost) !== null && (
                <Kv label="本次消耗精力" value={String(d.energy_cost)} mono />
              )}
              {asNumber(d.energy_after) !== null && (
                <Kv label="剩余群精力" value={String(d.energy_after)} mono />
              )}
            </div>
            {mediaPath && (
              <figure className="dispatch-preview">
                <WorkspaceImage
                  key={`${botId}:${mediaPath}`}
                  api={api}
                  botId={botId}
                  relPath={mediaPath}
                  alt={asString(d.media_kind) === "sticker" ? "已派发表情包" : "已派发图片"}
                />
                <figcaption>{asString(d.media_kind) === "sticker" ? "表情包" : "图片"} · {mediaPath}</figcaption>
              </figure>
            )}
            {asString(d.sent_preview) && (
              <div>
                <div className="kv-label" style={{ marginBottom: 4 }}>已发送群聊正文</div>
                <pre className="code-block">{asString(d.sent_preview)}</pre>
              </div>
            )}
          </>
        );
      }

      default:
        return <pre className="code-block">{prettyJson(d)}</pre>;
    }
  };

  return (
    <div className="panel">
      <div className="panel-header">
        <div>
          <div className="panel-title">
            <Layers size={15} />
            <span className="mono">{meta.code}</span>
            <span>{meta.title}</span>
            <span className={`badge ${step.status}`}>{step.status}</span>
            <span className="badge mono">{formatMs(step.latency_ms)}</span>
          </div>
          {meta.subtitle && (
            <div style={{ fontSize: "0.78rem", color: "var(--ink-muted)", marginTop: 2 }}>
              {meta.subtitle}
            </div>
          )}
        </div>
        <button
          type="button"
          className="ghost"
          onClick={() => setShowRaw((prev) => !prev)}
        >
          <Code2 size={14} />
          {showRaw ? "结构化视图" : "原始 JSON"}
        </button>
      </div>
      <div className="stage-detail-body">
        {showRaw ? (
          <pre className="code-block">{prettyJson(step)}</pre>
        ) : (
          renderStructured()
        )}
      </div>
    </div>
  );
}
