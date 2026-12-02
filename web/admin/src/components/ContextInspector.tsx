import { useState } from "react";
import type { ContextTurn, RequestContext } from "../types";
import { prettyJson } from "../utils";

interface ContextInspectorProps {
  context: RequestContext;
  title?: string;
}

const ZONE_NAMES = {
  A: "Zone A · 静态系统头",
  B: "Zone B · Epoch 摘要",
  C: "Zone C · M0 对话历史",
  D1: "Zone D-1 · L1-b 与 L2 共用 M1 工作台",
  D2: "Zone D-2 · 阶段尾注",
};

type TabKey = "system" | "turns" | "tools";

function TurnList({ turns }: { turns: ContextTurn[] }) {
  return (
    <div className="context-turns">
      {turns.map((turn, index) => (
        <div key={index} className={`turn-card ${turn.role}`}>
          <div className="turn-card-head">
            <span className={`badge ${turn.role === "assistant" ? "accent" : ""}`}>{turn.role}</span>
            {turn.stage_tail && <span>阶段尾注</span>}
            <span className="mono">
              {typeof turn.tokens === "number" ? `${turn.tokens} tok` : ""}
              {turn.image_count ? ` · ${turn.image_count} 张图片` : ""}
            </span>
          </div>
          <pre>{turn.content}</pre>
        </div>
      ))}
    </div>
  );
}

export function ContextInspector({ context, title = "主模型完整请求 Context" }: ContextInspectorProps) {
  const [selected, setTab] = useState<TabKey>("system");
  const sections = Array.isArray(context.system_sections)
    ? context.system_sections.filter((section) => section?.content?.trim()) : [];
  const zones = Array.isArray(context.zones) ? context.zones.filter((zone) => zone?.content?.trim()) : [];
  const turns = Array.isArray(context.turns)
    ? context.turns.filter((turn) => typeof turn?.content === "string") : [];
  const hasStageTail = turns.some((turn) => turn.stage_tail);
  const tools = Array.isArray(context.attached_tools) ? context.attached_tools : [];
  const hasSystemTab = zones.length > 0 || sections.length > 0;
  const tab = (selected === "system" && !hasSystemTab) || (selected === "tools" && !tools.length)
    ? "turns" : selected;
  const total = context.total_tokens;
  const budget = context.budget_tokens;
  const ratio = total && budget ? Math.min(100, (total / budget) * 100) : 0;

  return (
    <div className="panel">
      <div className="panel-header">
        <div className="panel-title">{title}</div>
        <div className="chips-row">
          <span className="badge mono">
            估算 {total !== undefined ? total.toLocaleString() : "—"} tok
            {budget ? ` / ${budget.toLocaleString()}` : ""}
          </span>
          {context.tool_tokens ? (
            <span className="badge info-blue mono">工具 {context.tool_tokens} tok</span>
          ) : null}
        </div>
      </div>

      {budget ? (
        <div style={{ padding: "0.6rem 1rem 0.25rem" }}>
          <div className="progress-track">
            <div
              className={`progress-fill ${ratio > 85 ? "warn" : ""}`}
              style={{ width: `${ratio}%` }}
            />
          </div>
        </div>
      ) : null}

      <div className="ctx-tabs" role="tablist">
        {hasSystemTab && <button
          type="button"
          role="tab"
          className="ctx-tab"
          aria-selected={tab === "system"}
          onClick={() => setTab("system")}
        >
          {zones.length ? "KV 上下文分区" : `系统提示分段 (${sections.length})`}
        </button>}
        <button
          type="button"
          role="tab"
          className="ctx-tab"
          aria-selected={tab === "turns"}
          onClick={() => setTab("turns")}
        >
          对话轮次 ({turns.length})
        </button>
        {tools.length > 0 && <button
          type="button"
          role="tab"
          className="ctx-tab"
          aria-selected={tab === "tools"}
          onClick={() => setTab("tools")}
        >
          挂载工具 ({tools.length})
        </button>}
      </div>

      <div className="ctx-body">
        {tab === "system" && zones.length > 0 && (
          <>
            {context.gate_reason && <div className="note context-gate-reason">
              <strong>L1-b 门控提示 (gate_reason)</strong>
              <p>{context.gate_reason}</p>
            </div>}
            <div className="context-zones">
              {zones.map(zone => (
                <details key={zone.zone} className="section-box context-zone" data-zone={zone.zone} open>
                  <summary>{ZONE_NAMES[zone.zone]}{typeof zone.tokens === "number" && ` · ${zone.tokens} tok`}</summary>
                  {zone.zone === "C"
                    ? <TurnList turns={turns.filter((turn, index) =>
                        !turn.stage_tail && (hasStageTail || index < turns.length - 1)
                      )} />
                    : <pre className="code-block">{zone.content}</pre>}
                </details>
              ))}
            </div>
          </>
        )}
        {tab === "system" && zones.length === 0 && (
          <>
            {sections.length === 0 ? (
              <div className="empty-state">无系统分段。</div>
            ) : (
              sections.map((section, idx) => {
                if (section.name === "memory" && section.content) {
                  const blocks = section.content
                    .split(/\n\n(?=(?:历史对话摘要|群友画像|相关事件笔记|活跃线程板|近期见闻|可分享的图片)\n)/)
                    .filter((part) => part.includes("\n"));
                  if (blocks.length > 0) {
                    return (
                      <div key={`${section.name}-${idx}`} style={{ display: "grid", gap: "0.55rem" }}>
                        {blocks.map((entry, bIdx) => {
                          const nl = entry.indexOf("\n");
                          const heading = entry.slice(0, nl);
                          const content = entry.slice(nl + 1);
                          return (
                            <details key={bIdx} className="section-box">
                              <summary>{heading}</summary>
                              <pre className="code-block" style={{ marginTop: "0.5rem" }}>
                                {content}
                              </pre>
                            </details>
                          );
                        })}
                      </div>
                    );
                  }
                }
                return (
                  <details
                    key={`${section.name}-${idx}`}
                    className="section-box"
                    open={["system_rules", "persona", "system"].includes(section.name)}
                  >
                    <summary>
                      <span className="mono">{section.name}</span>
                      {typeof section.tokens === "number" ? (
                        <span
                          className="mono"
                          style={{ marginLeft: 8, fontWeight: 400, color: "var(--ink-muted)" }}
                        >
                          ({section.tokens} tok)
                        </span>
                      ) : null}
                    </summary>
                    <pre className="code-block" style={{ marginTop: "0.5rem" }}>
                      {section.content || "（空）"}
                    </pre>
                  </details>
                );
              })
            )}
            {context.reminder && (
              <details className="section-box" open>
                <summary className="mono">&lt;system-reminder&gt;（附加在末尾 user 轮次）</summary>
                <pre className="code-block" style={{ marginTop: "0.5rem" }}>
                  {context.reminder}
                </pre>
              </details>
            )}
          </>
        )}

        {tab === "turns" && (
          <>
            {turns.length === 0 ? (
              <div className="empty-state">无对话轮次。</div>
            ) : (
              <TurnList turns={turns} />
            )}
          </>
        )}

        {tab === "tools" && <pre className="code-block">{prettyJson(tools)}</pre>}
      </div>
    </div>
  );
}
