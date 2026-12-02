import { useId, useState } from "react";
import type { KeyboardEvent } from "react";
import type { ContextTurn, RequestContext } from "../types";
import { prettyJson } from "../utils";

interface ContextInspectorProps {
  context: RequestContext;
  label: string;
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

export function ContextInspector({ context, label }: ContextInspectorProps) {
  const id = useId();
  const [selected, setTab] = useState<TabKey>("system");
  const sections = Array.isArray(context.system_sections)
    ? context.system_sections.filter((section) => section?.content?.trim()) : [];
  const zones = Array.isArray(context.zones) ? context.zones.filter((zone) => zone?.content?.trim()) : [];
  const turns = Array.isArray(context.turns)
    ? context.turns.filter((turn) => typeof turn?.content === "string") : [];
  const hasStageTail = turns.some((turn) => turn.stage_tail);
  const tools = Array.isArray(context.attached_tools) ? context.attached_tools : [];
  const tabs: { key: TabKey; label: string }[] = [];
  if (zones.length || sections.length) {
    tabs.push({ key: "system", label: zones.length ? "KV 上下文分区" : `系统提示分段 (${sections.length})` });
  }
  tabs.push({ key: "turns", label: `对话轮次 (${turns.length})` });
  if (tools.length) tabs.push({ key: "tools", label: `挂载工具 (${tools.length})` });
  const tab = tabs.some((item) => item.key === selected) ? selected : "turns";
  const total = context.total_tokens;
  const budget = context.budget_tokens;
  const nearBudget = budget != null && total != null && budget > 0 && total / budget > 0.85;

  function handleTabKey(event: KeyboardEvent<HTMLDivElement>) {
    const current = tabs.findIndex((item) => item.key === tab);
    let next: number;
    switch (event.key) {
      case "ArrowLeft": next = (current + tabs.length - 1) % tabs.length; break;
      case "ArrowRight": next = (current + 1) % tabs.length; break;
      case "Home": next = 0; break;
      case "End": next = tabs.length - 1; break;
      default: return;
    }
    event.preventDefault();
    event.currentTarget.querySelectorAll<HTMLButtonElement>('[role="tab"]')[next]?.focus();
    setTab(tabs[next].key);
  }

  return (
    <section className="panel context-inspector" aria-label={label}>
      <div className="ctx-toolbar">
        <div className="ctx-tabs" role="tablist" aria-label="上下文视图" onKeyDown={handleTabKey}>
          {tabs.map(({ key, label: tabLabel }) => (
            <button
              key={key}
              id={`${id}-${key}`}
              type="button"
              role="tab"
              className="ctx-tab"
              aria-selected={tab === key}
              aria-controls={`${id}-body`}
              tabIndex={tab === key ? 0 : -1}
              onClick={() => setTab(key)}
            >
              {tabLabel}
            </button>
          ))}
        </div>
        <div className="ctx-estimate tabular">
          <span data-near-budget={nearBudget} title={nearBudget ? "用量已超过预算的 85%" : undefined}>
            估算 {total !== undefined ? total.toLocaleString() : "—"}
            {budget ? ` / ${budget.toLocaleString()}` : ""} tok
          </span>
          {context.tool_tokens ? <span>工具 {context.tool_tokens.toLocaleString()} tok</span> : null}
        </div>
      </div>

      <div className="ctx-body" id={`${id}-body`} role="tabpanel" aria-labelledby={`${id}-${tab}`} tabIndex={0}>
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
    </section>
  );
}
