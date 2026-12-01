import { useState } from "react";
import type { RequestContext } from "../types";
import { prettyJson } from "../utils";

interface ContextInspectorProps {
  context: RequestContext;
  title?: string;
}

type TabKey = "system" | "turns" | "tools";

export function ContextInspector({ context, title = "主模型完整请求 Context" }: ContextInspectorProps) {
  const [tab, setTab] = useState<TabKey>("system");
  const sections = context.system_sections ?? [];
  const turns = context.turns ?? [];
  const tools = context.attached_tools ?? [];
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
          {context.sample ? <span className="badge warning">示例对话</span> : null}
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
        <button
          type="button"
          role="tab"
          className="ctx-tab"
          aria-selected={tab === "system"}
          onClick={() => setTab("system")}
        >
          系统提示分段 ({sections.length})
        </button>
        <button
          type="button"
          role="tab"
          className="ctx-tab"
          aria-selected={tab === "turns"}
          onClick={() => setTab("turns")}
        >
          对话轮次 ({turns.length})
        </button>
        <button
          type="button"
          role="tab"
          className="ctx-tab"
          aria-selected={tab === "tools"}
          onClick={() => setTab("tools")}
        >
          挂载工具 ({tools.length})
        </button>
      </div>

      <div className="ctx-body">
        {tab === "system" && (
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
              turns.map((turn, idx) => (
                <div
                  key={idx}
                  className={`turn-card ${turn.role === "assistant" ? "assistant" : ""}`}
                >
                  <div className="turn-card-head">
                    <span className={`badge ${turn.role === "assistant" ? "accent" : ""}`}>
                      {turn.role}
                    </span>
                    <span className="mono">
                      #{idx + 1}
                      {typeof turn.tokens === "number" ? ` · ${turn.tokens} tok` : ""}
                    </span>
                  </div>
                  <pre>{turn.content}</pre>
                </div>
              ))
            )}
          </>
        )}

        {tab === "tools" && (
          <>
            {tools.length === 0 ? (
              <div className="empty-state">本轮未向主模型挂载工具 Schema。</div>
            ) : (
              <pre className="code-block">{prettyJson(tools)}</pre>
            )}
          </>
        )}
      </div>
    </div>
  );
}
