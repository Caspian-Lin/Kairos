import type { OperationTiming, PipelineOperation, RequestContext } from "../types";
import { STAGE_META, prettyJson } from "../utils";
import { ContextInspector } from "./ContextInspector";

const operationNames: Record<string, string> = {
  send_group_msg: "发送群消息",
  set_msg_emoji_like: "贴表情",
  group_messages: "写入群消息记录",
  decision_audit_logs: "写入决策审计",
};

const markLabels: Record<string, string> = {
  slot_acquired: "取得模型并发位",
  request_ready: "请求准备完成",
  request_dispatched: "提交网络请求",
  request_sent: "请求已发出",
  response_headers: "收到 HTTP 响应头",
  first_text: "首段文本到达",
  last_text: "末段文本到达",
  response_complete: "响应读取完成",
  ack: "收到 OneBot 回执",
  write_started: "开始写入",
  finished: "结束",
};

const kindLabels = { llm: "LLM", onebot: "OneBot", postgres: "PostgreSQL", tool: "工具" };
const statusLabels: Record<string, string> = { ok: "完成", error: "失败", cancelled: "已取消", pending: "等待" };
const clock = new Intl.DateTimeFormat("zh-CN", {
  hour: "2-digit", minute: "2-digit", second: "2-digit", fractionalSecondDigits: 3, hour12: false,
});

function ms(value: number): string {
  return value.toLocaleString("zh-CN", { maximumFractionDigits: 2 }) + " ms";
}

function TimingMarks({ timing }: { timing: OperationTiming }) {
  const start = Date.parse(timing.started_at);
  if (!Number.isFinite(start)) return null;
  const marks = timing.marks ?? {};
  const firstText = marks.first_text;
  const lastText = marks.last_text;
  const sent = marks.request_sent ?? marks.request_dispatched;
  const ack = marks.ack ?? marks.response_headers;
  return (
    <div className="operation-timing">
      <dl>
        <div><dt>开始</dt><dd>{clock.format(start)}</dd><dd>0 ms</dd></div>
        {Object.entries(marks).filter(([, value]) => Number.isFinite(value)).map(([mark, offset]) => (
          <div key={mark}>
            <dt>{markLabels[mark] ?? mark}</dt><dd>{clock.format(start + offset)}</dd><dd>+{ms(offset)}</dd>
          </div>
        ))}
      </dl>
      {typeof sent === "number" && typeof ack === "number" && (
        <p>{marks.ack !== undefined ? "发送到回执" : "发出到响应头"} {ms(Math.max(0, ack - sent))}</p>
      )}
      {typeof sent === "number" && typeof firstText === "number" && (
        <p>首字延迟 {ms(Math.max(0, firstText - sent))}
          {typeof lastText === "number" && ` · 文本输出 ${ms(lastText - firstText)} · ${timing.text_chunks ?? 1} 段`}
        </p>
      )}
      {timing.streaming === false && <p>整包响应 · 无分段文本时间</p>}
      {timing.error_type && <p className="mono">{timing.error_type}</p>}
      {timing.error && <p>{timing.error}</p>}
    </div>
  );
}

interface OperationDetailsProps {
  operations: PipelineOperation[];
  mainContext?: RequestContext | null;
}

export function OperationDetails({ operations, mainContext }: OperationDetailsProps) {
  const mainCalls = operations.filter((operation) => operation.stage === "main_llm" && operation.kind === "llm");
  return (
    <div className="operation-list">
      {operations.map((operation, index) => {
        const isInitialMain = operation === mainCalls[0] && mainCalls.length === 1;
        const context = isInitialMain && mainContext ? mainContext : operation.request_context;
        return (
          <details key={`${operation.kind}-${index}`} className="section-box operation" open={index === 0}>
            <summary>
              <span>{kindLabels[operation.kind]} · {operationNames[operation.name] ?? operation.name}</span>
              {operation.model && <span className="operation-model">{operation.model}</span>}
              <span className="badge">{statusLabels[operation.status] ?? operation.status}</span>
            </summary>
            <TimingMarks timing={operation} />
            {Array.isArray(operation.attempts) && operation.attempts.filter((attempt) => attempt?.marks).map((attempt, number) => (
              <details key={number} className="operation-attempt" open={operation.attempts?.length === 1}>
                <summary>HTTP 请求 {number + 1}{attempt.http_status && ` · ${attempt.http_status}`}</summary>
                <TimingMarks timing={attempt} />
              </details>
            ))}
            {operation.kind === "llm" && (
              <>
                {context && <ContextInspector context={context} title="完整模型输入" />}
                {!!Object.keys(operation.request_options ?? {}).length && (
                  <details className="operation-attempt">
                    <summary>请求参数 · {operation.api_format ?? operation.provider}</summary>
                    <pre className="code-block">{prettyJson(operation.request_options)}</pre>
                  </details>
                )}
                {typeof operation.output === "string" && (
                  <div className="operation-output">
                    <strong>模型原始输出</strong>
                    {(operation.prompt_tokens != null || operation.completion_tokens != null) && (
                      <span className="mono">输入 {operation.prompt_tokens ?? "—"} · 输出 {operation.completion_tokens ?? "—"} tok</span>
                    )}
                    {operation.output && <pre className="code-block">{operation.output}</pre>}
                    {Array.isArray(operation.tool_calls) && operation.tool_calls.length > 0 &&
                      <pre className="code-block">{prettyJson(operation.tool_calls)}</pre>}
                  </div>
                )}
              </>
            )}
          </details>
        );
      })}
    </div>
  );
}

export function operationStageName(stage: string): string {
  return STAGE_META[stage]?.title ?? stage;
}
