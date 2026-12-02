import type { OperationTiming, PipelineOperation, RequestContext } from "../types";
import { prettyJson } from "../utils";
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
const segmentLabels: Record<string, string> = { text: "文本", reply: "引用", image: "图片" };
const sendErrors: Record<string, string> = {
  invalid_receipt: "OneBot 回执缺少有效的消息 ID",
  TimeoutError: "等待 OneBot 回执超时",
  BotOfflineError: "OneBot 离线或连接已断开",
  OneBotSendError: "OneBot 发送失败",
};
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

function GroupSend({ operation, index }: { operation: PipelineOperation; index: number }) {
  const message = operation.group_message;
  const marks = operation.marks ?? {};
  const start = Date.parse(operation.started_at);
  const phases: [string, string, string][] = [
    ["request_dispatched", "提交 WebSocket", "未提交"],
    ["request_sent", "写入 WebSocket", "未确认写入"],
    ["ack", "OneBot 回执", "未收到"],
    ["finished", "发送结束", "处理中"],
  ];
  const write = marks.request_sent - marks.request_dispatched;
  const wait = marks.ack - marks.request_sent;
  const hasReceipt = Number.isFinite(marks.ack);

  return (
    <article className="panel group-send" aria-label={`OneBot 发送群消息第 ${index} 条`}>
      <div className="panel-header">
        <h3 className="panel-title">OneBot 发送群消息 <span className="group-send-index">第 {index} 条</span></h3>
        <span className={`badge ${operation.status}`}>{operation.status === "ok" ? "已确认" : statusLabels[operation.status] ?? operation.status}</span>
      </div>
      <div className="group-send-body">
        <div className="group-send-receipt tabular">
          {message?.group_id && <span>群 {message.group_id}</span>}
          {message?.reply_to_msg_id && <span>引用 {message.reply_to_msg_id}</span>}
          {operation.msg_id && <span>消息 ID {operation.msg_id}</span>}
          {typeof operation.retcode === "number" && <span>返回码 {operation.retcode}</span>}
        </div>
        {Array.isArray(message?.segments) && message.segments.length > 0 && (
          <div className="chips-row">
            {message.segments.map((segment, position) => <span key={position} className="badge">{segmentLabels[segment] ?? segment}</span>)}
          </div>
        )}
        {message?.preview && <p className="group-send-text">{message.preview}</p>}
        <ol className="send-phases tabular" aria-label="群消息发送时间线">
          {phases.map(([mark, label, empty]) => {
            const offset = marks[mark];
            const recorded = Number.isFinite(offset);
            return (
              <li key={mark} data-recorded={recorded}>
                <strong>{label}</strong>
                <span>{recorded && Number.isFinite(start) ? clock.format(start + offset) : empty}</span>
                {recorded && <small>+{ms(offset)}</small>}
              </li>
            );
          })}
        </ol>
        {(Number.isFinite(write) || Number.isFinite(wait)) && <div className="group-send-receipt tabular">
          {Number.isFinite(write) && <span>写入耗时 <strong>{ms(write)}</strong></span>}
          {Number.isFinite(wait) && wait >= 0 && <span>回执等待 <strong>{ms(wait)}</strong></span>}
        </div>}
        {operation.error_type && <p className="group-send-error">
          {sendErrors[operation.error_type] ?? operation.error_type}
          {hasReceipt && operation.error_type === "OneBotSendError" && "（已收到失败回执）"}
        </p>}
      </div>
    </article>
  );
}

interface OperationDetailsProps {
  operations: PipelineOperation[];
  mainContext?: RequestContext | null;
}

export function OperationDetails({ operations, mainContext }: OperationDetailsProps) {
  const mainCalls = operations.filter((operation) => operation.stage === "main_llm" && operation.kind === "llm");
  let groupSendNumber = 0;
  return (
    <div className="operation-list">
      {operations.map((operation, index) => {
        if (operation.kind === "onebot" && operation.name === "send_group_msg") {
          groupSendNumber += 1;
          return <GroupSend key={index} operation={operation} index={groupSendNumber} />;
        }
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
