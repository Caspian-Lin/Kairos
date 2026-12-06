import type { ModelAttempt, OperationTiming, PipelineOperation, PipelineStep, RequestContext } from "../types";
import { formatGroupLabel, formatMs, MODEL_TIMEOUT_LABELS, OUTCOME_LABELS, prettyJson, reasonLabel } from "../utils";
import { ContextInspector } from "./ContextInspector";

const operationNames: Record<string, string> = {
  send_group_msg: "发送群消息",
  set_msg_emoji_like: "贴表情",
  group_messages: "写入群消息记录",
  decision_audit_logs: "写入决策审计",
  sd_cpp_generate: "MOSS-Image 生图",
  web_search: "外部网页搜索",
  web_fetch: "抓取网页正文",
};

const markLabels: Record<string, string> = {
  slot_acquired: "取得模型并发位",
  request_ready: "请求准备完成",
  request_dispatched: "提交网络请求",
  tcp_connect_started: "开始 TCP 连接",
  tcp_connected: "TCP 已连接",
  tls_started: "开始 TLS 握手",
  tls_ready: "TLS 握手完成",
  request_write_started: "开始写入请求",
  request_sent: "请求已发出",
  response_wait_started: "开始等待 HTTP 响应头",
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
  const startLabel = marks.request_sent === undefined ? "提交" : "发出";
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
        <p>{startLabel}到{marks.ack !== undefined ? "回执" : "响应头"} {ms(Math.max(0, ack - sent))}</p>
      )}
      {typeof sent === "number" && typeof firstText === "number" && (
        <p>{startLabel}到首段文本 {ms(Math.max(0, firstText - sent))}
          {typeof lastText === "number" && ` · 文本输出 ${ms(lastText - firstText)} · ${timing.text_chunks ?? 1} 段`}
        </p>
      )}
      {timing.streaming === false && <p>整包响应 · 无分段文本时间</p>}
    </div>
  );
}

function GroupSendTiming({ operation }: { operation: PipelineOperation }) {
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
  return (
    <>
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
    </>
  );
}

function GroupSend({ operation, index, groupNames }: {
  operation: PipelineOperation; index: number; groupNames?: Record<string, string>;
}) {
  const message = operation.group_message;
  const hasReceipt = Number.isFinite(operation.marks?.ack);
  return (
    <article className="panel group-send" aria-label={`OneBot 发送群消息第 ${index} 条`}>
      <div className="panel-header">
        <h3 className="panel-title">OneBot 发送群消息 <span className="group-send-index">第 {index} 条</span></h3>
        <span className={`badge ${operation.status}`}>{operation.status === "ok" ? "已确认" : statusLabels[operation.status] ?? operation.status}</span>
      </div>
      <div className="group-send-body">
        <div className="group-send-receipt tabular">
          {message?.group_id && <span>{formatGroupLabel(message.group_id, groupNames, "群")}</span>}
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
        {operation.error_type && <p className="group-send-error">
          {sendErrors[operation.error_type] ?? operation.error_type}
          {hasReceipt && operation.error_type === "OneBotSendError" && "（已收到失败回执）"}
        </p>}
      </div>
    </article>
  );
}

function operationTitle(operation: PipelineOperation): string {
  return `${kindLabels[operation.kind]} · ${operationNames[operation.name] ?? operation.name}`;
}

function isGroupSend(operation: PipelineOperation): boolean {
  return operation.kind === "onebot" && operation.name === "send_group_msg";
}

function httpLabel(attempt: ModelAttempt, index: number): string {
  return [
    `HTTP 请求 ${index + 1}`,
    attempt.http_status,
    MODEL_TIMEOUT_LABELS[attempt.error_type ?? ""],
    attempt.retry_scheduled && "已安排重试",
  ].filter(Boolean).join(" · ");
}

export function OperationTimingDetails({
  step,
  operations,
}: {
  step: PipelineStep;
  operations: PipelineOperation[];
}) {
  if (step.status === "skipped") return null;
  const extra = [
    ["防抖等待", step.detail?.debounce_wait_ms],
    ["流水线锁等待", step.detail?.lock_wait_ms],
    ["模型适配器耗时", step.detail?.llm_latency_ms],
  ] as const;
  let sendIndex = 0;
  return (
    <div className="stage-timing-body">
      <div className="group-send-receipt tabular">
        {step.offset_ms != null && <span>开始偏移 +{formatMs(step.offset_ms)}</span>}
        {extra.map(([label, value]) => typeof value === "number" && (
          <span key={label}>{label} {ms(value)}</span>
        ))}
      </div>
      {step.stage === "L1b_model_gate" && step.detail?.first_text_timeout_seconds != null && (
        <div className="group-send-receipt tabular">
          <span>响应头上限 {String(step.detail.timeout_seconds)} 秒</span>
          <span>额外重试 {String(step.detail.response_headers_retries)} 次</span>
          <span>首段文本上限 {String(step.detail.first_text_timeout_seconds)} 秒</span>
        </div>
      )}
      {operations.length === 0 ? (
        <p className="stage-status-note">本阶段无外部 I/O 子操作耗时。</p>
      ) : (
        operations.map((operation, index) => {
          const groupSend = isGroupSend(operation);
          return (
            <div key={index} className="operation-timing-item">
              <h3>{operationTitle(operation)}{groupSend ? ` · 第 ${++sendIndex} 条` : ""}</h3>
              {groupSend ? <GroupSendTiming operation={operation} /> : <TimingMarks timing={operation} />}
              {operation.attempts?.map((attempt, number) => (
                <details className="operation-attempt" key={number}>
                  <summary>{httpLabel(attempt, number)}</summary>
                  <TimingMarks timing={attempt} />
                </details>
              ))}
            </div>
          );
        })
      )}
    </div>
  );
}

export function OperationTimings({ step, operations }: { step: PipelineStep; operations: PipelineOperation[] }) {
  if (step.status === "skipped") return null;
  return (
    <details className="panel stage-timing-box">
      <summary><span>耗时明细</span><span className="tabular">总耗时 {formatMs(step.latency_ms)}</span></summary>
      <OperationTimingDetails step={step} operations={operations} />
    </details>
  );
}

function timeoutLocation(operation: PipelineOperation): string {
  const attempt = operation.attempts?.at(-1);
  const marks = attempt?.marks ?? {};
  if (marks.response_headers != null) {
    if (marks.first_text != null) return "已收到首段模型文本，等待响应结束时超时。";
    return attempt?.streaming ? "已收到 HTTP 响应头，等待首段模型文本时超时。"
      : "已收到 HTTP 响应头，整包响应未在时限内读完。";
  }
  if (marks.request_sent != null) {
    const waited = marks.finished - marks.request_sent;
    return `请求已发出，等待响应头${Number.isFinite(waited) ? ` ${ms(waited)}` : ""}后超时。`;
  }
  if (marks.tls_started != null && marks.tls_ready == null) return "在 TLS 握手阶段超时。";
  if (marks.tcp_connect_started != null && marks.tcp_connected == null) return "在 TCP 连接阶段超时。";
  if (marks.request_dispatched != null) return "提交 HTTP 请求后超时，发送完成时间未记录。";
  return operation.marks?.slot_acquired == null ? "等待模型并发位时超时。" : "在准备模型请求时超时。";
}

function ModelJson({ operation, context }: { operation: PipelineOperation; context?: RequestContext | null }) {
  const attempts = operation.attempts?.length ? operation.attempts : [undefined];
  return (
    <details className="section-box operation-json">
      <summary>原始 JSON 输入 / 输出</summary>
      {attempts.map((attempt, index) => {
        const hasWireOutput = attempt?.response_json !== undefined || Array.isArray(attempt?.response_events);
        const localInput = context ? { messages: context.turns, tools: context.attached_tools, options: operation.request_options } : null;
        const input = attempt?.request_json !== undefined
          ? <><span>实际 HTTP 请求体</span><pre className="code-block">{prettyJson(attempt.request_json)}</pre></>
          : localInput && <><span>本地请求快照</span><pre className="code-block">{prettyJson(localInput)}</pre></>;
        const output = hasWireOutput ? <>
          <span>{attempt?.response_events ? "响应 JSON 事件" : "实际 HTTP 响应体"}{attempt?.response_events_truncated ? " · 已截断" : ""}</span>
          <pre className="code-block">{prettyJson(attempt?.response_events ?? attempt?.response_json)}</pre>
        </> : index === attempts.length - 1 && typeof operation.output === "string" ? <>
          <span>本地输出快照</span>
          <pre className="code-block">{prettyJson({ content: operation.output, tool_calls: operation.tool_calls })}</pre>
        </> : <span>{attempt?.http_status ? "未记录响应体 JSON。" : "未收到 HTTP 响应。"}</span>;
        const failed = (attempt?.status ?? operation.status) !== "ok";
        const exchange = (
          <div className="operation-json-attempt" key={index}>
            {attempt?.exception_type && <span className="mono">{attempt.exception_type}</span>}
            {attempt?.error_detail && <pre className="code-block" aria-label="原始报错">{attempt.error_detail}</pre>}
            {attempt?.error && <span>{attempt.error}</span>}
            {failed ? <>{output}{input}</> : <>{input}{output}</>}
          </div>
        );
        return attempts.length > 1 && attempt
          ? <details className="operation-attempt" key={index} open={index === attempts.length - 1}>
              <summary>{httpLabel(attempt, index)}</summary>
              {exchange}
            </details>
          : exchange;
      })}
    </details>
  );
}

function ArchiveRecord({ operation }: { operation: PipelineOperation }) {
  const row = operation.write_record;
  if (!row) return <p className="stage-status-note">此条流水线未记录写入字段。</p>;
  const audit = operation.name === "decision_audit_logs";
  const outcome = typeof row.stale_action === "string" ? row.stale_action : "";
  const gate = row.gate_output;
  const gateReason = gate && typeof gate === "object" && "reason" in gate ? reasonLabel(gate.reason) : "";
  const content = audit ? row.final_reply : row.content;
  return (
    <>
      <div className="group-send-receipt tabular">
        <span className="mono">{operation.name}</span>
        {operation.row_id && <span>行 ID {operation.row_id}</span>}
        {typeof row.msg_id === "string" && <span>消息 {row.msg_id}</span>}
        {typeof row.sender_alias === "string" && <span>{row.sender_alias}</span>}
        {row.event_kind === "reaction" && <span>表情回执</span>}
        {outcome && <strong>{OUTCOME_LABELS[outcome] ?? outcome}</strong>}
        {Array.isArray(row.context_snapshot) && <span>上下文快照 {row.context_snapshot.length} 条</span>}
      </div>
      {gateReason && <p className="stage-status-note">{gateReason}</p>}
      {typeof content === "string" && content && <p className="group-send-text">{content}</p>}
      {audit && row.final_reply === null && <p className="stage-status-note">无发出的回复</p>}
      <details className="section-box operation-json">
        <summary>写入字段 JSON</summary>
        <pre className="code-block">{prettyJson(row)}</pre>
      </details>
    </>
  );
}

interface OperationDetailsProps {
  operations: PipelineOperation[];
  mainContext?: RequestContext | null;
  step: PipelineStep;
  groupNames?: Record<string, string>;
}

export function OperationDetails({ operations, mainContext, step, groupNames }: OperationDetailsProps) {
  const mainCalls = operations.filter(
    (operation) => (operation.stage === "main_llm" || operation.stage === "callback_llm") && operation.kind === "llm",
  );
  const autoOpenLlm = operations.length === 1
    || ["epoch_compact", "memory_model", "dreaming_plan", "callback_llm"].includes(step.stage)
    || step.stage.startsWith("subagent_llm");
  let groupSendNumber = 0;
  return (
    <div className="operation-list">
      {operations.map((operation, index) => {
        if (isGroupSend(operation)) {
          groupSendNumber += 1;
          return <GroupSend key={index} operation={operation} index={groupSendNumber} groupNames={groupNames} />;
        }
        const isInitialMain = operation === mainCalls[0] && mainCalls.length === 1;
        const context = isInitialMain && mainContext ? mainContext : operation.request_context;
        const timedOut = !!MODEL_TIMEOUT_LABELS[operation.error_type ?? ""]
          || (step.detail?.error_type === "timeout" && operation.status === "cancelled");
        const stageError = step.detail?.error_detail;
        const errorAlreadyShown = !!stageError && (stageError === operation.error_detail
          || stageError === `${operation.error_type}: ${operation.error_detail}`);
        const status = operation.write_result === "duplicate" ? "已存在，跳过写入"
          : timedOut ? "超时" : statusLabels[operation.status] ?? operation.status;
        return (
          <details
            key={`${operation.kind}-${index}`}
            className="section-box operation"
            open={operation.status === "error" || timedOut || (autoOpenLlm && operation.kind === "llm")}
          >
            <summary>
              <span>{operationTitle(operation)}</span>
              {operation.model && operation.model !== operation.name && <span className="operation-model">{operation.model}</span>}
              <span className={`badge ${timedOut ? "error" : operation.status}`}>{status}</span>
            </summary>
            {operation.error_type && !timedOut && !errorAlreadyShown && <p className="stage-status-note">{operation.error_type}</p>}
            {operation.error_detail && !errorAlreadyShown && (
              <pre className="code-block stage-error-detail" aria-label="原始报错">{operation.error_detail}</pre>
            )}
            {timedOut && <p className="operation-timeout">{timeoutLocation(operation)}</p>}
            {operation.kind === "postgres" && <ArchiveRecord operation={operation} />}
            {operation.kind === "llm" && (
              <>
                <ModelJson operation={operation} context={context} />
                {context && <ContextInspector context={context} label="完整模型输入" />}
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
