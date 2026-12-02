import { Fragment } from "react";
import { AlertTriangle, ArrowDown, ArrowRight, CheckCircle2, MinusCircle, XCircle } from "lucide-react";
import type { PipelineStep, PipelineTrace, StageKey } from "../types";
import { STAGE_META, formatMs, summarizeStep } from "../utils";

interface PipelineFlowchartProps {
  trace: PipelineTrace | null;
  selectedStage: string;
  onSelectStage: (stage: string) => void;
}

const REPLY_STAGES: StageKey[] = ["L2_context_build", "main_llm", "postprocess"];
const SEND_STAGES: StageKey[] = ["L3_stale_check", "dispatch", "archive"];

function StatusIcon({ status }: { status: PipelineStep["status"] }) {
  if (status === "ok") return <CheckCircle2 size={14} color="var(--ok-ink)" />;
  if (status === "filtered") return <AlertTriangle size={14} color="var(--warn-ink)" />;
  if (status === "error") return <XCircle size={14} color="var(--err-ink)" />;
  return <MinusCircle size={14} color="var(--skip-ink)" />;
}

export function PipelineFlowchart({
  trace,
  selectedStage,
  onSelectStage,
}: PipelineFlowchartProps) {
  const stepMap = new Map<string, PipelineStep>(trace?.steps.map((step) => [step.stage, step]));
  const trigger = stepMap.get("L1a_rule_gate")?.detail;
  const gate = stepMap.get("L1b_model_gate");
  const reaction = stepMap.get("L1c_reaction");
  const historical = trace !== null && !reaction && typeof trigger?.forced_reply !== "boolean";
  const forced = trigger?.forced_reply === true;
  const consideredByGate = trigger?.next_step === "L1b_model_gate";
  const tookReaction = reaction !== undefined && reaction.status !== "skipped";
  const special = trace?.event_type !== undefined && trace.event_type !== "message";
  const totalMs = Math.max(1, trace?.total_latency_ms ?? 0);
  let legacyOffset = 0;
  const intervals = (trace?.steps ?? []).filter((step) => step.status !== "skipped").map((step) => {
    const offset = step.offset_ms ?? legacyOffset;
    legacyOffset = offset + step.latency_ms;
    return { step, offset };
  }).filter(({ step }) => step.latency_ms > 0);

  const renderNode = (stageKey: string) => {
    const step = stepMap.get(stageKey);
    const meta = STAGE_META[stageKey] ?? { code: stageKey, title: stageKey, subtitle: "" };
    const verdict = step ? summarizeStep(step) : meta.subtitle;
    const content = (
      <>
        <div className="flow-node-top">
          <span className="flow-node-code mono">{meta.code}</span>
          {step && (
            <span className="flow-node-status">
              <span className="flow-node-latency mono">{formatMs(step.latency_ms)}</span>
              <StatusIcon status={step.status} />
            </span>
          )}
        </div>
        <div className="flow-node-title">{meta.title}</div>
        <div className="flow-node-verdict" title={verdict}>{verdict}</div>
      </>
    );

    return step ? (
      <button
        type="button"
        className="flow-node"
        data-status={step.status}
        aria-pressed={selectedStage === stageKey}
        onClick={() => onSelectStage(stageKey)}
      >
        {content}
      </button>
    ) : <div className="flow-node">{content}</div>;
  };

  const renderChain = (stages: string[]) => (
    <div className="flow-chain">
      {stages.map((stageKey, index) => {
        const step = stepMap.get(stageKey);
        const next = stepMap.get(stages[index + 1]);
        return (
          <Fragment key={stageKey}>
            <div className="flow-col">{renderNode(stageKey)}</div>
            {index < stages.length - 1 && (
              <div
                className="flow-arrow"
                data-active={step?.status === "ok" && next !== undefined && next.status !== "skipped"}
                aria-hidden="true"
              >
                <ArrowRight size={16} />
              </div>
            )}
          </Fragment>
        );
      })}
    </div>
  );

  return (
    <section className="flowchart-wrap" aria-label="消息处理流程">
      <h2>{special ? "后台事件流程" : "消息处理流程"}</h2>
      {trace && (
        <div className="flowchart-legend" aria-label="执行状态图例">
          <span className="legend-item"><span className="legend-swatch ok" />已执行</span>
          <span className="legend-item"><span className="legend-swatch filtered" />拦截或沉默</span>
          <span className="legend-item"><span className="legend-swatch error" />异常</span>
          <span className="legend-item"><span className="legend-swatch skipped" />跳过或未到达</span>
        </div>
      )}

      {special && trace ? (
        <div className="flow-band">{renderChain(trace.steps.map((step) => step.stage))}</div>
      ) : <div className="flow-rows">
        {renderChain(["onebot_event", "L0_ingest", "L0_coalesce", "L1a_rule_gate"])}

        <div className="flow-band">
          <div className="flow-band-label"><h3>统一 M1 工作台与共享上下文</h3></div>
          {renderChain(["hot_memory_and_tools", "shared_context"])}
        </div>

        {historical ? (
          <div className="flow-band">
            <div className="flow-band-label"><h3>历史记录中的判断阶段</h3></div>
            {renderChain(["L1b_model_gate"])}
          </div>
        ) : (
          <div className="flow-routes">
            <div className="flow-band flow-route" data-active={forced}>
              <div className="flow-band-label"><h3>命中触发词或 @ Bot</h3></div>
              <div className="flow-route-exit" data-active={forced}>
                <ArrowDown size={15} aria-hidden="true" />
                直达 L2，要求回复
              </div>
            </div>
            <div className="flow-band flow-route" data-active={consideredByGate}>
              <div className="flow-band-label"><h3>普通群消息或仅引用 Bot</h3></div>
              <div className="flow-gate-nodes">
                {renderNode("L1b_model_gate")}
                <div className="flow-connector flow-reaction-edge" data-active={tookReaction}>
                  <ArrowRight size={15} aria-hidden="true" />
                  批量映射
                </div>
                {renderNode("L1c_reaction")}
              </div>
              <div className="flow-gate-exits">
                <span className="flow-route-exit" data-active={gate?.detail.speak === false && !tookReaction} data-stop="true">
                  沉默，结束本轮
                </span>
                <span className="flow-route-exit" data-active={gate?.detail.speak === true || gate?.detail.action === "pass"}>
                  <ArrowDown size={15} aria-hidden="true" />
                  放行，进入 L2
                </span>
                <span className="flow-route-exit" data-active={gate?.detail.speak === false && tookReaction} data-stop="true">
                  仅反馈，结束本轮
                </span>
              </div>
            </div>
          </div>
        )}

        <div className="flow-band">
          <div className="flow-band-label"><h3>生成与后处理</h3></div>
          {renderChain(REPLY_STAGES)}
        </div>
        <div className="flow-band">
          <div className="flow-band-label"><h3>发送与归档</h3></div>
          {renderChain(SEND_STAGES)}
        </div>
      </div>}

      {trace && (
        <div>
          <div className="flow-timing-label">
            <span>各阶段耗时</span>
            <span className="mono">总计 {formatMs(trace.total_latency_ms)}</span>
          </div>
          <div className="waterfall-bar" role="group" aria-label="阶段耗时分布"
            data-archive={intervals.some(({ step }) => step.stage === "archive")}>
            {intervals.map(({ step, offset }) => {
              const startPct = Math.min(99.5, (offset / totalMs) * 100);
              const widthPct = Math.min(100 - startPct, (step.latency_ms / totalMs) * 100);
              const meta = STAGE_META[step.stage];
              const label = meta ? `${meta.code} ${meta.title}` : step.stage;
              return (
                <button
                  key={step.stage}
                  type="button"
                  className="waterfall-seg"
                  data-status={step.status}
                  data-archive={step.stage === "archive"}
                  data-selected={selectedStage === step.stage}
                  style={{ left: `${startPct}%`, width: `${widthPct}%` }}
                  title={`${label} · +${formatMs(offset)} · 耗时 ${formatMs(step.latency_ms)}`}
                  aria-label={`${label}耗时 ${formatMs(step.latency_ms)}`}
                  onClick={() => onSelectStage(step.stage)}
                />
              );
            })}
          </div>
        </div>
      )}
    </section>
  );
}
