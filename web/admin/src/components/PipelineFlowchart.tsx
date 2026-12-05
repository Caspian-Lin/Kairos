import { Fragment } from "react";
import { AlertTriangle, ArrowDown, ArrowRight, CheckCircle2, MinusCircle, XCircle } from "lucide-react";
import type { PipelineStep, PipelineTrace, StageKey } from "../types";
import { getStageMeta, formatMs, stepKey, summarizeStep } from "../utils";

interface PipelineFlowchartProps {
  trace: PipelineTrace | null;
  selectedStepKey: string;
  onSelectStep: (key: string) => void;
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
  selectedStepKey,
  onSelectStep,
}: PipelineFlowchartProps) {
  const indexedSteps = (trace?.steps ?? []).map((step, index) => ({
    step,
    index,
    key: stepKey(step, index),
  }));
  const stepMap = new Map<string, { step: PipelineStep; key: string }>();
  for (const entry of indexedSteps) {
    if (!stepMap.has(entry.step.stage)) {
      stepMap.set(entry.step.stage, { step: entry.step, key: entry.key });
    }
  }
  const trigger = stepMap.get("L1a_rule_gate")?.step.detail;
  const gate = stepMap.get("L1b_model_gate")?.step;
  const reaction = stepMap.get("L1c_reaction")?.step;
  const historical = trace !== null && !reaction && typeof trigger?.forced_reply !== "boolean";
  const forced = trigger?.forced_reply === true;
  const consideredByGate = trigger?.next_step === "L1b_model_gate";
  const tookReaction = reaction !== undefined && reaction.status !== "skipped";
  const special = trace?.event_type !== undefined && trace.event_type !== "message";

  const renderStepNode = (step: PipelineStep | undefined, key: string, fallbackStage: string) => {
    const meta = step ? getStageMeta(step) : getStageMeta(fallbackStage);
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
        aria-pressed={selectedStepKey === key}
        onClick={() => onSelectStep(key)}
      >
        {content}
      </button>
    ) : <div className="flow-node">{content}</div>;
  };

  const renderNode = (stageKey: string) => {
    const found = stepMap.get(stageKey);
    return renderStepNode(found?.step, found?.key ?? stageKey, stageKey);
  };

  const renderChain = (stages: string[]) => (
    <div className="flow-chain">
      {stages.map((stageKey, index) => {
        const step = stepMap.get(stageKey)?.step;
        const next = stepMap.get(stages[index + 1])?.step;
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

  const renderSpecialSteps = () => (
    <div className="flow-band" key={`special:${trace?.trace_id ?? "none"}`}>
      <div className="flow-chain flow-chain-special">
        {indexedSteps.map(({ step, index, key }) => {
          const next = indexedSteps[index + 1]?.step;
          return (
            <Fragment key={`${trace?.trace_id ?? "none"}:${key}`}>
              <div className="flow-col">{renderStepNode(step, key, step.stage)}</div>
              {index < indexedSteps.length - 1 && (
                <div
                  className="flow-arrow"
                  data-active={step.status === "ok" && next !== undefined && next.status !== "skipped"}
                  aria-hidden="true"
                >
                  <ArrowRight size={16} />
                </div>
              )}
            </Fragment>
          );
        })}
      </div>
    </div>
  );

  return (
    <>
      <section className="panel flowchart-wrap" aria-label="消息处理流程">
        <div className="flowchart-heading">
          <h2>
            {trace?.event_type === "tool_job"
              ? "后台工具执行流程"
              : trace?.event_type === "tool_callback"
                ? "工具回调发言流程"
                : special
                  ? "后台事件流程"
                  : "消息处理流程"}
          </h2>
          <span className="flowchart-hint">点击任意环节查看右侧详情</span>
        </div>
        {trace && (
          <div className="flowchart-legend" aria-label="执行状态图例">
            <span className="legend-item"><span className="legend-swatch ok" />已执行</span>
            <span className="legend-item"><span className="legend-swatch filtered" />拦截或沉默</span>
            <span className="legend-item"><span className="legend-swatch error" />异常</span>
            <span className="legend-item"><span className="legend-swatch skipped" />跳过或未到达</span>
          </div>
        )}

        {special && trace ? (
          renderSpecialSteps()
        ) : <div className="flow-rows" key={`message:${trace?.trace_id ?? "empty"}`}>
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
            <div className="flow-band flow-route" data-active={consideredByGate || forced}>
              <div className="flow-band-label">
                <h3>普通群消息或仅引用 Bot</h3>
                <span className="flow-route-exit" data-active={forced}>
                  <ArrowRight size={14} aria-hidden="true" />
                  命中触发词或 @ Bot 时直达 L2
                </span>
              </div>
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

      </section>
    </>
  );
}
