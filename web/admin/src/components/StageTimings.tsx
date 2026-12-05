import { useState } from "react";
import { ChevronDown, ChevronRight, Clock } from "lucide-react";
import type { PipelineOperation, PipelineStep, PipelineTrace } from "../types";
import { formatMs, getStageMeta, stepKey } from "../utils";
import { OperationTimingDetails } from "./OperationDetails";

interface StageTimingsProps {
  trace: PipelineTrace;
  activeStep: PipelineStep | null;
  activeOperations: PipelineOperation[];
  selectedStepKey: string;
  onSelectStep: (key: string) => void;
}

export function StageTimings({
  trace,
  activeStep,
  activeOperations,
  selectedStepKey,
  onSelectStep,
}: StageTimingsProps) {
  const [open, setOpen] = useState(false);

  let previousEnd = 0;
  const intervals = trace.steps.map((step, index) => {
    const key = stepKey(step, index);
    if (step.status === "skipped") return { step, key, offset: null };
    const offset = step.offset_ms ?? previousEnd;
    previousEnd = Math.max(previousEnd, offset + step.latency_ms);
    return { step, key, offset };
  });
  const scale = Math.max(trace.total_latency_ms, previousEnd, 1);
  const ticks = [0, 0.5, 1];

  const slowest = trace.steps
    .filter((step) => step.status !== "skipped" && step.latency_ms > 0)
    .sort((a, b) => b.latency_ms - a.latency_ms)[0];
  const activeMeta = activeStep ? getStageMeta(activeStep).title : "";

  return (
    <section
      className="panel stage-timings merged-timings"
      id="trace-stage-timings"
      aria-labelledby="stage-timings-title"
    >
      <button
        type="button"
        className="merged-timings-toggle"
        aria-expanded={open}
        onClick={() => setOpen((prev) => !prev)}
      >
        <span className="merged-timings-title" id="stage-timings-title">
          {open ? <ChevronDown size={15} /> : <ChevronRight size={15} />}
          <Clock size={14} />
          <span>耗时总览与明细</span>
        </span>
        <span className="merged-timings-summary tabular">
          <span>总计 <strong>{formatMs(trace.total_latency_ms)}</strong></span>
          {activeStep && (
            <span>
              当前 {activeMeta} <strong>{activeStep.status === "skipped" ? "未执行" : formatMs(activeStep.latency_ms)}</strong>
            </span>
          )}
          {slowest && (
            <span>
              最慢 {getStageMeta(slowest).title} <strong>{formatMs(slowest.latency_ms)}</strong>
            </span>
          )}
        </span>
      </button>

      {open && (
        <div className="merged-timings-body">
          <div className="timing-rows">
            <div className="timing-grid timing-head">
              <span>阶段</span>
              <span className="timing-start">开始偏移</span>
              <div className="timing-axis tabular" aria-label="相对整轮开始的时间轴">
                {ticks.map((position) => (
                  <span key={position}>{formatMs(scale * position)}</span>
                ))}
              </div>
              <span>耗时</span>
            </div>
            {intervals.map(({ step, key, offset }) => {
              const meta = getStageMeta(step);
              const title = meta.code && meta.code !== meta.title && (step.stage.startsWith("subagent_") || step.stage === "subagent_llm" || step.stage === "subagent_tool")
                ? `${meta.code} · ${meta.title}`
                : meta.title;
              const started = offset === null ? "" : `+${formatMs(offset)}`;
              const duration = offset === null ? "未执行" : formatMs(step.latency_ms);
              const startPct = offset === null ? 0 : Math.min((offset / scale) * 100, 100);
              return (
                <button
                  key={key}
                  className="timing-grid timing-row"
                  type="button"
                  data-status={step.status}
                  aria-pressed={selectedStepKey === key}
                  aria-label={[`${title}耗时`, duration, started && `开始偏移 ${started}`]
                    .filter(Boolean)
                    .join("，")}
                  onClick={() => onSelectStep(key)}
                >
                  <span className="timing-name">
                    {title}
                    {started && <span className="timing-start-inline tabular">{started}</span>}
                  </span>
                  <span className="timing-start tabular">{started || "—"}</span>
                  <span className="timing-track" aria-hidden="true">
                    {offset !== null && (
                      <span
                        className="timing-span"
                        data-instant={step.latency_ms === 0}
                        style={{
                          left: `${startPct}%`,
                          width: `${Math.min(100 - startPct, (step.latency_ms / scale) * 100)}%`,
                        }}
                      />
                    )}
                  </span>
                  <span className="timing-duration tabular">{duration}</span>
                </button>
              );
            })}
          </div>

          {activeStep && activeStep.status !== "skipped" && (
            <div className="merged-stage-op-timings">
              <div className="merged-subhead">
                <strong>当前阶段耗时明细 · {activeMeta}</strong>
                <span className="tabular">{formatMs(activeStep.latency_ms)}</span>
              </div>
              <OperationTimingDetails step={activeStep} operations={activeOperations} />
            </div>
          )}
        </div>
      )}
    </section>
  );
}
