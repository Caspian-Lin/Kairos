import type { PipelineTrace } from "../types";
import { STAGE_META, formatMs } from "../utils";

interface StageTimingsProps {
  trace: PipelineTrace;
  selectedStage: string;
  onSelectStage: (stage: string) => void;
}

export function StageTimings({ trace, selectedStage, onSelectStage }: StageTimingsProps) {
  let previousEnd = 0;
  const intervals = trace.steps.map((step) => {
    if (step.status === "skipped") return { step, offset: null };
    const offset = step.offset_ms ?? previousEnd;
    previousEnd = Math.max(previousEnd, offset + step.latency_ms);
    return { step, offset };
  });
  const scale = Math.max(trace.total_latency_ms, previousEnd, 1);
  const ticks = [0, 0.5, 1];

  return (
    <section className="panel stage-timings" id="trace-stage-timings" aria-labelledby="stage-timings-title">
      <div className="panel-header">
        <h2 id="stage-timings-title" className="panel-title">各阶段耗时</h2>
        <span className="timing-total tabular">总计 <strong>{formatMs(trace.total_latency_ms)}</strong></span>
      </div>
      <div className="timing-rows">
        <div className="timing-grid timing-head">
          <span>阶段</span>
          <span className="timing-start">开始偏移</span>
          <div className="timing-axis tabular" aria-label="相对整轮开始的时间轴">
            {ticks.map((position) => <span key={position}>{formatMs(scale * position)}</span>)}
          </div>
          <span>耗时</span>
        </div>
        {intervals.map(({ step, offset }) => {
          const title = STAGE_META[step.stage]?.title ?? step.stage;
          const started = offset === null ? "" : `+${formatMs(offset)}`;
          const duration = offset === null ? "未执行" : formatMs(step.latency_ms);
          const startPct = offset === null ? 0 : Math.min((offset / scale) * 100, 100);
          return (
            <button
              key={step.stage}
              className="timing-grid timing-row"
              type="button"
              data-status={step.status}
              aria-pressed={selectedStage === step.stage}
              aria-label={[`${title}耗时`, duration, started && `开始偏移 ${started}`].filter(Boolean).join("，")}
              onClick={() => onSelectStage(step.stage)}
            >
              <span className="timing-name">
                {title}
                {started && <span className="timing-start-inline tabular">{started}</span>}
              </span>
              <span className="timing-start tabular">{started || "—"}</span>
              <span className="timing-track" aria-hidden="true">
                {offset !== null && <span
                  className="timing-span"
                  data-instant={step.latency_ms === 0}
                  style={{ left: `${startPct}%`, width: `${Math.min(100 - startPct, step.latency_ms / scale * 100)}%` }}
                />}
              </span>
              <span className="timing-duration tabular">{duration}</span>
            </button>
          );
        })}
      </div>
    </section>
  );
}
