import { ArrowRight, CheckCircle2, AlertTriangle, XCircle, MinusCircle } from "lucide-react";
import type { PipelineStep, PipelineTrace, StageKey } from "../types";
import { STAGE_META, formatMs, summarizeStep } from "../utils";

interface PipelineFlowchartProps {
  trace: PipelineTrace;
  selectedStage: string;
  onSelectStage: (stage: string) => void;
}

const BAND_1: StageKey[] = [
  "L0_ingest",
  "L1a_rule_gate",
  "L1b_model_gate",
  "hot_memory_and_tools",
];

const BAND_2: StageKey[] = [
  "L2_context_build",
  "main_llm",
  "postprocess",
  "L3_stale_check",
  "dispatch",
];

interface BranchDef {
  label: string;
  code: string;
  hit: (trace: PipelineTrace, step?: PipelineStep) => boolean;
  tone: "warn" | "ok" | "error";
}

const STAGE_BRANCHES: Partial<Record<StageKey, BranchDef[]>> = {
  L1a_rule_gate: [
    {
      label: "休眠拦截",
      code: "FSM_SLEEPING",
      tone: "warn",
      hit: (_trace, step) => step?.detail.reason === "fsm_sleeping",
    },
    {
      label: "规则拦截",
      code: "FILTERED",
      tone: "warn",
      hit: (t) => t.outcome === "FILTERED",
    },
  ],
  main_llm: [
    {
      label: "工具沙箱",
      code: "TOOL_SANDBOX",
      tone: "ok",
      hit: (_trace, step) => Array.isArray(step?.detail.tool_results) && step.detail.tool_results.length > 0,
    },
  ],
  L1b_model_gate: [
    {
      label: "初筛沉默",
      code: "GATE_SILENT",
      tone: "warn",
      hit: (t) => t.outcome === "GATE_SILENT",
    },
    {
      label: "初筛贴表情",
      code: "GATE_REACT",
      tone: "ok",
      hit: (t) => t.outcome === "GATE_REACT" || t.outcome === "GATE_REACT_FAILED",
    },
  ],
  postprocess: [
    {
      label: "主脑 Veto",
      code: "VETOED",
      tone: "warn",
      hit: (t) => t.outcome === "VETOED",
    },
    {
      label: "防复读丢弃",
      code: "DROPPED_REPEAT",
      tone: "warn",
      hit: (t) => t.outcome === "DROPPED_REPEAT",
    },
    {
      label: "主脑贴表情",
      code: "MAIN_REACT",
      tone: "ok",
      hit: (t) =>
        t.outcome === "MAIN_REACT" ||
        t.outcome === "MAIN_REACT_FAILED" ||
        t.outcome === "MAIN_REACT_INVALID",
    },
  ],
  L3_stale_check: [
    {
      label: "直接发送 (Δ≤1)",
      code: "SEND_DIRECT",
      tone: "ok",
      hit: (t) => t.outcome === "SEND_DIRECT",
    },
    {
      label: "补引用发送 (2≤Δ≤5)",
      code: "SEND_WITH_REPLY",
      tone: "ok",
      hit: (t) => t.outcome === "SEND_WITH_REPLY",
    },
    {
      label: "过期吞咽 (Δ>5)",
      code: "DROP_STALE",
      tone: "warn",
      hit: (t) => t.outcome === "DROP_STALE",
    },
  ],
  dispatch: [
    {
      label: "工作区图片",
      code: "WORKSPACE_IMAGE",
      tone: "ok",
      hit: (_trace, step) => step?.detail.media_kind === "image",
    },
    {
      label: "工作区表情包",
      code: "WORKSPACE_STICKER",
      tone: "ok",
      hit: (_trace, step) => step?.detail.media_kind === "sticker",
    },
  ],
};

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
  const stepMap = new Map<string, PipelineStep>(trace.steps.map((s) => [s.stage, s]));
  const totalMs = Math.max(1, trace.total_latency_ms || 0);

  const renderChain = (stages: StageKey[]) => (
    <div className="flow-chain">
      {stages.map((stageKey, index) => {
        const step: PipelineStep = stepMap.get(stageKey) ?? {
          stage: stageKey,
          status: "skipped",
          latency_ms: 0,
          detail: {},
        };
        const meta = STAGE_META[stageKey];
        const branches = STAGE_BRANCHES[stageKey] ?? [];
        const nextStage = stages[index + 1];
        const nextStep = nextStage ? stepMap.get(nextStage) : undefined;
        const edgeActive =
          step.status === "ok" && nextStep !== undefined && nextStep.status !== "skipped";

        return (
          <div key={stageKey} style={{ display: "contents" }}>
            <div className="flow-col">
              <button
                type="button"
                className="flow-node"
                data-status={step.status}
                aria-pressed={selectedStage === stageKey}
                onClick={() => onSelectStage(stageKey)}
              >
                <div className="flow-node-top">
                  <span className="flow-node-code mono">{meta.code}</span>
                  <span style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
                    <span className="flow-node-latency mono">{formatMs(step.latency_ms)}</span>
                    <StatusIcon status={step.status} />
                  </span>
                </div>
                <div className="flow-node-title">{meta.title}</div>
                <div className="flow-node-verdict" title={summarizeStep(step)}>
                  {summarizeStep(step)}
                </div>
              </button>

              {branches.length > 0 && (
                <div className="flow-branches">
                  {branches.map((branch) => {
                    const hit = branch.hit(trace, step);
                    return (
                      <div
                        key={branch.code}
                        className="flow-branch-pill"
                        data-hit={hit}
                        data-tone={branch.tone}
                      >
                        <span>{branch.label}</span>
                        {hit && <span className="flow-branch-hit mono">命中</span>}
                      </div>
                    );
                  })}
                </div>
              )}
            </div>

            {index < stages.length - 1 && (
              <div className="flow-arrow" data-active={edgeActive} aria-hidden="true">
                <ArrowRight size={16} />
              </div>
            )}
          </div>
        );
      })}
    </div>
  );

  return (
    <div className="flowchart-wrap">
      <div className="flowchart-legend">
        <span style={{ fontWeight: 600, color: "var(--ink)" }}>快慢双脑决策链路（点击节点查看依据）</span>
        <span className="legend-item">
          <span className="legend-swatch ok" />
          通过/执行
        </span>
        <span className="legend-item">
          <span className="legend-swatch filtered" />
          拦截/沉默/丢弃
        </span>
        <span className="legend-item">
          <span className="legend-swatch error" />
          异常
        </span>
        <span className="legend-item">
          <span className="legend-swatch skipped" />
          跳过/未到达
        </span>
      </div>

      <div className="flow-scroll">
        <div className="flow-rows">
          <div className="flow-band">
            <div className="flow-band-label">
              <span>阶段一 · 入口聚合、两级门控与慢脑预热</span>
              <span className="mono">L0 → L1-a → L1-b → HotMemory</span>
            </div>
            {renderChain(BAND_1)}
          </div>

          <div className="flow-band">
            <div className="flow-band-label">
              <span>阶段二 · 上下文组装、主脑生成、防复读与过期校验</span>
              <span className="mono">L2 → MainLLM → PostProcess → L3 → Dispatch</span>
            </div>
            {renderChain(BAND_2)}
          </div>
        </div>
      </div>

      <div>
        <div
          style={{
            display: "flex",
            justifyContent: "space-between",
            fontSize: "0.76rem",
            color: "var(--ink-muted)",
            marginTop: "0.8rem",
          }}
        >
          <span>阶段耗时分布（按各阶段实际执行耗时占比）</span>
          <span className="mono">总计 {formatMs(trace.total_latency_ms)}</span>
        </div>
        <div className="waterfall-bar" role="group" aria-label="阶段耗时分布">
          {trace.steps.map((step) => {
            if (step.status === "skipped" || step.latency_ms <= 0) return null;
            const widthPct = Math.max(1.5, (step.latency_ms / totalMs) * 100);
            const meta = STAGE_META[step.stage];
            return (
              <div
                key={step.stage}
                className="waterfall-seg"
                data-status={step.status}
                data-selected={selectedStage === step.stage}
                style={{ width: `${widthPct}%` }}
                title={`${meta ? `${meta.code} ${meta.title}` : step.stage}: ${formatMs(step.latency_ms)}`}
                onClick={() => onSelectStage(step.stage)}
              />
            );
          })}
        </div>
      </div>
    </div>
  );
}
