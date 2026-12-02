import type { BotGroupStatus } from "../types";

const COALESCE_TIERS = { calm: "Calm", active: "Active", burst: "Burst", fast: "Fast" };

function seconds(value: number): string {
  return `${value.toLocaleString("zh-CN", { maximumFractionDigits: 3 })} s`;
}

export function GroupRuntimeStatus({ group }: { group: BotGroupStatus }) {
  const input = group.estimated_input_tokens;
  return (
    <div className="group-runtime-status tabular" role="group" aria-label="当前群聊状态">
      {group.coalesce_tier && <span className="badge accent" title="动态合并窗口档位">
        {COALESCE_TIERS[group.coalesce_tier]}
      </span>}
      {group.coalesce_pending && <span>合并中</span>}
      {typeof group.quiet_wait_seconds === "number" && typeof group.max_wait_seconds === "number" && (
        <span title="静默等待从最新一条有效消息算起。最长等待从本批第一条消息算起。">
          静默 {seconds(group.quiet_wait_seconds)} · 最长 {seconds(group.max_wait_seconds)}
        </span>
      )}
      {typeof group.inbound_rate_per_min === "number" && <span title="入站速率 R">
        近 60 秒 {group.inbound_rate_per_min.toLocaleString()} 条
      </span>}
      <span>缓存 {group.buffered_messages.toLocaleString()} 条</span>
      <span title={input == null ? "群消息正文与摘要估算" : "按当前主模型请求的文本、轮次和工具定义估算"}>
        {input == null ? "缓冲" : "主模型输入"}约 {(input ?? group.estimated_tokens).toLocaleString()} tok
      </span>
      {group.gate_deferred && <span className="badge filtered">RPM 暂缓门控</span>}
    </div>
  );
}
