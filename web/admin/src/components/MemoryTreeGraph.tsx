import { useEffect, useMemo, useState } from "react";
import { ArrowUpRight, ChevronDown, ChevronRight, FolderTree, Network, Sparkles, Zap } from "lucide-react";
import type { MemoryEdge, MemoryNode, MemoryStatus, MemoryTree } from "../types";

export const MEMORY_STATUS: Record<MemoryStatus, string> = {
  active: "活跃",
  hot_shortcut: "热捷径",
  folded_archive: "折叠归档",
  superseded: "已替换",
};

export const NODE_TYPES = { root: "根节点", topic: "主题", leaf: "叶子" };

const STATUS_TONES: Record<MemoryStatus, string> = {
  active: "ok",
  hot_shortcut: "warning",
  folded_archive: "skipped",
  superseded: "error",
};

export function MemoryStatusBadge({ status }: { status: MemoryStatus }) {
  return (
    <span className={`badge ${STATUS_TONES[status]}`}>
      {status === "hot_shortcut" && <Zap size={11} aria-hidden="true" />}
      {MEMORY_STATUS[status]}
    </span>
  );
}

export function CueTerms({ terms, limit }: { terms: string[]; limit?: number }) {
  const unique = [...new Set(terms.map(term => term.trim()).filter(Boolean))];
  const shown = limit ? unique.slice(0, limit) : unique;
  if (!shown.length) return null;
  const hidden = unique.length - shown.length;
  return (
    <span className="memory-tags">
      {shown.map(term => (
        <span className="memory-tag" key={term}>
          {term}
        </span>
      ))}
      {hidden > 0 && <span className="memory-tag memory-tag-more">+{hidden}</span>}
    </span>
  );
}

interface Branch {
  node: MemoryNode;
  edge?: MemoryEdge;
  children: Branch[];
  leafCount: number;
  activeLeafCount: number;
  containsSelection: boolean;
}

function buildGraph(tree: MemoryTree, status: MemoryStatus | "", selectedId: string) {
  const nodes = new Map(tree.nodes.map(node => [node.id, node]));
  const children = new Map<string, MemoryEdge[]>();
  const incoming = new Set<string>();
  const shortcuts: MemoryEdge[] = [];
  for (const edge of tree.edges) {
    if (!nodes.has(edge.parent_id) || !nodes.has(edge.child_id)) continue;
    if (edge.edge_kind === "shortcut") {
      if (!status || nodes.get(edge.child_id)?.status === status) shortcuts.push(edge);
      continue;
    }
    const outgoing = children.get(edge.parent_id) ?? [];
    outgoing.push(edge);
    children.set(edge.parent_id, outgoing);
    incoming.add(edge.child_id);
  }

  const visited = new Set<string>();
  function visit(node: MemoryNode, edge?: MemoryEdge): Branch | null {
    if (visited.has(node.id)) return null;
    visited.add(node.id);
    const branches = (children.get(node.id) ?? [])
      .map(childEdge => visit(nodes.get(childEdge.child_id)!, childEdge))
      .filter((branch): branch is Branch => branch !== null);
    if (status && node.status !== status && branches.length === 0 && node.id !== selectedId) {
      return null;
    }
    const isLeaf = node.node_type === "leaf";
    const isActiveLeaf = isLeaf && (node.status === "active" || node.status === "hot_shortcut");
    return {
      node,
      edge,
      children: branches,
      leafCount: Number(isLeaf) + branches.reduce((sum, branch) => sum + branch.leafCount, 0),
      activeLeafCount:
        Number(isActiveLeaf) + branches.reduce((sum, branch) => sum + branch.activeLeafCount, 0),
      containsSelection: node.id === selectedId || branches.some(branch => branch.containsSelection),
    };
  }

  const roots = tree.nodes.filter(node => node.node_type === "root" || !incoming.has(node.id));
  const forest = [...roots, ...tree.nodes]
    .map(node => visit(node))
    .filter((branch): branch is Branch => branch !== null);
  return { forest, nodes, shortcuts };
}

export function MemoryTreeGraph({
  tree,
  selectedId,
  status,
  leafRows,
  onSelect,
}: {
  tree: MemoryTree;
  selectedId: string;
  status: MemoryStatus | "";
  leafRows: boolean;
  onSelect: (id: string) => void;
}) {
  const { forest, nodes, shortcuts } = useMemo(
    () => buildGraph(tree, status, selectedId),
    [tree, status, selectedId],
  );
  const [collapsed, setCollapsed] = useState<Set<string>>(new Set());

  useEffect(() => {
    if (!selectedId) return;
    setCollapsed(current => {
      if (!current.size) return current;
      const next = new Set(current);
      let branch = forest.find(root => root.containsSelection);
      while (branch && branch.node.id !== selectedId) {
        next.delete(branch.node.id);
        branch = branch.children.find(child => child.containsSelection);
      }
      return next;
    });
  }, [forest, selectedId]);

  function toggleBranch(id: string) {
    setCollapsed(current => {
      const next = new Set(current);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });
  }

  function renderBranch(branch: Branch) {
    const { node, edge } = branch;
    if (!leafRows && node.node_type === "leaf" && node.id !== selectedId) return null;
    const isCollapsed = collapsed.has(node.id);
    const isOpen = !isCollapsed;
    const pathCost = node.path_cost ?? node.full_path_cost;
    const ratio = pathCost != null && tree.budget > 0 ? Math.min(100, (pathCost / tree.budget) * 100) : 0;
    const isLeaf = node.node_type === "leaf";
    const isTopic = node.node_type === "topic";
    const isRoot = node.node_type === "root";
    const isPruned = !isRoot && !node.visible_under_budget;
    const leafBody = node.summary_text.trim() || node.title || `节点 #${node.id}`;

    return (
      <li key={node.id} className="memory-branch" data-kind={node.node_type}>
        <div className="memory-tree-row" data-pruned={isPruned}>
          {branch.children.length > 0 ? (
            <button
              type="button"
              className="memory-branch-toggle ghost"
              aria-expanded={isOpen}
              aria-label={`${isOpen ? "折叠" : "展开"} ${node.title}`}
              onClick={() => toggleBranch(node.id)}
            >
              {isOpen ? <ChevronDown size={15} /> : <ChevronRight size={15} />}
            </button>
          ) : (
            <span className="memory-branch-spacer" aria-hidden="true" />
          )}

          <button
            type="button"
            className="memory-node"
            data-kind={node.node_type}
            data-status={node.status}
            aria-pressed={selectedId === node.id}
            onClick={() => onSelect(node.id)}
          >
            {isRoot && (
              <div className="memory-root-card">
                <div className="memory-node-heading">
                  <span className="memory-kind-icon">
                    <Network size={15} aria-hidden="true" />
                  </span>
                  <strong>{node.title || (tree.scope_type === "user" ? "个人记忆" : "群记忆")}</strong>
                  <span className="memory-count-meta mono">
                    {branch.children.length} 主题 · {branch.activeLeafCount}/{branch.leafCount} 活跃叶
                  </span>
                  <span className="memory-node-id mono">#{node.id}</span>
                </div>
                {node.summary_text && (
                  <div className="memory-root-impression">
                    <small>
                      <Sparkles size={12} aria-hidden="true" />
                      {tree.scope_type === "user" ? "人物树整体印象" : "根级概括"}
                    </small>
                    <p>{node.summary_text}</p>
                  </div>
                )}
              </div>
            )}

            {isTopic && (
              <div className="memory-topic-card">
                <div className="memory-node-heading">
                  <FolderTree size={14} className="memory-topic-icon" aria-hidden="true" />
                  <strong>{node.title || `主题 #${node.id}`}</strong>
                  <span className="memory-count-meta">
                    {branch.leafCount} 叶
                  </span>
                  {node.status !== "active" && <MemoryStatusBadge status={node.status} />}
                  {node.has_embedding && (
                    <span className="memory-vec-pill mono" title={`已索引 ${node.embedding_dim} 维语义向量`}>
                      Vec {node.embedding_dim}d
                    </span>
                  )}
                  <span className="memory-cost-inline mono">
                    {edge && `边 ${edge.edge_cost.toFixed(1)} · `}
                    路径 {pathCost?.toFixed(1) ?? "—"}
                  </span>
                </div>
                {node.summary_text && (
                  <p className="memory-node-impression">{node.summary_text}</p>
                )}
                <CueTerms terms={node.cue_terms} limit={5} />
              </div>
            )}

            {isLeaf && (
              <div className="memory-leaf-row">
                <div className="memory-leaf-main">
                  <span className="memory-status-dot" data-status={node.status} aria-hidden="true" />
                  <div className="memory-leaf-body">
                    <p className="memory-leaf-text">{leafBody}</p>
                    <div className="memory-leaf-meta">
                      <MemoryStatusBadge status={node.status} />
                      {node.has_embedding && (
                        <span className="memory-vec-pill mono">Vec {node.embedding_dim}d</span>
                      )}
                      {node.utility_score !== 0 && (
                        <span className="memory-meta-pill mono">
                          效用 {node.utility_score > 0 ? "+" : ""}{node.utility_score.toFixed(1)}
                        </span>
                      )}
                      {node.source_msg_ids.length > 0 && (
                        <span className="memory-meta-pill">
                          {node.source_msg_ids.length} 条原消息
                        </span>
                      )}
                      {isPruned && <span className="memory-meta-pill memory-pruned-pill">超出预算已剪枝</span>}
                    </div>
                  </div>
                </div>
                <div className="memory-leaf-cost" title={isPruned ? "超出当前预算，默认召回剪枝" : "当前预算内可达"}>
                  <span className="mono">
                    {edge ? `边 ${edge.edge_cost.toFixed(1)} · ` : ""}
                    {pathCost?.toFixed(1) ?? "—"}/{tree.budget}
                  </span>
                  <span className="memory-mini-bar" aria-hidden="true">
                    <span
                      className="memory-mini-bar-fill"
                      data-over={isPruned}
                      style={{ width: `${ratio}%` }}
                    />
                  </span>
                </div>
              </div>
            )}
          </button>
        </div>

        {isOpen && branch.children.length > 0 && (
          <ul className="memory-tree-list memory-tree-rail">
            {branch.children.map(renderBranch)}
          </ul>
        )}
      </li>
    );
  }

  const hasVisible =
    forest.length > 0 &&
    !(!leafRows && forest.every(branch => branch.node.node_type === "leaf" && !branch.containsSelection));

  return (
    <section className="memory-graph" aria-label="记忆树层级">
      {hasVisible ? (
        <ul className="memory-tree-list">{forest.map(renderBranch)}</ul>
      ) : (
        <p className="empty-state">当前筛选下没有可见节点。</p>
      )}

      {shortcuts.length > 0 && (
        <div className="memory-shortcuts">
          <div className="memory-shortcuts-head">
            <h3>
              <Zap size={14} aria-hidden="true" /> 热捷径直达边
            </h3>
            <span className="badge warning">{shortcuts.length}</span>
          </div>
          <div className="memory-shortcuts-list">
            {shortcuts.map(edge => (
              <button
                type="button"
                key={`${edge.parent_id}:${edge.child_id}`}
                data-pruned={!edge.visible_under_budget}
                onClick={() => onSelect(edge.child_id)}
              >
                <ArrowUpRight size={14} aria-hidden="true" />
                <span className="memory-shortcut-label">
                  {nodes.get(edge.parent_id)?.title || `#${edge.parent_id}`} →{" "}
                  <strong>{nodes.get(edge.child_id)?.title || `#${edge.child_id}`}</strong>
                </span>
                <small className="mono">
                  边 {edge.edge_cost.toFixed(1)} ·{" "}
                  {edge.visible_under_budget ? `路径 ${edge.path_cost?.toFixed(1)}` : "已剪枝"}
                </small>
              </button>
            ))}
          </div>
        </div>
      )}
    </section>
  );
}
