import { useEffect, useMemo, useState } from "react";
import { ArrowUpRight, ChevronDown, ChevronRight, Network, Zap } from "lucide-react";
import type { MemoryEdge, MemoryNode, MemoryStatus, MemoryTree } from "../types";

export const MEMORY_STATUS: Record<MemoryStatus, string> = {
  active: "活跃",
  hot_shortcut: "热捷径",
  folded_archive: "折叠归档",
  superseded: "已替换",
};

export const NODE_TYPES = { root: "根节点", topic: "主题", leaf: "叶子" };

const STATUS_TONES = { active: "ok", hot_shortcut: "warning", folded_archive: "skipped", superseded: "error" };

export function MemoryStatusBadge({ status }: { status: MemoryStatus }) {
  return <span className={`badge ${STATUS_TONES[status]}`}>
    {status === "hot_shortcut" && <Zap size={12} aria-hidden="true" />}{MEMORY_STATUS[status]}
  </span>;
}

export function CueTerms({ terms }: { terms: string[] }) {
  return terms.length > 0 && <span className="memory-tags">
    {[...new Set(terms)].map(term => <span className="memory-tag" key={term}>{term}</span>)}
  </span>;
}

interface Branch {
  node: MemoryNode;
  children: Branch[];
  leafCount: number;
  cues: string[];
  containsSelection: boolean;
}

function buildGraph(tree: MemoryTree, status: MemoryStatus | "", selectedId: string) {
  const nodes = new Map(tree.nodes.map(node => [node.id, node]));
  const children = new Map<string, string[]>();
  const incoming = new Set<string>();
  const shortcuts: MemoryEdge[] = [];
  for (const edge of tree.edges) {
    if (!nodes.has(edge.parent_id) || !nodes.has(edge.child_id)) continue;
    if (edge.edge_kind === "shortcut") {
      if (!status || nodes.get(edge.child_id)?.status === status) shortcuts.push(edge);
      continue;
    }
    const outgoing = children.get(edge.parent_id) ?? [];
    outgoing.push(edge.child_id);
    children.set(edge.parent_id, outgoing);
    incoming.add(edge.child_id);
  }

  const visited = new Set<string>();
  function visit(node: MemoryNode): Branch | null {
    if (visited.has(node.id)) return null;
    visited.add(node.id);
    const branches = (children.get(node.id) ?? [])
      .map(id => visit(nodes.get(id)!))
      .filter((branch): branch is Branch => branch !== null);
    if (status && node.status !== status && branches.length === 0 && node.id !== selectedId) return null;
    return {
      node,
      children: branches,
      leafCount: Number(node.node_type === "leaf") + branches.reduce((sum, branch) => sum + branch.leafCount, 0),
      cues: [...new Set([...node.cue_terms, ...branches.flatMap(branch => branch.cues)])].slice(0, 6),
      containsSelection: node.id === selectedId || branches.some(branch => branch.containsSelection),
    };
  }

  const roots = tree.nodes.filter(node => node.node_type === "root" || !incoming.has(node.id));
  const forest = [...roots, ...tree.nodes].map(visit).filter((branch): branch is Branch => branch !== null);
  return { forest, nodes, shortcuts };
}

export function MemoryTreeGraph({ tree, selectedId, status, leafRows, onSelect }: {
  tree: MemoryTree;
  selectedId: string;
  status: MemoryStatus | "";
  leafRows: boolean;
  onSelect: (id: string) => void;
}) {
  const { forest, nodes, shortcuts } = useMemo(() => buildGraph(tree, status, selectedId), [tree, status, selectedId]);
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

  function renderBranch(branch: Branch) {
    const { node } = branch;
    if (!leafRows && node.node_type === "leaf" && node.id !== selectedId) return null;
    const hidden = collapsed.has(node.id);
    const open = !hidden;
    const pathCost = node.path_cost ?? node.full_path_cost;
    const isLeaf = node.node_type === "leaf";
    const isRoot = node.node_type === "root";
    return <li key={node.id} className="memory-branch" data-kind={node.node_type}>
      <div className="memory-tree-row" data-pruned={isLeaf && !node.visible_under_budget}>
        {branch.children.length > 0 && <button type="button" className="memory-branch-toggle ghost"
          aria-expanded={open} aria-label={`${open ? "折叠" : "展开"} ${node.title}`}
          onClick={() => setCollapsed(current => {
            const next = new Set(current);
            if (hidden) next.delete(node.id);
            else next.add(node.id);
            return next;
          })}>
          {open ? <ChevronDown size={16} /> : <ChevronRight size={16} />}
        </button>}
        <button type="button" className="memory-node" aria-pressed={selectedId === node.id}
          onClick={() => onSelect(node.id)}>
          <span className="memory-node-heading">
            {isRoot && <Network size={17} aria-hidden="true" />}
            <strong>{node.title || `节点 ${node.id}`}</strong>
            {node.node_type === "topic" && <small>{branch.leafCount} 片叶子</small>}
            <MemoryStatusBadge status={node.status} />
            {node.has_embedding && <span className="badge info-blue mono">Vec {node.embedding_dim}d</span>}
          </span>
          {!isLeaf && node.summary_text && <span className="memory-node-impression">
            {isRoot && tree.scope_type === "user" && <small>当前人物树整体印象</small>}
            <span>{node.summary_text}</span>
          </span>}
          {isLeaf && <span className="memory-node-metrics">
            <span className="memory-path mono"
              title={node.visible_under_budget ? "当前模式可达" : "当前模式已剪枝"}>
              路径 {pathCost?.toFixed(1) ?? "—"} / {tree.budget}
            </span>
            {pathCost != null && <meter aria-label="路径预算用量" min={0} max={tree.budget} value={Math.min(pathCost, tree.budget)} />}
            {!node.visible_under_budget && <small>已剪枝</small>}
            {node.utility_score !== 0 && <small>效用 {node.utility_score.toFixed(2)}</small>}
          </span>}
          <CueTerms terms={branch.cues} />
        </button>
      </div>
      {open && branch.children.length > 0 && <ul className="memory-tree-list memory-tree-rail">
        {branch.children.map(renderBranch)}
      </ul>}
    </li>;
  }

  return <section className="memory-graph" aria-label="记忆树层级">
    {!forest.length || (!leafRows && forest.every(branch => branch.node.node_type === "leaf" && !branch.containsSelection))
      ? <p className="empty-state">当前筛选下没有可见节点。</p>
      : <ul className="memory-tree-list">{forest.map(renderBranch)}</ul>}
    {shortcuts.length > 0 && <div className="memory-shortcuts">
      <h3><Zap size={15} aria-hidden="true" /> 热捷径 <span className="badge warning">{shortcuts.length}</span></h3>
      {shortcuts.map(edge => <button type="button" key={`${edge.parent_id}:${edge.child_id}`}
        data-pruned={!edge.visible_under_budget} onClick={() => onSelect(edge.child_id)}>
        <ArrowUpRight size={15} aria-hidden="true" />
        <span>{nodes.get(edge.parent_id)?.title} → {nodes.get(edge.child_id)?.title}</span>
        <small className="mono">边 {edge.edge_cost.toFixed(1)} · {edge.visible_under_budget ? `路径 ${edge.path_cost?.toFixed(1)}` : "已剪枝"}</small>
      </button>)}
    </div>}
  </section>;
}
