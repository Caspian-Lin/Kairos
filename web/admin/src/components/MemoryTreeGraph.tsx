import { ArrowUpRight } from "lucide-react";
import type { MemoryEdge, MemoryNode, MemoryStatus, MemoryTree } from "../types";

export const MEMORY_STATUS: Record<MemoryStatus, string> = {
  active: "活跃",
  hot_shortcut: "热捷径",
  folded_archive: "折叠归档",
  superseded: "已替换",
};

const NODE_TYPES = { root: "根", topic: "主题", leaf: "叶子" };

export function MemoryTreeGraph({ tree, selectedId, onSelect }: {
  tree: MemoryTree;
  selectedId: string;
  onSelect: (id: string) => void;
}) {
  const nodes = new Map(tree.nodes.map(node => [node.id, node]));
  const children = new Map<string, MemoryEdge[]>();
  const incoming = new Set<string>();
  const shortcuts: MemoryEdge[] = [];
  for (const edge of tree.edges) {
    if (!nodes.has(edge.parent_id) || !nodes.has(edge.child_id)) continue;
    if (edge.edge_kind === "shortcut") {
      shortcuts.push(edge);
    } else {
      const outgoing = children.get(edge.parent_id) ?? [];
      outgoing.push(edge);
      children.set(edge.parent_id, outgoing);
      incoming.add(edge.child_id);
    }
  }

  const ordered: { node: MemoryNode; depth: number; edge?: MemoryEdge }[] = [];
  const visited = new Set<string>();
  const roots = tree.nodes.filter(node => node.node_type === "root" || !incoming.has(node.id));
  for (const root of [...roots, ...tree.nodes]) {
    const pending: typeof ordered = [{ node: root, depth: 0 }];
    while (pending.length > 0) {
      const row = pending.pop()!;
      if (visited.has(row.node.id)) continue;
      ordered.push(row);
      visited.add(row.node.id);
      const next = children.get(row.node.id) ?? [];
      for (const edge of [...next].reverse()) {
        const node = nodes.get(edge.child_id);
        if (node) pending.push({ node, depth: row.depth + 1, edge });
      }
    }
  }

  if (!ordered.length) return <p className="empty-state">该范围暂无记忆节点。</p>;

  return (
    <section className="panel panel-pad memory-graph" aria-label="记忆树层级">
      <ul className="memory-tree-list">
        {ordered.map(({ node, depth, edge }) => (
          <li className="memory-tree-row" key={node.id} data-pruned={!node.visible_under_budget}
            style={{ marginInlineStart: `${Math.min(depth, 6) * 1.3}rem` }}>
            {edge && <span className="memory-connector" aria-hidden="true" />}
            <button type="button" className="memory-node" aria-pressed={selectedId === node.id}
              onClick={() => onSelect(node.id)}>
              <span className="badge">{NODE_TYPES[node.node_type]}</span>
              <strong>{node.title || `节点 ${node.id}`}</strong>
              <span className="badge">{MEMORY_STATUS[node.status]}</span>
              <small className="mono">
                {edge && `边 ${edge.edge_cost.toFixed(1)} · `}
                {node.path_cost === null ? "超出视野" : `路径 ${node.path_cost.toFixed(1)}`}
              </small>
              {node.cue_terms.length > 0 && <small className="memory-cues">{node.cue_terms.join(" · ")}</small>}
            </button>
          </li>
        ))}
      </ul>
      {shortcuts.length > 0 && (
        <div className="memory-shortcuts" aria-label="热捷径">
          <h3>热捷径</h3>
          {shortcuts.map(edge => (
            <button type="button" key={`${edge.parent_id}:${edge.child_id}`}
              data-pruned={!edge.visible_under_budget} onClick={() => onSelect(edge.child_id)}>
              <span className="memory-shortcut-edge" aria-hidden="true" /><ArrowUpRight size={14} aria-hidden="true" />
              <span>{nodes.get(edge.parent_id)?.title} → {nodes.get(edge.child_id)?.title}</span>
              <small className="mono">
                边 {edge.edge_cost.toFixed(1)} · {edge.path_cost === null ? "超出视野" : `路径 ${edge.path_cost.toFixed(1)}`}
              </small>
            </button>
          ))}
        </div>
      )}
    </section>
  );
}
