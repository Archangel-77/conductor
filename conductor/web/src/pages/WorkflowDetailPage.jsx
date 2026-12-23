import { useState } from "react";
import { Link, useParams } from "react-router-dom";
import { api } from "../api.js";
import { usePolling, formatTime } from "../hooks.js";
import StatusBadge, { statusColor } from "../components/StatusBadge.jsx";

const NODE_W = 150;
const NODE_H = 44;
const COL_GAP = 80;
const ROW_GAP = 36;
const PAD = 20;

// Longest-path level for each node (left-to-right columns in the DAG view).
function computeLevels(nodes) {
  const byName = new Map(nodes.map((n) => [n.node_name, n]));
  const levels = new Map();

  function resolve(name, stack) {
    if (levels.has(name)) return levels.get(name);
    if (stack.has(name)) return 0;
    const node = byName.get(name);
    if (!node) return 0;
    stack.add(name);
    let level = 0;
    (node.depends_on_nodes || []).forEach((dep) => {
      level = Math.max(level, resolve(dep, stack) + 1);
    });
    stack.delete(name);
    levels.set(name, level);
    return level;
  }

  nodes.forEach((n) => resolve(n.node_name, new Set()));
  return levels;
}

function layoutDag(nodes) {
  const levels = computeLevels(nodes);
  const columns = new Map();
  nodes.forEach((node) => {
    const level = levels.get(node.node_name) || 0;
    if (!columns.has(level)) columns.set(level, []);
    columns.get(level).push(node);
  });

  const positions = new Map();
  let maxRows = 1;
  columns.forEach((columnNodes, level) => {
    maxRows = Math.max(maxRows, columnNodes.length);
    columnNodes.forEach((node, index) => {
      positions.set(node.node_name, {
        x: PAD + level * (NODE_W + COL_GAP),
        y: PAD + index * (NODE_H + ROW_GAP),
      });
    });
  });

  const maxLevel = Math.max(0, ...Array.from(levels.values()));
  return {
    positions,
    width: PAD * 2 + (maxLevel + 1) * NODE_W + maxLevel * COL_GAP,
    height: PAD * 2 + maxRows * NODE_H + (maxRows - 1) * ROW_GAP,
  };
}

function DagView({ nodes, edges }) {
  if (!nodes || nodes.length === 0) {
    return <p className="muted">This workflow has no nodes.</p>;
  }
  const { positions, width, height } = layoutDag(nodes);

  return (
    <div className="dag-wrap">
      <svg
        className="dag"
        width={width}
        height={height}
        viewBox={`0 0 ${width} ${height}`}
        role="img"
        aria-label="Workflow DAG"
      >
        <defs>
          <marker
            id="dag-arrow"
            markerWidth="8"
            markerHeight="8"
            refX="8"
            refY="4"
            orient="auto"
          >
            <path d="M0,0 L8,4 L0,8 Z" fill="#94a3b8" />
          </marker>
        </defs>

        {(edges || []).map((edge, index) => {
          const from = positions.get(edge.from);
          const to = positions.get(edge.to);
          if (!from || !to) return null;
          const x1 = from.x + NODE_W;
          const y1 = from.y + NODE_H / 2;
          const x2 = to.x;
          const y2 = to.y + NODE_H / 2;
          const mid = (x1 + x2) / 2;
          return (
            <path
              key={`${edge.from}->${edge.to}-${index}`}
              d={`M ${x1} ${y1} C ${mid} ${y1}, ${mid} ${y2}, ${x2} ${y2}`}
              fill="none"
              stroke="#94a3b8"
              strokeWidth="1.5"
              markerEnd="url(#dag-arrow)"
            />
          );
        })}

        {nodes.map((node) => {
          const pos = positions.get(node.node_name);
          if (!pos) return null;
          const color = statusColor(node.status);
          return (
            <g key={node.task_id} transform={`translate(${pos.x}, ${pos.y})`}>
              <title>{`${node.node_name}: ${node.status}`}</title>
              <rect
                width={NODE_W}
                height={NODE_H}
                rx="8"
                fill="#1e293b"
                stroke={color}
                strokeWidth="2"
              />
              <text x={NODE_W / 2} y={18} textAnchor="middle" className="dag-node-name">
                {node.node_name}
              </text>
              <text
                x={NODE_W / 2}
                y={33}
                textAnchor="middle"
                className="dag-node-status"
                fill={color}
              >
                {node.status}
              </text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}

export default function WorkflowDetailPage() {
  const { id } = useParams();
  const [notice, setNotice] = useState(null);
  const { data, error, loading, reload } = usePolling(() => api.getWorkflow(id), 3000, [id]);

  async function onCancel() {
    try {
      await api.cancelWorkflow(id);
      setNotice("Workflow cancelled.");
      reload();
    } catch (err) {
      setNotice(err.message || String(err));
    }
  }

  if (error) return <div className="error">Failed to load workflow: {error}</div>;
  if (loading && !data) return <div className="muted">Loading…</div>;
  if (!data) return <div className="muted">Workflow not found.</div>;

  const workflow = data.workflow;
  const nodes = data.nodes || [];
  const cancellable = workflow.status === "pending" || workflow.status === "running";

  return (
    <section>
      <div className="page-head">
        <h2>
          <Link to="/workflows" className="back">
            ‹ Workflows
          </Link>
          <span>
            {workflow.name} <span className="muted">v{workflow.version}</span>
          </span>
        </h2>
        <StatusBadge status={workflow.status} />
      </div>

      {notice && <div className="notice">{notice}</div>}

      <div className="card">
        <h3>DAG</h3>
        <DagView nodes={nodes} edges={data.edges} />
      </div>

      <div className="card">
        <h3>Nodes ({nodes.length})</h3>
        <table className="table">
          <thead>
            <tr>
              <th>Node</th>
              <th>Status</th>
              <th>Type</th>
              <th>Depends on</th>
              <th>Condition</th>
              <th>Attempt</th>
              <th>Error</th>
            </tr>
          </thead>
          <tbody>
            {nodes.map((node) => (
              <tr key={node.task_id}>
                <td>
                  <Link to={`/tasks/${node.task_id}`}>{node.node_name}</Link>
                </td>
                <td>
                  <StatusBadge status={node.status} />
                </td>
                <td className="mono">{node.task_type}</td>
                <td>
                  {node.depends_on_nodes?.length ? node.depends_on_nodes.join(", ") : "—"}
                </td>
                <td className="mono">{node.condition_name || "—"}</td>
                <td>{node.attempt}</td>
                <td className="mono error-text">{node.error_message || "—"}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {cancellable && (
          <div className="actions" style={{ marginTop: 12 }}>
            <button className="danger" onClick={onCancel}>
              Cancel workflow
            </button>
          </div>
        )}
      </div>

      <div className="grid">
        <div className="card">
          <h3>Overview</h3>
          <dl className="kv">
            <dt>Workflow ID</dt>
            <dd className="mono">{workflow.workflow_id}</dd>
            <dt>Name</dt>
            <dd>{workflow.name}</dd>
            <dt>Version</dt>
            <dd>v{workflow.version}</dd>
            <dt>Created</dt>
            <dd>{formatTime(workflow.created_at)}</dd>
            <dt>Updated</dt>
            <dd>{formatTime(workflow.updated_at)}</dd>
          </dl>
        </div>
        <div className="card">
          <h3>Inputs</h3>
          <pre className="code">{JSON.stringify(workflow.inputs, null, 2)}</pre>
        </div>
      </div>
    </section>
  );
}
