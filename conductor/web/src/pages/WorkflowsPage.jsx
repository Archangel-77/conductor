import { useState } from "react";
import { Link } from "react-router-dom";
import { api } from "../api.js";
import { usePolling, formatTime } from "../hooks.js";
import StatusBadge from "../components/StatusBadge.jsx";

const STATUSES = ["pending", "running", "completed", "failed", "cancelled"];

export default function WorkflowsPage() {
  const [status, setStatus] = useState("");
  const [name, setName] = useState("");
  const [page, setPage] = useState(0);
  const limit = 20;

  const { data, error, loading } = usePolling(
    () =>
      api.listWorkflows({
        status: status || undefined,
        name: name || undefined,
        limit,
        offset: page * limit,
      }),
    5000,
    [status, name, page]
  );

  const items = data?.items ?? [];
  const hasNext = items.length === limit;

  return (
    <section>
      <div className="page-head">
        <h2>Workflows</h2>
        <span className="muted">{items.length} shown</span>
      </div>

      <div className="filters">
        <select
          value={status}
          onChange={(e) => {
            setStatus(e.target.value);
            setPage(0);
          }}
        >
          <option value="">All statuses</option>
          {STATUSES.map((s) => (
            <option key={s} value={s}>
              {s}
            </option>
          ))}
        </select>
        <input
          type="text"
          placeholder="Workflow name…"
          value={name}
          onChange={(e) => {
            setName(e.target.value);
            setPage(0);
          }}
        />
      </div>

      {error && <div className="error">Failed to load workflows: {error}</div>}
      {loading && !data && <div className="muted">Loading…</div>}

      {data && (
        <>
          <table className="table">
            <thead>
              <tr>
                <th>Workflow</th>
                <th>Version</th>
                <th>Status</th>
                <th>Created</th>
                <th>Updated</th>
              </tr>
            </thead>
            <tbody>
              {items.map((w) => (
                <tr key={w.workflow_id}>
                  <td>
                    <Link to={`/workflows/${w.workflow_id}`}>{w.name}</Link>
                    <div className="mono muted">{w.workflow_id.slice(0, 8)}</div>
                  </td>
                  <td>v{w.version}</td>
                  <td>
                    <StatusBadge status={w.status} />
                  </td>
                  <td className="muted">{formatTime(w.created_at)}</td>
                  <td className="muted">{formatTime(w.updated_at)}</td>
                </tr>
              ))}
              {items.length === 0 && (
                <tr>
                  <td colSpan={5} className="muted">
                    No workflows match the current filters.
                  </td>
                </tr>
              )}
            </tbody>
          </table>

          <div className="pager">
            <button disabled={page === 0} onClick={() => setPage(page - 1)}>
              ‹ Prev
            </button>
            <span className="muted">Page {page + 1}</span>
            <button disabled={!hasNext} onClick={() => setPage(page + 1)}>
              Next ›
            </button>
          </div>
        </>
      )}
    </section>
  );
}
