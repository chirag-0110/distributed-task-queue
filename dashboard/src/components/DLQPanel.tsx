import { useState } from "react";
import { AlertTriangle, RefreshCw, Trash2 } from "lucide-react";
import { Job } from "../types";

interface DLQPanelProps {
  jobs: Job[];
  onRefresh: () => void;
}

export default function DLQPanel({ jobs, onRefresh }: DLQPanelProps) {
  const [loading, setLoading] = useState<string | null>(null);
  const [bulkLoading, setBulkLoading] = useState(false);

  const handleRetrySingle = async (job: Job) => {
    setLoading(job.id);
    try {
      await fetch(
        `/api/queues/${encodeURIComponent(job.queue)}/jobs/${encodeURIComponent(job.id)}/retry`,
        { method: "POST" },
      );
      onRefresh();
    } catch {
      // Silently fail
    } finally {
      setLoading(null);
    }
  };

  const handleDeleteSingle = async (job: Job) => {
    setLoading(job.id);
    try {
      await fetch(
        `/api/queues/${encodeURIComponent(job.queue)}/jobs/${encodeURIComponent(job.id)}`,
        { method: "DELETE" },
      );
      onRefresh();
    } catch {
      // Silently fail
    } finally {
      setLoading(null);
    }
  };

  const handleRetryAll = async () => {
    setBulkLoading(true);
    try {
      // Group by queue and retry all
      const queues = [...new Set(jobs.map((j) => j.queue))];
      await Promise.all(
        queues.map((q) =>
          fetch(`/api/queues/${encodeURIComponent(q)}/retry-dead`, {
            method: "POST",
          }),
        ),
      );
      onRefresh();
    } catch {
      // Silently fail
    } finally {
      setBulkLoading(false);
    }
  };

  const handlePurge = async () => {
    setBulkLoading(true);
    try {
      const queues = [...new Set(jobs.map((j) => j.queue))];
      await Promise.all(
        queues.map((q) =>
          fetch(`/api/queues/${encodeURIComponent(q)}/purge-dead`, {
            method: "POST",
          }),
        ),
      );
      onRefresh();
    } catch {
      // Silently fail
    } finally {
      setBulkLoading(false);
    }
  };

  return (
    <div className="card space-y-4">
      {/* Bulk actions */}
      <div className="flex items-center justify-between">
        <div className="flex items-center gap-2 text-sm text-gray-400">
          <AlertTriangle className="h-4 w-4 text-status-dead" />
          <span>
            {jobs.length} dead job{jobs.length !== 1 ? "s" : ""}
          </span>
        </div>
        <div className="flex gap-2">
          <button
            onClick={handleRetryAll}
            disabled={bulkLoading}
            className="btn-success text-xs"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${bulkLoading ? "animate-spin" : ""}`} />
            Retry All
          </button>
          <button
            onClick={handlePurge}
            disabled={bulkLoading}
            className="btn-danger text-xs"
          >
            <Trash2 className="h-3.5 w-3.5" />
            Purge All
          </button>
        </div>
      </div>

      {/* Jobs list */}
      <div className="divide-y divide-surface-border">
        {jobs.map((job) => (
          <div
            key={`${job.queue}-${job.id}`}
            className="flex items-start justify-between gap-4 py-3"
          >
            <div className="min-w-0 flex-1 space-y-1">
              <div className="flex items-center gap-2">
                <span className="inline-block h-2 w-2 rounded-full bg-status-dead" />
                <span className="text-sm font-medium text-gray-200">
                  {job.name}
                </span>
                <span
                  className="font-mono text-xs text-gray-500"
                  title={job.id}
                >
                  {job.id.length > 12 ? `${job.id.slice(0, 12)}...` : job.id}
                </span>
              </div>
              <div className="text-xs text-gray-400">
                Queue: {job.queue} | Attempts: {job.attempts}/{job.maxAttempts}
              </div>
              {job.error && (
                <div className="mt-1 rounded bg-red-500/10 px-2 py-1 font-mono text-xs text-red-400">
                  {job.error}
                </div>
              )}
            </div>
            <div className="flex shrink-0 gap-1">
              <button
                onClick={() => handleRetrySingle(job)}
                disabled={loading === job.id}
                className="btn-ghost p-1.5 text-gray-400 hover:text-green-400"
                title="Retry job"
              >
                <RefreshCw
                  className={`h-3.5 w-3.5 ${loading === job.id ? "animate-spin" : ""}`}
                />
              </button>
              <button
                onClick={() => handleDeleteSingle(job)}
                disabled={loading === job.id}
                className="btn-ghost p-1.5 text-gray-400 hover:text-red-400"
                title="Delete job"
              >
                <Trash2 className="h-3.5 w-3.5" />
              </button>
            </div>
          </div>
        ))}
      </div>
    </div>
  );
}
