import { useState } from "react";
import { Trash2 } from "lucide-react";
import { Job, JobStatus } from "../types";

interface JobsTableProps {
  queueName: string;
  jobs: Job[];
  onRefresh: () => void;
}

const TABS: JobStatus[] = ["waiting", "active", "completed", "failed"];

const STATUS_DOT_COLORS: Record<JobStatus, string> = {
  waiting: "bg-status-waiting",
  active: "bg-status-active",
  completed: "bg-status-completed",
  failed: "bg-status-failed",
  dead: "bg-status-dead",
};

const TAB_COLORS: Record<JobStatus, string> = {
  waiting: "border-status-waiting text-status-waiting",
  active: "border-status-active text-status-active",
  completed: "border-status-completed text-status-completed",
  failed: "border-status-failed text-status-failed",
  dead: "border-status-dead text-status-dead",
};

function formatTimestamp(ts?: string): string {
  if (!ts) return "--";
  const d = new Date(ts);
  return d.toLocaleTimeString(undefined, {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

export default function JobsTable({ queueName, jobs, onRefresh }: JobsTableProps) {
  const [activeTab, setActiveTab] = useState<JobStatus>("waiting");
  const [deleting, setDeleting] = useState<string | null>(null);

  const filteredJobs = jobs.filter((j) => j.status === activeTab);

  const handleDelete = async (jobId: string) => {
    setDeleting(jobId);
    try {
      await fetch(
        `/api/queues/${encodeURIComponent(queueName)}/jobs/${encodeURIComponent(jobId)}`,
        { method: "DELETE" },
      );
      onRefresh();
    } catch {
      // Silently fail
    } finally {
      setDeleting(null);
    }
  };

  return (
    <div className="space-y-3">
      {/* Tabs */}
      <div className="flex gap-1 border-b border-surface-border">
        {TABS.map((tab) => {
          const count = jobs.filter((j) => j.status === tab).length;
          return (
            <button
              key={tab}
              onClick={() => setActiveTab(tab)}
              className={`border-b-2 px-3 py-1.5 text-xs font-medium capitalize transition-colors ${
                activeTab === tab
                  ? TAB_COLORS[tab]
                  : "border-transparent text-gray-500 hover:text-gray-300"
              }`}
            >
              {tab} ({count})
            </button>
          );
        })}
      </div>

      {/* Table */}
      {filteredJobs.length === 0 ? (
        <p className="py-6 text-center text-sm text-gray-500">
          No {activeTab} jobs
        </p>
      ) : (
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="text-gray-400">
              <tr>
                <th className="pb-2 pr-3 font-medium">Status</th>
                <th className="pb-2 pr-3 font-medium">Job ID</th>
                <th className="pb-2 pr-3 font-medium">Name</th>
                <th className="pb-2 pr-3 font-medium">Attempts</th>
                <th className="pb-2 pr-3 font-medium">Progress</th>
                <th className="pb-2 pr-3 font-medium">Created</th>
                <th className="pb-2 font-medium">Actions</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-surface-border">
              {filteredJobs.map((job) => (
                <tr key={job.id} className="text-gray-300">
                  {/* Status dot */}
                  <td className="py-2 pr-3">
                    <span className="flex items-center gap-1.5">
                      <span
                        className={`inline-block h-2 w-2 rounded-full ${STATUS_DOT_COLORS[job.status]}`}
                      />
                      <span className="capitalize">{job.status}</span>
                    </span>
                  </td>

                  {/* Job ID (truncated) */}
                  <td className="py-2 pr-3 font-mono text-gray-500" title={job.id}>
                    {job.id.length > 12 ? `${job.id.slice(0, 12)}...` : job.id}
                  </td>

                  {/* Name */}
                  <td className="py-2 pr-3 text-gray-200">{job.name}</td>

                  {/* Attempts */}
                  <td className="py-2 pr-3">
                    <span className="text-gray-400">
                      {job.attempts}/{job.maxAttempts}
                    </span>
                  </td>

                  {/* Progress bar */}
                  <td className="py-2 pr-3">
                    <div className="flex items-center gap-2">
                      <div className="h-1.5 w-20 overflow-hidden rounded-full bg-surface-border">
                        <div
                          className={`h-full rounded-full transition-all duration-300 ${
                            job.status === "completed"
                              ? "bg-status-completed"
                              : job.status === "failed"
                                ? "bg-status-failed"
                                : "bg-status-active"
                          }`}
                          style={{ width: `${Math.min(100, Math.max(0, job.progress))}%` }}
                        />
                      </div>
                      <span className="w-8 text-right text-gray-500">
                        {Math.round(job.progress)}%
                      </span>
                    </div>
                  </td>

                  {/* Timestamp */}
                  <td className="whitespace-nowrap py-2 pr-3 font-mono text-gray-500">
                    {formatTimestamp(job.createdAt)}
                  </td>

                  {/* Delete */}
                  <td className="py-2">
                    <button
                      onClick={() => handleDelete(job.id)}
                      disabled={deleting === job.id}
                      className="btn-ghost p-1 text-gray-500 hover:text-red-400"
                      title="Delete job"
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
