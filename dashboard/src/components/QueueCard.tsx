import { useState } from "react";
import { ChevronDown, ChevronUp, Pause, Play } from "lucide-react";
import { QueueEvent, QueueMetrics, JobStatus } from "../types";
import JobsTable from "./JobsTable";

interface QueueCardProps {
  queue: QueueMetrics;
  events: QueueEvent[];
  onRefresh: () => void;
}

const STATUS_COLORS: Record<JobStatus, string> = {
  waiting: "bg-status-waiting/20 text-status-waiting",
  active: "bg-status-active/20 text-status-active",
  completed: "bg-status-completed/20 text-status-completed",
  failed: "bg-status-failed/20 text-status-failed",
  dead: "bg-status-dead/20 text-status-dead",
};

export default function QueueCard({ queue, events, onRefresh }: QueueCardProps) {
  const [expanded, setExpanded] = useState(false);
  const [toggling, setToggling] = useState(false);

  const handleTogglePause = async () => {
    setToggling(true);
    try {
      const action = queue.paused ? "resume" : "pause";
      await fetch(`/api/queues/${encodeURIComponent(queue.name)}/${action}`, {
        method: "POST",
      });
      onRefresh();
    } catch {
      // Silently fail -- next poll will update
    } finally {
      setToggling(false);
    }
  };

  const statusEntries = Object.entries(queue.counts) as [JobStatus, number][];

  return (
    <div className="card space-y-3">
      {/* Header */}
      <div className="flex items-center justify-between">
        <div className="flex items-center gap-3">
          <h3 className="text-base font-semibold text-white">{queue.name}</h3>
          {queue.paused && (
            <span className="badge bg-yellow-500/20 text-yellow-400">
              Paused
            </span>
          )}
        </div>
        <div className="flex items-center gap-2">
          <button
            onClick={handleTogglePause}
            disabled={toggling}
            className="btn-ghost"
            title={queue.paused ? "Resume queue" : "Pause queue"}
          >
            {queue.paused ? (
              <Play className="h-4 w-4 text-green-400" />
            ) : (
              <Pause className="h-4 w-4 text-yellow-400" />
            )}
          </button>
          <button
            onClick={() => setExpanded((v) => !v)}
            className="btn-ghost"
            title={expanded ? "Collapse" : "Expand"}
          >
            {expanded ? (
              <ChevronUp className="h-4 w-4" />
            ) : (
              <ChevronDown className="h-4 w-4" />
            )}
          </button>
        </div>
      </div>

      {/* Status badges */}
      <div className="flex flex-wrap gap-2">
        {statusEntries.map(([status, count]) => (
          <span key={status} className={`badge ${STATUS_COLORS[status]}`}>
            {status}: {count}
          </span>
        ))}
      </div>

      {/* Throughput stats */}
      <div className="flex gap-4 text-xs text-gray-400">
        <span>
          Processed:{" "}
          <span className="font-medium text-gray-200">{queue.processed}</span>
        </span>
        <span>
          Failed:{" "}
          <span className="font-medium text-red-400">{queue.failed}</span>
        </span>
        <span>
          Dead:{" "}
          <span className="font-medium text-purple-400">{queue.dead}</span>
        </span>
      </div>

      {/* Recent events indicator */}
      {events.length > 0 && (
        <p className="text-xs text-gray-500">
          {events.length} recent event{events.length > 1 ? "s" : ""}
        </p>
      )}

      {/* Expanded jobs table */}
      {expanded && (
        <div className="mt-2 border-t border-surface-border pt-3">
          <JobsTable
            queueName={queue.name}
            jobs={queue.jobs ?? []}
            onRefresh={onRefresh}
          />
        </div>
      )}
    </div>
  );
}
