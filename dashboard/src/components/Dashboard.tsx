import { useCallback, useEffect, useState } from "react";
import { Activity, AlertTriangle, RefreshCw } from "lucide-react";
import { QueueEvent, QueueMetrics } from "../types";
import QueueCard from "./QueueCard";
import MetricsChart from "./MetricsChart";
import DLQPanel from "./DLQPanel";

interface DashboardProps {
  events: QueueEvent[];
}

export default function Dashboard({ events }: DashboardProps) {
  const [queues, setQueues] = useState<QueueMetrics[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const fetchQueues = useCallback(async () => {
    try {
      const res = await fetch("/api/queues");
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      setQueues(Array.isArray(data) ? data : data.queues ?? []);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to fetch queues");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    fetchQueues();
    const interval = setInterval(fetchQueues, 3000);
    return () => clearInterval(interval);
  }, [fetchQueues]);

  // Collect all dead jobs across queues
  const deadJobs = queues.flatMap((q) =>
    (q.jobs ?? []).filter((j) => j.status === "dead"),
  );

  if (loading) {
    return (
      <div className="flex items-center justify-center py-32">
        <RefreshCw className="h-8 w-8 animate-spin text-blue-400" />
      </div>
    );
  }

  if (error) {
    return (
      <div className="flex flex-col items-center justify-center gap-4 py-32">
        <AlertTriangle className="h-10 w-10 text-red-400" />
        <p className="text-gray-400">
          Could not connect to backend: {error}
        </p>
        <button onClick={fetchQueues} className="btn-primary">
          <RefreshCw className="h-4 w-4" />
          Retry
        </button>
      </div>
    );
  }

  if (queues.length === 0) {
    return (
      <div className="flex flex-col items-center justify-center gap-4 py-32">
        <Activity className="h-10 w-10 text-gray-500" />
        <p className="text-gray-400">No queues found</p>
      </div>
    );
  }

  return (
    <div className="space-y-8">
      {/* Metrics overview */}
      <section>
        <h2 className="mb-4 text-sm font-semibold uppercase tracking-wider text-gray-400">
          Throughput Overview
        </h2>
        <MetricsChart queues={queues} />
      </section>

      {/* Queue cards */}
      <section>
        <h2 className="mb-4 text-sm font-semibold uppercase tracking-wider text-gray-400">
          Queues ({queues.length})
        </h2>
        <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
          {queues.map((q) => (
            <QueueCard
              key={q.name}
              queue={q}
              events={events.filter((e) => e.queue === q.name)}
              onRefresh={fetchQueues}
            />
          ))}
        </div>
      </section>

      {/* DLQ panel */}
      {deadJobs.length > 0 && (
        <section>
          <h2 className="mb-4 text-sm font-semibold uppercase tracking-wider text-gray-400">
            Dead Letter Queue ({deadJobs.length})
          </h2>
          <DLQPanel jobs={deadJobs} onRefresh={fetchQueues} />
        </section>
      )}

      {/* Recent events */}
      {events.length > 0 && (
        <section>
          <h2 className="mb-4 text-sm font-semibold uppercase tracking-wider text-gray-400">
            Recent Events
          </h2>
          <div className="card max-h-64 overflow-y-auto">
            <table className="w-full text-left text-xs">
              <thead className="sticky top-0 bg-surface-card text-gray-400">
                <tr>
                  <th className="pb-2 pr-4 font-medium">Time</th>
                  <th className="pb-2 pr-4 font-medium">Type</th>
                  <th className="pb-2 pr-4 font-medium">Queue</th>
                  <th className="pb-2 font-medium">Job ID</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-surface-border">
                {events.slice(0, 50).map((ev, i) => (
                  <tr key={`${ev.timestamp}-${i}`} className="text-gray-300">
                    <td className="whitespace-nowrap py-1.5 pr-4 font-mono text-gray-500">
                      {new Date(ev.timestamp).toLocaleTimeString()}
                    </td>
                    <td className="py-1.5 pr-4">
                      <span className="badge bg-surface-border text-gray-300">
                        {ev.type}
                      </span>
                    </td>
                    <td className="py-1.5 pr-4 text-gray-300">{ev.queue}</td>
                    <td className="py-1.5 font-mono text-gray-500">
                      {ev.jobId ? ev.jobId.slice(0, 12) : "--"}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}
    </div>
  );
}