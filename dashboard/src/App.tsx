import { Activity } from "lucide-react";
import { useWebSocket } from "./hooks/useWebSocket";
import Dashboard from "./components/Dashboard";

function App() {
  const wsUrl = `${window.location.protocol === "https:" ? "wss:" : "ws:"}//${window.location.host}/ws`;
  const { events, connected, clearEvents } = useWebSocket(wsUrl);

  return (
    <div className="min-h-screen bg-surface-bg">
      {/* Header */}
      <header className="sticky top-0 z-30 border-b border-surface-border bg-surface-card/80 backdrop-blur-sm">
        <div className="mx-auto flex max-w-7xl items-center justify-between px-4 py-3 sm:px-6 lg:px-8">
          <div className="flex items-center gap-3">
            <Activity className="h-6 w-6 text-blue-400" />
            <h1 className="text-lg font-semibold text-white">
              Task Queue Dashboard
            </h1>
          </div>
          <div className="flex items-center gap-4">
            <div className="flex items-center gap-2 text-sm">
              <span
                className={`inline-block h-2 w-2 rounded-full ${
                  connected ? "bg-green-400 animate-pulse" : "bg-red-400"
                }`}
              />
              <span className="text-gray-400">
                {connected ? "Connected" : "Disconnected"}
              </span>
            </div>
            {events.length > 0 && (
              <button onClick={clearEvents} className="btn-ghost text-xs">
                Clear events ({events.length})
              </button>
            )}
          </div>
        </div>
      </header>

      {/* Main content */}
      <main className="mx-auto max-w-7xl px-4 py-6 sm:px-6 lg:px-8">
        <Dashboard events={events} />
      </main>
    </div>
  );
}

export default App;
