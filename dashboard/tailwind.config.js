/** @type {import('tailwindcss').Config} */
export default {
  content: ["./index.html", "./src/**/*.{js,ts,jsx,tsx}"],
  theme: {
    extend: {
      colors: {
        surface: {
          bg: "#0f172a",
          card: "#1e293b",
          border: "#334155",
        },
        status: {
          waiting: "#f59e0b",
          active: "#3b82f6",
          completed: "#22c55e",
          failed: "#ef4444",
          dead: "#8b5cf6",
        },
      },
    },
  },
  plugins: [],
};
