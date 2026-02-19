import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";
import type { ProxyOptions } from "vite";

const createApiProxy = (prefix: string, target: string): ProxyOptions => ({
  target,
  changeOrigin: true,
  rewrite: (path) => (path.startsWith(prefix) ? path.slice(prefix.length) || "/" : path),
  configure: (proxy) => {
    proxy.on("proxyReq", (proxyReq) => {
      proxyReq.removeHeader("cookie");
    });
  },
});

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    strictPort: true,
    proxy: {
      "/api/origination": createApiProxy("/api/origination", "http://localhost:8080"),
      "/api/underwriting": createApiProxy("/api/underwriting", "http://localhost:8081"),
      "/api/ledger": createApiProxy("/api/ledger", "http://localhost:8084"),
      "/api/notification": createApiProxy("/api/notification", "http://localhost:8083"),
    },
  },
  test: {
    globals: true,
    environment: "jsdom",
    setupFiles: "./src/test/setup.ts",
    css: true,
    exclude: ["node_modules/**", "node_modules_corrupt_*/**"],
  },
});
