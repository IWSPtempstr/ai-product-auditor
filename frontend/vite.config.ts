import { defineConfig } from "vite";
import vue from "@vitejs/plugin-vue";

const backend = process.env.AUDIT_BACKEND ?? "http://127.0.0.1:8080";

export default defineConfig({
  plugins: [vue()],
  base: "/",
  build: {
    outDir: "dist",
    emptyOutDir: true,
    sourcemap: false,
  },
  server: {
    host: "127.0.0.1",
    port: 5173,
    proxy: {
      "/api/v1": {
        target: backend,
        changeOrigin: false,
      },
      "/health": {
        target: backend,
        changeOrigin: false,
      },
    },
  },
});
