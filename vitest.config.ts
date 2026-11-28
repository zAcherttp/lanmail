import { defineConfig } from "vitest/config"

// pnpm test: unit only (in-memory files, TestClock; no processes, no real waiting).
// pnpm test:all: unit + integration (real files, child processes, the wake server), before publish and in CI.
export default defineConfig({
  test: {
    projects: [
      { test: { name: "unit", include: ["test/unit/**/*.test.ts"], testTimeout: 10_000 } },
      { test: { name: "integration", include: ["test/integration/**/*.test.ts"], testTimeout: 60_000 } }
    ]
  }
})
