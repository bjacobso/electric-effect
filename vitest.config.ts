import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    include: ["test/**/*.test.ts", "examples/board/test/**/*.test.ts"],
    exclude: ["examples/board/test/e2e/**"],
  },
});
