import { defineConfig } from "vite-plus";

export default defineConfig({
  staged: {
    "*": "vp check --fix",
  },
  fmt: {
    ignorePatterns: [
      "dist/**",
      "node_modules/**",
      "coverage/**",
      ".vitest/**",
      "artifacts/**",
      "docs/clients/spec/stream-read-conformance.json",
    ],
  },
  lint: {
    ignorePatterns: [
      "dist/**",
      "node_modules/**",
      "coverage/**",
      ".vitest/**",
      "artifacts/**",
      // The standalone identity example type-checks where its provider SDKs are installed.
      "examples/workload-identity/**",
    ],
    env: {
      builtin: true,
    },
    options: {
      typeAware: true,
      typeCheck: true,
    },
  },
  pack: {
    entry: "src/index.node.ts",
    format: ["esm", "cjs"],
    platform: "node",
    outDir: "dist/node",
    deps: {
      neverBundle: ["ws"],
    },
    sourcemap: false,
    dts: false,
  },
  test: {
    globals: true,
    environment: "node",
    coverage: {
      provider: "v8",
      reporter: ["text", "json", "html"],
      exclude: ["node_modules/", "dist/", "tests/", "benches/"],
    },
    projects: [
      {
        extends: true,
        test: {
          name: "unit",
          include: ["tests/unit/**/*.test.ts", "src/**/*.test.ts"],
          exclude: ["node_modules", "dist", "tests/integration", "benches"],
        },
      },
      {
        extends: true,
        test: {
          name: "integration",
          include: ["tests/integration/**/*.test.ts"],
          exclude: ["node_modules", "dist"],
          testTimeout: 30000,
          hookTimeout: 60000,
          fileParallelism: true,
          maxWorkers: 4,
        },
      },
      {
        extends: true,
        test: {
          name: "conformance",
          include: ["tests/conformance/**/*.test.ts"],
          exclude: ["node_modules", "dist"],
          testTimeout: 60000,
          hookTimeout: 60000,
          fileParallelism: false,
          maxWorkers: 1,
        },
      },
      {
        extends: true,
        test: {
          name: "tier1",
          include: [],
          benchmark: { include: ["benches/tier1/*.bench.ts"] },
        },
      },
      {
        extends: true,
        test: {
          name: "tier2",
          include: [],
          benchmark: { include: ["benches/tier2/*.bench.ts"] },
        },
      },
      {
        extends: true,
        test: {
          name: "tier3",
          include: [],
          benchmark: { include: ["benches/tier3/*.bench.ts"] },
        },
      },
      {
        extends: true,
        test: {
          name: "tier4",
          include: [],
          benchmark: { include: ["benches/tier4/*.bench.ts"] },
        },
      },
    ],
  },
});
