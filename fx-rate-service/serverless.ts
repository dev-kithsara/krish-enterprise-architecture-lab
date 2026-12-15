import type { AWS } from "osls";

/**
 * fx-rate-service: a small shared "information service" that returns
 * (simulated) currency exchange rates.
 *
 *   API Gateway (HTTP API)  ->  Lambda (Node.js 24, arm64)
 *
 * Deployed by GitHub Actions using OIDC (no AWS keys stored in GitHub).
 */
const config: AWS = {
  service: "fx-rate-service",

  // Bundles each TypeScript handler into one small JS file with esbuild.
  plugins: ["serverless-esbuild"],

  provider: {
    name: "aws",
    runtime: "nodejs24.x",
    architecture: "arm64", // Graviton: cheaper per ms than x86_64
    region: "us-west-1", // US West (N. California)
    stage: "${opt:stage, 'dev'}",
    memorySize: 256,
    timeout: 10,
    logRetentionInDays: 7,

    environment: {
      // Change this, push to main, and watch the pipeline deploy it.
      SERVICE_VERSION: "1.1.0",
      // Pretend to be a slow third-party provider (see src/lib/http.ts).
      SIMULATED_LATENCY_MS: "120",
    },

    httpApi: {
      cors: true,
    },

    stackTags: {
      project: "krish-enterprise-architecture-lab",
      owner: "deep-root-series",
    },
  },

  functions: {
    health: {
      handler: "src/handlers/health.handler",
      events: [{ httpApi: { method: "GET", path: "/health" } }],
    },
    listRates: {
      handler: "src/handlers/list-rates.handler",
      events: [{ httpApi: { method: "GET", path: "/rates" } }],
    },
    getRate: {
      handler: "src/handlers/get-rate.handler",
      events: [{ httpApi: { method: "GET", path: "/rates/{pair}" } }],
    },
  },

  custom: {
    esbuild: {
      bundle: true,
      minify: false,
      sourcemap: true,
      target: "node24",
      platform: "node",
      // The AWS SDK v3 is already in the Lambda runtime; don't ship it.
      exclude: ["@aws-sdk/*"],
    },
  },

  resources: {
    // Guardrail: cap requests per second for the whole API, so a load test
    // (or 60 students at once) can't run up the bill. Excess gets HTTP 429.
    extensions: {
      HttpApiStage: {
        Properties: {
          DefaultRouteSettings: {
            ThrottlingRateLimit: 50,
            ThrottlingBurstLimit: 100,
          },
        },
      },
    },
  },
};

module.exports = config;
