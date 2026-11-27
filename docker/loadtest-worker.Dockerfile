# Worker for the chaos harness and benchmarks (workflows "chaos" and "bench").
FROM node:24-bookworm-slim
WORKDIR /app
COPY package.json package-lock.json ./
COPY sdk/ts/package.json sdk/ts/
COPY examples/worker/package.json examples/worker/
COPY loadtest/worker/package.json loadtest/worker/
RUN npm ci --omit=dev --no-audit --no-fund
COPY proto proto
COPY sdk/ts/src sdk/ts/src
COPY loadtest/worker/src loadtest/worker/src
ENV NODE_ENV=production
CMD ["node", "loadtest/worker/src/main.ts"]
