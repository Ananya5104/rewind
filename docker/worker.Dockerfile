# Example TypeScript worker (sample workflows). Node 24 runs the .ts sources
# directly (type stripping), so there is no build step.
FROM node:24-bookworm-slim
WORKDIR /app
COPY package.json package-lock.json ./
COPY sdk/ts/package.json sdk/ts/
COPY examples/worker/package.json examples/worker/
COPY loadtest/worker/package.json loadtest/worker/
RUN npm ci --omit=dev --no-audit --no-fund
COPY proto proto
COPY sdk/ts/src sdk/ts/src
COPY examples/worker/src examples/worker/src
ENV NODE_ENV=production
CMD ["node", "examples/worker/src/main.ts"]
