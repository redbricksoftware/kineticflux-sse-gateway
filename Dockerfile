# syntax=docker/dockerfile:1.7
#   docker build -t kineticflux-sse-gateway .

FROM node:26-alpine AS build
WORKDIR /app
# npm needs git for the dependencies that come from GitHub. They are public, but the lockfile names
# them with ssh addresses, for which there is no key in here.
RUN apk add --no-cache git \
  && git config --global url."https://github.com/".insteadOf "ssh://git@github.com/"
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY nest-cli.json tsconfig.json tsconfig.build.json ./
COPY src ./src
RUN npm run build && npm prune --omit=dev

FROM node:26-alpine
LABEL org.opencontainers.image.title="KineticFlux sse-gateway" \
      org.opencontainers.image.source="https://github.com/redbricksoftware/kineticflux-sse-gateway" \
      org.opencontainers.image.licenses="Elastic-2.0"
WORKDIR /app
ENV NODE_ENV=production SSE_GATEWAY_PORT=3003
COPY package.json LICENSE ./
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
USER node
EXPOSE 3003
HEALTHCHECK --interval=15s --timeout=5s --start-period=30s --start-interval=2s --retries=4 \
  CMD ["node", "-e", "fetch(`http://127.0.0.1:${process.env.SSE_GATEWAY_PORT}/ready`).then((r) => process.exit(r.ok ? 0 : 1), () => process.exit(1))"]
CMD ["node", "dist/main.js"]
