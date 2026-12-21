FROM node:22-alpine AS base

# 1. Install dependencies
FROM base AS deps
WORKDIR /app/apps/admin-portal
COPY apps/admin-portal/package.json apps/admin-portal/package-lock.json* ./
RUN npm ci

# 2. Rebuild the source code (monorepo root context required for packages/shared-ui)
FROM base AS builder
WORKDIR /app
COPY --from=deps /app/apps/admin-portal/node_modules ./apps/admin-portal/node_modules
COPY packages/shared-ui ./packages/shared-ui
COPY apps/admin-portal ./apps/admin-portal
WORKDIR /app/apps/admin-portal
ENV NEXT_TELEMETRY_DISABLED=1
ENV NODE_ENV=production
ARG NEXT_PUBLIC_API_URL
ENV NEXT_PUBLIC_API_URL=${NEXT_PUBLIC_API_URL}
ARG NEXT_PUBLIC_APP_NAME=DataExtraction
ENV NEXT_PUBLIC_APP_NAME=${NEXT_PUBLIC_APP_NAME}
RUN npm run build

# 3. Production runner (standalone traces preserve apps/admin-portal/ layout)
FROM node:22-alpine AS runner
WORKDIR /app
ENV NODE_ENV=production
ENV NEXT_TELEMETRY_DISABLED=1

RUN addgroup -S dataextraction && adduser -S dataextraction -G dataextraction

COPY --from=builder --chown=dataextraction:dataextraction /app/apps/admin-portal/.next/standalone ./
COPY --from=builder --chown=dataextraction:dataextraction /app/apps/admin-portal/.next/static ./apps/admin-portal/.next/static
COPY --from=builder --chown=dataextraction:dataextraction /app/apps/admin-portal/public ./apps/admin-portal/public

USER dataextraction

EXPOSE 3001
ENV PORT=3001
ENV HOSTNAME=0.0.0.0

HEALTHCHECK --interval=30s --timeout=10s --start-period=20s --retries=3 \
    CMD wget -qO- http://localhost:3001/api/health 2>/dev/null || exit 1

CMD ["node", "apps/admin-portal/server.js"]
