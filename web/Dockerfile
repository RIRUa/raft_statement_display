FROM oven/bun:1.4.5-alpine AS build
WORKDIR /src
COPY package.json bun.lock ./
RUN bun install --frozen-lockfile
COPY . .
ENV NEXT_TELEMETRY_DISABLED=1
RUN bun run build

FROM oven/bun:1.4.5-alpine
WORKDIR /app
ENV NODE_ENV=production NEXT_TELEMETRY_DISABLED=1 HOSTNAME=0.0.0.0 PORT=3000
COPY --from=build --chown=bun:bun /src/.next/standalone ./
COPY --from=build --chown=bun:bun /src/.next/static ./.next/static
USER 1000
EXPOSE 3000
CMD ["bun", "--bun", "server.js"]
