FROM node:22.23.5-alpine3.24
# The pinned tag freezes the Alpine packages at whatever the base image was
# built with; pull the release branch's current ones in. Bump the date to
# force a rebuild from here down, so that upgrade resolves against the
# current package index.
ENV LAST_FORCED_UPDATE=2026-10-21
RUN apk upgrade --no-cache
WORKDIR /app
COPY scripts/node/package.json scripts/node/package-lock.json ./
# Nothing after the install runs npm, so the image does not ship it.
RUN npm ci --omit=dev --no-audit --no-fund && \
    rm -rf /usr/local/lib/node_modules/npm /usr/local/bin/npm /usr/local/bin/npx
COPY scripts/node/build-base-template.mjs scripts/node/smoke.mjs ./
