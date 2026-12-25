# Web app (web/): a static export served by nginx, which also proxies /api to the web API.
# Build context = repo root (deploy/scripts/build-images.sh).
FROM node:20-slim AS build
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY conf/symbols.yaml /conf/symbols.yaml
COPY web/ ./
ENV NEXT_TELEMETRY_DISABLED=1
RUN npm test && npm run build

FROM nginxinc/nginx-unprivileged:1.28-alpine
COPY docker/web/default.conf.template /etc/nginx/templates/default.conf.template
COPY --from=build --chown=101:101 /web/out /usr/share/nginx/html
# The build host's umask may leave files unreadable for other users
USER root
RUN chmod -R a+rX /usr/share/nginx/html /etc/nginx/templates
USER 101
ENV API_UPSTREAM=http://crypto-api.serving.svc.cluster.local:8000 NGINX_ENTRYPOINT_LOCAL_RESOLVERS=1
EXPOSE 8080
