# VAZI Studio standalone service (static UI + /v1 proxy, see
# serve.mjs). UNBUILT on the build machine (no Docker daemon); CI
# builds it via docker-compose config + the docker job. The embedded
# copy at vazi-server /studio/ needs none of this.
FROM node:24-alpine
WORKDIR /app
COPY studio/index.html studio/serve.mjs ./
COPY studio/assets ./assets
USER node
ENV STUDIO_PORT=8078 STUDIO_HOST=0.0.0.0 VAZI_HTTP_URL=http://vazi:7655
EXPOSE 8078
HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8078/ >/dev/null || exit 1
CMD ["node", "serve.mjs"]
