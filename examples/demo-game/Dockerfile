# صيّاد النجوم demo game service. UNBUILT on the build machine (no
# Docker daemon); build context is the repo root so the SDK layout
# (file:../../sdk/typescript) is preserved:
#   docker build -f examples/demo-game/Dockerfile .
FROM node:24-alpine
WORKDIR /app
COPY sdk/typescript ./sdk/typescript
COPY examples/demo-game/package.json examples/demo-game/server.js ./examples/demo-game/
COPY examples/demo-game/public ./examples/demo-game/public
WORKDIR /app/examples/demo-game
RUN npm install --omit=dev --ignore-scripts
USER node
ENV GAME_HOST=0.0.0.0 GAME_PORT=8077 VAZI_HOST=vazi VAZI_PORT=7654 VAZI_HTTP_PORT=7655
EXPOSE 8077
HEALTHCHECK --interval=15s --timeout=5s --start-period=15s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8077/api/health >/dev/null || exit 1
CMD ["node", "server.js"]
