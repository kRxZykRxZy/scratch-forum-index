FROM debian:bookworm-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
      g++ libcurl4-openssl-dev libsqlite3-dev libssl-dev \
      curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY src/ ./src/
# x86-64-v3 = AVX2/FMA/BMI2 (Render x86_64); LTO + O3 for the hot parser.
RUN g++ -O3 -march=x86-64-v3 -flto -std=c++17 -Wall -Wextra -Isrc \
      -o indexer $(find src -name '*.cpp') \
      -lcurl -lsqlite3 -lssl -lcrypto -lpthread \
    && strip indexer
# Cloudflare WARP route: wgcf (unauthenticated free registration ->
# WireGuard profile) + wireproxy (userspace WireGuard -> local SOCKS5,
# no TUN/root/NET_ADMIN, so it runs on Render free). Pinned + checksummed.
ARG WGCF_VERSION=2.3.1
ARG WGCF_SHA256=4fb7a136aa470ece11d17949c7db07b040ec9c604742dc8680bcf1889f85d0c8
ARG WIREPROXY_VERSION=1.1.3
ARG WIREPROXY_SHA256=e88c1d090740373fc606c1bafd81d9a5eadc642cce5667616e20e9d7a444f51c
RUN curl -fsSL -o wgcf \
      "https://github.com/ViRb3/wgcf/releases/download/v${WGCF_VERSION}/wgcf_${WGCF_VERSION}_linux_amd64" \
    && echo "${WGCF_SHA256}  wgcf" | sha256sum -c - \
    && curl -fsSL -o wireproxy.tar.gz \
      "https://github.com/windtf/wireproxy/releases/download/v${WIREPROXY_VERSION}/wireproxy_linux_amd64.tar.gz" \
    && echo "${WIREPROXY_SHA256}  wireproxy.tar.gz" | sha256sum -c - \
    && tar xzf wireproxy.tar.gz wireproxy \
    && chmod +x wgcf wireproxy

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
      libcurl4 libsqlite3-0 libssl3 python3-minimal ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /build/indexer /app/indexer
COPY --from=build /build/wgcf /app/wgcf
COPY --from=build /build/wireproxy /app/wireproxy
COPY main.py /app/main.py
ENV DB_DIR=/tmp/db SCRAPE_RPS=200 WORKERS=32 WARP=1 PROXIES=0 \
    STORE_BODIES=0 B2_SYNC_SECONDS=300 QUEUE_GATE=4000
CMD ["python3", "main.py"]
