FROM debian:bookworm-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
      g++ libcurl4-openssl-dev libsqlite3-dev libssl-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY src/main.cpp .
# x86-64-v3 = AVX2/FMA/BMI2 (Render x86_64); LTO + O3 for the hot parser.
RUN g++ -O3 -march=x86-64-v3 -flto -std=c++17 -Wall -Wextra \
      -o indexer main.cpp -lcurl -lsqlite3 -lssl -lcrypto -lpthread \
    && strip indexer

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
      libcurl4 libsqlite3-0 libssl3 python3-minimal ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /build/indexer /app/indexer
COPY main.py /app/main.py
ENV DB_DIR=/tmp/db SCRAPE_RPS=100 WORKERS=64
CMD ["python3", "main.py"]
