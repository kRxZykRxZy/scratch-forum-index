FROM node:20-slim AS frontend
WORKDIR /app/frontend
COPY frontend/package*.json ./
RUN npm install
COPY frontend/ ./
RUN npm run build
FROM python:3.12-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends g++ && rm -rf /var/lib/apt/lists/*
COPY . .
COPY --from=frontend /app/frontend/dist ./frontend/dist
RUN python3 cpp/build.py || true
ENV SITE_ONLY=1 SCRAPE_MODE=off SCRAPE_ON_START=0 SCRAPE_LIFECYCLE=0 CACHE_MB=100 PORT=8000
EXPOSE 8000
CMD ["python3", "app.py"]
