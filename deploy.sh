#!/bin/sh
# 在装有 Docker 的机器上执行（路由器 / NAS / VPS 均可）。
# 用法：./deploy.sh [版本号]   版本号会写进 /healthz 的 version 字段，便于确认线上到底跑的是哪一版。
set -eu

cd "$(dirname "$0")"
VERSION="${1:-$(date +%Y%m%d-%H%M)}"

echo "==> 构建镜像 telegram-checkin:r4s (APP_VERSION=$VERSION)"
docker build --build-arg APP_VERSION="$VERSION" -t telegram-checkin:r4s .

echo "==> 重启容器"
docker compose up -d

echo "==> 等待健康检查"
i=0
while [ $i -lt 30 ]; do
  if curl -fsS -m 3 http://127.0.0.1:8081/healthz >/tmp/healthz.json 2>/dev/null; then
    cat /tmp/healthz.json; echo
    echo "==> 部署完成：$VERSION"
    exit 0
  fi
  i=$((i + 1))
  sleep 2
done

echo "!! 健康检查未通过，最近日志："
docker compose logs --tail=60
exit 1
