#!/bin/sh
# 在装有 Docker 的机器上执行（路由器 / NAS / VPS 均可）。
# 用法：./deploy.sh [版本号]
#   版本号会写进 /healthz 的 version 字段，便于确认线上到底跑的是哪一版。
#
# 构建后会做一次「打平」（export + import）：把镜像压成单层再打回 r4s。
# 这样镜像列表里不会再出现一长串 <none> 中间层；代价是每次部署要重新走一遍构建，
# 无法复用上一版的 apt / pip 层缓存。
set -eu

cd "$(dirname "$0")"
VERSION="${1:-$(date +%Y%m%d-%H%M)}"
TAR="/tmp/tc-flat-$$.tar"

echo "==> 构建 telegram-checkin:build (APP_VERSION=$VERSION)"
docker build --build-arg APP_VERSION="$VERSION" -t telegram-checkin:build .

echo "==> 打平成单层 telegram-checkin:r4s"
CID="$(docker create telegram-checkin:build)"
docker export "$CID" -o "$TAR"
docker rm "$CID" >/dev/null
docker import \
  -c 'WORKDIR /app' \
  -c "ENV APP_VERSION=$VERSION" \
  -c 'ENV DATA_DIR=/data' \
  -c 'ENV PYTHONDONTWRITEBYTECODE=1' \
  -c 'ENV PYTHONUNBUFFERED=1' \
  -c 'EXPOSE 8080' \
  -c 'CMD ["uvicorn","app.main:app","--host","0.0.0.0","--port","8080"]' \
  "$TAR" telegram-checkin:r4s
rm -f "$TAR"

echo "==> 重启容器"
docker compose up -d --force-recreate

# 必须放在容器重建之后：旧镜像此时还被上一个容器占着，prune 删不掉。
echo "==> 清掉临时构建镜像和悬空层"
docker rmi telegram-checkin:build >/dev/null 2>&1 || true
docker image prune -f >/dev/null

echo "==> 等待健康检查"
i=0
while [ $i -lt 30 ]; do
  if curl -fsS -m 3 http://127.0.0.1:8081/healthz >/tmp/healthz.json 2>/dev/null; then
    cat /tmp/healthz.json; echo
    echo "==> 部署完成：$VERSION"
    echo "==> 镜像层数：$(docker image inspect telegram-checkin:r4s --format '{{len .RootFS.Layers}}')"
    exit 0
  fi
  i=$((i + 1))
  sleep 2
done

echo "!! 健康检查未通过，最近日志："
docker compose logs --tail=60
exit 1
