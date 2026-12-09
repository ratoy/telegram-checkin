# Telegram 签到控制台

> 仓库：<https://github.com/ratoy/telegram-checkin>

自托管的 Telegram 自动签到工具：多账号、多任务、按账号顺序排队执行，带 Web 控制台、执行记录、CSV 导出和多渠道通知。单容器 + SQLite，专为 ARM64 小主机（路由器 / NAS）设计。

## 功能

- **多 Telegram 账号**：每个账号独立会话，支持扫码登录和验证码登录（含两步验证）。
- **多任务**：一个账号可挂多个机器人签到任务，任务按账号分组展示。
- **动作流程**：`send` 发文字 / `click` 点按钮 / `wait` 延迟 / `expect` 等待并匹配关键词，可组合成完整签到链路。
- **执行窗口**：任务可设「开始时间 + 结束时间」，在该区间内随机挑时刻启动，再按账号顺序逐条执行，避免整点齐发。
- **失败重试**：传输层失败自动重试（`retry_count`），连续失败会在任务卡上标注连败次数。
- **执行记录**：每次运行的结果、耗时、详情入库，支持按任务/状态筛选、分页、导出 CSV、单条删除、一键清空。
- **通知**：支持多个通知机器人，三种模式——每个任务推送 / 每日汇总 / 仅失败推送；内容不含机器人回执正文。
- **重启补跑**：容器重启后 3 小时内的漏跑任务会自动补执行。

## 技术栈

- 后端：FastAPI + Uvicorn，Telethon，APScheduler，SQLite（WAL）
- 前端：单文件原生 HTML/CSS/JS，无构建步骤，明暗双主题，移动端底部导航
- 镜像：`python:3.12-slim`，多阶段无冗余依赖

## 快速开始

```bash
cp .env.example .env      # 修改 ADMIN_PASSWORD / SESSION_SECRET
docker compose up -d --build
```

打开 `http://<主机IP>:8080`，用 `.env` 里的 `ADMIN_PASSWORD` 登录。

首次使用顺序：

1. **Telegram 账号** 页填 `API ID` / `API Hash`（[my.telegram.org](https://my.telegram.org) 申请，所有账号共用）。
2. 添加手机号（含国家区号），用「扫码登录」或「验证码登录」授权。
3. **签到任务** 页新建任务：选账号 → 填目标机器人 `@username` → 设置时间和动作。
4. 需要推送就到 **通知机器人** 页填 Bot Token 和 Chat ID，先点「发送测试」验证。

## 环境变量

| 变量 | 说明 | 默认 |
| --- | --- | --- |
| `ADMIN_PASSWORD` | 控制台登录密码 | 必填 |
| `SESSION_SECRET` | 会话签名密钥 | 必填 |
| `DATA_DIR` | 数据目录（挂载卷） | `/data` |
| `APP_VERSION` | 版本号，显示在 `/healthz` | `dev` |
| `TZ` | 容器时区 | `Asia/Shanghai` |

## 数据与备份

所有状态都在挂载的 `./data` 里（SQLite + 登录会话）。**这个目录含 Telegram 会话密钥、API Hash、Bot Token，未加密**：

- 不要把端口直接暴露到公网；需要外网访问请走内网穿透 + 额外认证。
- 备份只拷贝 `data/` 目录即可，恢复时原样放回。
- `data/`、`.env`、`*.session` 已列入 `.gitignore`，不会进仓库。

## 主要接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 健康检查，含 DB 状态、版本、运行时长 |
| GET | `/api/overview` | 控制台首屏聚合数据（状态/账号/任务/批次/今日统计） |
| GET/POST | `/api/config` | 读写 API ID / Hash |
| GET/POST | `/api/accounts` | 账号列表 / 新增 |
| POST | `/api/accounts/{id}/qr` | 发起扫码登录（GET 轮询状态，DELETE 取消） |
| POST | `/api/login-code` `/api/verify-code` | 验证码登录 |
| GET/POST | `/api/tasks` | 任务列表 / 新建 |
| PUT/DELETE | `/api/tasks/{id}` | 修改 / 删除任务 |
| POST | `/api/tasks/{id}/toggle` | 启用 / 暂停任务 |
| POST | `/api/tasks/{id}/run` | 立即执行单个任务 |
| POST | `/api/run` | 执行全部已启用任务 |
| GET | `/api/runs` | 执行记录（`limit`/`offset`/`task_id`/`status`） |
| GET | `/api/runs/export` | 导出 CSV |
| GET/POST | `/api/notifications` | 通知机器人管理 |

## 部署

```bash
./deploy.sh 20261209-1     # 构建 + 重启 + 健康检查，版本号写进 /healthz
```

镜像标签固定为 `telegram-checkin:r4s`，`docker-compose.yml` 直接引用它，因此重建后 `docker compose up -d` 即可生效，`./data` 不受影响。

## 目录结构

```
app/
  main.py            # 全部后端：DB、调度、任务执行、API
  classify.py        # 回执文本分类（成功/失败/需人工）
  static/index.html  # 控制台单页
  static/login.html  # 登录页
tests/test_classify.py
Dockerfile
docker-compose.yml
deploy.sh
requirements.txt
```

## 变更记录

**r5（2026-12-09）**

- 控制台整体重做：明暗双主题、侧栏 + 移动端底部导航、KPI 卡片、任务卡内联启停开关、批次进度条、表格化记录页。
- 新增 `GET /api/overview`：首屏一次请求拿全量状态，替代原来 30 秒轮询 5 个接口。
- 新增 `POST /api/tasks/{id}/toggle`：不用进编辑弹窗即可启用/暂停。
- `list_tasks()` 消除 N+1 查询（原来每个任务单独查一次最近记录）。
- `/healthz` 增加 DB 连通性、版本号、运行时长，DB 异常返回 503，便于 Docker 健康检查与外部监控。
- 启用 GZip 压缩，并补齐安全响应头（`X-Content-Type-Options`、`Referrer-Policy`、`X-Frame-Options`），HTML 强制 `no-store`。
- 前端遇到 401 自动跳登录页；任务按账号分组排序。

## 许可

私有项目，未授权分发。
