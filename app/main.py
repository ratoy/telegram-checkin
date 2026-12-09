import asyncio
import base64
import csv
import hmac
import io
import json
import os
import random
import sqlite3
import time
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from fastapi import Depends, FastAPI, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from starlette.middleware.gzip import GZipMiddleware
from starlette.middleware.sessions import SessionMiddleware
from telethon import TelegramClient
from telethon.errors import FloodWaitError, SessionPasswordNeededError
import qrcode
from qrcode.image.svg import SvgPathImage

from app.classify import classify_reply

DATA_DIR = Path(os.getenv("DATA_DIR", "/data"))
DB_PATH = DATA_DIR / "app.sqlite3"
DATA_DIR.mkdir(parents=True, exist_ok=True)

clients: dict[int, TelegramClient] = {}
login_phone_code_hash: dict[int, str] = {}
login_locks: dict[int, asyncio.Lock] = {}
run_account_locks: dict[int, asyncio.Lock] = {}


def account_run_lock(account_id) -> asyncio.Lock:
    """同一账号的执行锁，避免批次和手动单跑并发发送。"""
    return run_account_locks.setdefault(int(account_id or 1), asyncio.Lock())


qr_states: dict[int, dict] = {}
scheduler = AsyncIOScheduler()
bg_tasks: set[asyncio.Task] = set()
# 所有整批执行入口（定时、补跑、手动全部运行）共用这一把锁。
# 账号锁仍负责单账号的单条任务与“立即运行”。
batch_execution_lock = asyncio.Lock()
manual_batch_pending = False


def spawn(coro) -> asyncio.Task:
    """创建后台任务并保持强引用，避免被 GC 提前回收、异常无人接收。"""
    task = asyncio.create_task(coro)
    bg_tasks.add(task)
    task.add_done_callback(bg_tasks.discard)
    return task


@contextmanager
def db():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA busy_timeout=30000")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    with db() as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute("""CREATE TABLE IF NOT EXISTS accounts (
            id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, phone TEXT NOT NULL,
            created_at TEXT NOT NULL)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS notifications (
            id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL,
            token TEXT NOT NULL, chat_id TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 1,
            mode TEXT NOT NULL DEFAULT 'per_task', digest_time TEXT NOT NULL DEFAULT '00:15')""")
        conn.execute("""CREATE TABLE IF NOT EXISTS tasks (
            id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, target TEXT NOT NULL,
            account_id INTEGER NOT NULL DEFAULT 1,
            command TEXT NOT NULL, run_time TEXT NOT NULL DEFAULT '09:00',
            run_end_time TEXT NOT NULL DEFAULT '',
            timezone TEXT NOT NULL DEFAULT 'Asia/Shanghai', wait_seconds INTEGER NOT NULL DEFAULT 20,
            retry_count INTEGER NOT NULL DEFAULT 1, random_seconds INTEGER NOT NULL DEFAULT 0,
            success_keywords TEXT NOT NULL DEFAULT '[]', actions TEXT NOT NULL DEFAULT '[]', enabled INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL, updated_at TEXT NOT NULL)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT, task_id INTEGER, task_name TEXT NOT NULL,
            account_id INTEGER NOT NULL DEFAULT 1, account_name TEXT NOT NULL DEFAULT '',
            target TEXT NOT NULL, status TEXT NOT NULL, started_at TEXT NOT NULL,
            finished_at TEXT, detail TEXT NOT NULL DEFAULT '')""")
        for key, value in {"phone": ""}.items():
            conn.execute("INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)", (key, value))
        conn.execute("CREATE TABLE IF NOT EXISTS login_failures (ip TEXT NOT NULL, at REAL NOT NULL)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_login_failures_ip ON login_failures(ip, at)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_runs_task ON runs(task_id, id DESC)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_account ON tasks(account_id, id)")
        if conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0] == 0:
            default_phone = conn.execute("SELECT value FROM settings WHERE key='phone'").fetchone()[0]
            conn.execute("INSERT OR IGNORE INTO accounts(id,name,phone,created_at) VALUES(1,'Telegram 账号 1',?,?)", (default_phone, datetime.now().astimezone().isoformat(timespec="seconds")))
        task_columns = {row[1] for row in conn.execute("PRAGMA table_info(tasks)")}
        if "account_id" not in task_columns:
            conn.execute("ALTER TABLE tasks ADD COLUMN account_id INTEGER NOT NULL DEFAULT 1")
        if "run_end_time" not in task_columns:
            conn.execute("ALTER TABLE tasks ADD COLUMN run_end_time TEXT NOT NULL DEFAULT ''")
        run_columns = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
        if "account_id" not in run_columns:
            conn.execute("ALTER TABLE runs ADD COLUMN account_id INTEGER NOT NULL DEFAULT 1")
        if "account_name" not in run_columns:
            conn.execute("ALTER TABLE runs ADD COLUMN account_name TEXT NOT NULL DEFAULT ''")
        notice_columns = {row[1] for row in conn.execute("PRAGMA table_info(notifications)")}
        if "mode" not in notice_columns:
            conn.execute("ALTER TABLE notifications ADD COLUMN mode TEXT NOT NULL DEFAULT 'per_task'")
        if "digest_time" not in notice_columns:
            conn.execute("ALTER TABLE notifications ADD COLUMN digest_time TEXT NOT NULL DEFAULT '00:15'")
        for column, ddl in (
            ("last_digest_at", "ALTER TABLE notifications ADD COLUMN last_digest_at TEXT"),
            ("last_sent_at", "ALTER TABLE notifications ADD COLUMN last_sent_at TEXT"),
            ("last_sent_ok", "ALTER TABLE notifications ADD COLUMN last_sent_ok INTEGER"),
            ("last_error", "ALTER TABLE notifications ADD COLUMN last_error TEXT"),
        ):
            if column not in notice_columns:
                conn.execute(ddl)


def get_settings():
    with db() as conn:
        return {row["key"]: row["value"] for row in conn.execute("SELECT key,value FROM settings")}


def set_settings(values: dict[str, str]):
    with db() as conn:
        conn.executemany("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", values.items())


def require_login(request: Request):
    if not request.session.get("authenticated"):
        raise HTTPException(status_code=401, detail="请先登录管理界面")


async def ensure_client(account_id: int = 1) -> TelegramClient:
    settings = get_settings()
    api_id = settings.get("api_id", "")
    api_hash = settings.get("api_hash", "")
    if not api_id or not api_hash:
        raise HTTPException(400, "请先在设置中填写 Telegram API ID 和 API Hash")
    with db() as conn:
        account = conn.execute("SELECT id FROM accounts WHERE id=?", (account_id,)).fetchone()
    if not account:
        raise HTTPException(404, "找不到 Telegram 账号")
    lock = login_locks.setdefault(account_id, asyncio.Lock())
    async with lock:
        if account_id in clients:
            tg = clients[account_id]
            if not tg.is_connected():
                await tg.connect()
            return tg
        try:
            tg = TelegramClient(str(DATA_DIR / f"telegram-account-{account_id}"), int(api_id), api_hash)
        except ValueError:
            raise HTTPException(400, "API ID 必须是数字")
        await tg.connect()
        clients[account_id] = tg
        return tg


NOTICE_MODES = ("per_task", "digest", "failure_only")
STATUS_ICON = {"success": "✅", "failed": "❌", "interrupted": "⏸"}


async def push_message(token: str, chat_id: str, text: str) -> tuple[bool, str]:
    async with httpx.AsyncClient(timeout=15) as http:
        try:
            response = await http.post(f"https://api.telegram.org/bot{token}/sendMessage", json={"chat_id": chat_id, "text": text[:4000], "disable_web_page_preview": True})
            response.raise_for_status()
            return True, ""
        except httpx.HTTPStatusError as exc:
            error = f"Telegram Bot API HTTP {exc.response.status_code}"
        except httpx.HTTPError as exc:
            error = f"Telegram Bot API {type(exc).__name__}"
        except Exception as exc:
            error = f"通知发送异常：{type(exc).__name__}"
        print(f"Notification send failed: {error}", flush=True)
        return False, error


def record_push(notification_id: int, ok: bool, error: str = ""):
    """把最近一次推送结果写回通知记录，前端据此显示是否发送成功。"""
    with db() as conn:
        conn.execute(
            "UPDATE notifications SET last_sent_at=?,last_sent_ok=?,last_error=? WHERE id=?",
            (datetime.now().astimezone().isoformat(timespec="seconds"), 1 if ok else 0, "" if ok else error, notification_id),
        )


async def push_to_notification(row, text: str) -> bool:
    ok, error = await push_message(row["token"], row["chat_id"], text)
    record_push(row["id"], ok, error)
    return ok


def chunk_text(lines: list[str], limit: int = 3600) -> list[str]:
    """把多行文本按长度切成多条消息，避免撞 Telegram 4000 字符上限。"""
    chunks: list[str] = []
    current = ""
    for line in lines:
        piece = line if not current else "\n" + line
        if current and len(current) + len(piece) > limit:
            chunks.append(current)
            current = line
        else:
            current += piece
    if current:
        chunks.append(current)
    return chunks


def notice_targets(mode: str):
    with db() as conn:
        return conn.execute("SELECT id,name,token,chat_id,mode,digest_time FROM notifications WHERE enabled=1 AND mode=?", (mode,)).fetchall()


def _local_dt(iso: str, tz: ZoneInfo) -> datetime | None:
    try:
        ts = datetime.fromisoformat(iso)
    except (TypeError, ValueError):
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(tz)


def _short_reason(detail: str) -> str:
    """失败原因只保留判定结论，不把机器人回执正文发出去。"""
    for sep in ("收到：", "收到:"):
        if sep in detail:
            head = detail.split(sep, 1)[0].strip().rstrip("。")
            return head or "未收到匹配回执"
    return detail.strip().splitlines()[0][:60] if detail.strip() else "未知错误"


def status_label(status: str) -> str:
    return {"success": "成功", "failed": "失败", "interrupted": "已中断", "running": "运行中"}.get(status, status)


def run_line(run: dict, tz: ZoneInfo) -> str:
    """单条通知/汇总里的同一行样式，例如：
    ✅ 00:04 efls · 🤖 Ai 会员专属（奥创）
     └ 任务执行完成
    """
    status = run["status"]
    icon = STATUS_ICON.get(status, "✅")
    when = _local_dt(run["started_at"], tz)
    clock = when.strftime("%H:%M") if when else "--:--"
    account = run["account_name"] or f"账号 {run['account_id']}"
    head = f"{icon} {clock} {account} · 🤖 {run['task_name']}"
    if status == "success":
        tail = " └ 任务执行完成"
    elif status == "interrupted":
        tail = " └ 任务被中断"
    else:
        tail = " └ 签到失败：" + _short_reason(run["detail"] or "")
    return f"{head}\n{tail}"


async def notify_task_result(run: dict, task: dict):
    """按通知机器人各自的模式推送单任务结果（不含机器人回执正文）。"""
    try:
        tz = ZoneInfo(task["timezone"])
    except (KeyError, ZoneInfoNotFoundError):
        tz = ZoneInfo("Asia/Shanghai")
    text = run_line(run, tz)
    rows = list(notice_targets("per_task")) + list(notice_targets("failure_only"))
    is_failure = run["status"] == "failed"
    for row in rows:
        if row["mode"] == "failure_only" and not is_failure:
            continue
        for attempt in range(3):
            if await push_to_notification(row, text):
                break
            if attempt < 2:
                await asyncio.sleep(5 if attempt == 0 else 15)


async def send_digest(notification_id: int, day: str | None = None, since_hours: float | None = None):
    """汇总通知：统计“上次汇总之后、本次汇总之前”的记录，避免按日期口径漏数据。

    day 仅用于手动补发历史某天；正常定时触发走滚动窗口。
    """
    with db() as conn:
        row = conn.execute("SELECT * FROM notifications WHERE id=?", (notification_id,)).fetchone()
    if not row or not row["enabled"] or row["mode"] != "digest":
        return
    tz = ZoneInfo("Asia/Shanghai")
    now = datetime.now(tz)
    if day:
        start = datetime.fromisoformat(day + "T00:00:00").replace(tzinfo=tz)
        end = start + timedelta(days=1)
        label = day
    else:
        last = _local_dt(row["last_digest_at"], tz) if row["last_digest_at"] else None
        if last is None:
            last = now - timedelta(hours=since_hours or 24)
        start, end, label = last, now, now.strftime("%Y-%m-%d")
    with db() as conn:
        runs = [dict(r) for r in conn.execute("SELECT * FROM runs WHERE status IN ('success','failed','interrupted') ORDER BY id DESC LIMIT 800")]
    picked = []
    for run in runs:
        when = _local_dt(run["started_at"], tz)
        if when and start < when <= end:
            picked.append(run)
    picked.reverse()
    ok = sum(1 for r in picked if r["status"] == "success")
    failed = sum(1 for r in picked if r["status"] == "failed")
    lines = [f"📅 {label} 签到汇总：成功 {ok} / 失败 {failed} / 共 {len(picked)}"]
    if not picked:
        lines.append("这段时间没有执行记录")
    for run in picked:
        lines.append(run_line(run, tz))
    sent_all = True
    for chunk in chunk_text(lines):
        if not await push_to_notification(row, chunk):
            sent_all = False
            break
    if sent_all and not day:
        with db() as conn:
            conn.execute("UPDATE notifications SET last_digest_at=? WHERE id=?", (now.isoformat(timespec="seconds"), notification_id))


def configure_digest_jobs():
    for job in scheduler.get_jobs():
        if job.id.startswith("digest-"):
            scheduler.remove_job(job.id)
    with db() as conn:
        rows = conn.execute("SELECT id,digest_time FROM notifications WHERE enabled=1 AND mode='digest'").fetchall()
    for row in rows:
        try:
            hour, minute = [int(x) for x in row["digest_time"].split(":", 1)]
            scheduler.add_job(send_digest, CronTrigger(hour=hour, minute=minute, timezone=ZoneInfo("Asia/Shanghai")), args=[row["id"]], id=f"digest-{row['id']}", replace_existing=True, coalesce=True, max_instances=1)
        except (ValueError, ZoneInfoNotFoundError):
            print(f"Invalid digest schedule for notification {row['id']}", flush=True)


class ReplyTimeout(RuntimeError):
    """等不到匹配回执（区别于传输/点击等其它异常，避免重复发命令）。"""


def _as_int(value, default: int, low: int, high: int) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        number = default
    return max(low, min(number, high))


def _reply_summary(replies: list[str]) -> str:
    text = " | ".join(replies).strip()
    if not text:
        return "无回复"
    if len(text) <= 320:
        return text
    return text[:200] + " …… " + text[-120:]


async def _collect_reply(conv, expected, replies: list[str], wait_seconds: int, attempts: int = 1) -> tuple[bool, bool]:
    """在会话中等待回执，直到命中关键词/已签到标记或超时。

    只重试“等待回复”这一段，不重发命令；attempts 由任务的 retry_count 决定。
    """
    for _ in range(max(1, attempts)):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + wait_seconds
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            try:
                response = await conv.get_response(timeout=remaining)
            except asyncio.TimeoutError:
                break
            body = (response.raw_text or "").strip()
            if not body:
                continue
            replies.append(body)
            ok, already = classify_reply(body, expected)
            if ok:
                return True, already
    return False, False


def get_task(task_id: int):
    with db() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
    return dict(row) if row else None


async def _run_task_actions(tg, task) -> dict:
    wait_seconds = max(1, int(task["wait_seconds"]))
    attempts = _as_int(task["retry_count"], 1, 0, 5) + 1
    actions = json.loads(task["actions"] or "[]")
    if not actions:
        actions = [{"type": "send", "text": task["command"]}]
    keywords = json.loads(task["success_keywords"] or "[]")
    replies: list[str] = []
    already = False
    async with tg.conversation(task["target"], timeout=wait_seconds, exclusive=True) as conv:
        for action in actions:
            kind = action.get("type", "send")
            if kind == "send":
                await conv.send_message(action.get("text", ""))
            elif kind == "wait":
                await asyncio.sleep(_as_int(action.get("seconds", 1), 1, 1, 300))
            elif kind == "click":
                message = await conv.get_response(timeout=wait_seconds)
                await message.click(text=action.get("text", ""))
            elif kind == "expect":
                expected = action.get("keywords") or keywords
                ok, matched_already = await _collect_reply(conv, expected, replies, wait_seconds, attempts)
                if not ok:
                    raise ReplyTimeout("未收到匹配成功关键词的回复。收到：" + _reply_summary(replies))
                already = already or matched_already
        if keywords and not any(action.get("type") == "expect" for action in actions):
            ok, matched_already = await _collect_reply(conv, keywords, replies, wait_seconds, attempts)
            if not ok:
                raise ReplyTimeout("未收到匹配成功关键词的回复。收到：" + _reply_summary(replies))
            already = already or matched_already
    if replies:
        detail = replies[-1][:500]
    else:
        detail = f"已完成 {len(actions)} 个动作"
    return {"detail": detail, "already": already}


async def execute_task(task_id: int) -> dict:
    task = get_task(task_id)
    if not task:
        raise RuntimeError("找不到签到任务")
    tg = await ensure_client(int(task["account_id"]))
    if not await tg.is_user_authorized():
        raise RuntimeError("Telegram 用户账号尚未登录")
    random_seconds = int(task["random_seconds"])
    if random_seconds >= TASK_TIMEOUT_SECONDS:
        raise RuntimeError(f"任务随机延迟 {random_seconds} 秒不小于总超时 {TASK_TIMEOUT_SECONDS} 秒，请重新保存任务")
    if random_seconds:
        await asyncio.sleep(random.randint(0, random_seconds))
    last_error = ""
    # 外层只在传输层失败时重跑一次（命令多半没送达）；等不到回执由 _collect_reply 自己重试，不重发命令。
    for attempt in range(2):
        try:
            return await _run_task_actions(tg, task)
        except ReplyTimeout:
            raise
        except FloodWaitError as exc:
            raise RuntimeError(f"Telegram 限流，需等待 {exc.seconds} 秒；本次未重发命令")
        except OSError as exc:
            last_error = str(exc)
            if attempt == 0:
                await asyncio.sleep(2)
    raise RuntimeError(last_error or "签到失败")


RUN_HISTORY_LIMIT = 500


def account_name_of(account_id: int) -> str:
    with db() as conn:
        row = conn.execute("SELECT name FROM accounts WHERE id=?", (account_id,)).fetchone()
    return row["name"] if row else f"账号 {account_id}"


def create_run_row(task: dict, account_name: str | None = None) -> int:
    started = datetime.now().astimezone().isoformat(timespec="seconds")
    name = account_name if account_name is not None else account_name_of(task["account_id"])
    with db() as conn:
        cur = conn.execute(
            "INSERT INTO runs(task_id,task_name,account_id,account_name,target,status,started_at) VALUES(?,?,?,?,?,?,?)",
            (task["id"], task["name"], task["account_id"], name, task["target"], "running", started),
        )
        return cur.lastrowid


def trim_runs():
    """只在超过上限时才清理，避免每次跑完都做一次全表 DELETE。"""
    with db() as conn:
        count = conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
        if count <= RUN_HISTORY_LIMIT:
            return
        conn.execute("DELETE FROM runs WHERE id NOT IN (SELECT id FROM runs ORDER BY id DESC LIMIT ?)", (RUN_HISTORY_LIMIT,))
    if count > RUN_HISTORY_LIMIT + 100:
        vacuum_db()


def vacuum_db():
    """删除大量记录后回收 SQLite 文件空间（VACUUM 不能放在事务里，单独连接执行）。"""
    try:
        conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
        try:
            conn.execute("VACUUM")
        finally:
            conn.close()
        print("SQLite vacuum completed", flush=True)
    except sqlite3.Error as exc:
        print(f"SQLite vacuum skipped: {exc}", flush=True)


def running_task_ids() -> set[int]:
    with db() as conn:
        return {row[0] for row in conn.execute("SELECT task_id FROM runs WHERE status='running' AND task_id IS NOT NULL")}


def has_success_since(task_id: int, since: datetime) -> bool:
    with db() as conn:
        rows = conn.execute("SELECT started_at FROM runs WHERE task_id=? AND status='success' ORDER BY id DESC LIMIT 5", (task_id,)).fetchall()
    for row in rows:
        try:
            ts = datetime.fromisoformat(row["started_at"])
        except ValueError:
            continue
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        if ts >= since:
            return True
    return False


CATCHUP_WINDOW_HOURS = float(os.getenv("CATCHUP_WINDOW_HOURS", "3"))
TASK_TIMEOUT_SECONDS = int(os.getenv("TASK_TIMEOUT_SECONDS", "180"))

# 当前批次执行状态，供 /api/batch 与前端展示；只在内存里，重启即清空。
BATCH_STATE: dict = {
    "running": False,
    "manual": False,
    "window": None,
    "total": 0,
    "done": 0,
    "failed": 0,
    "account_id": None,
    "task_id": None,
    "task_name": "",
    "started_at": None,
}


def reset_batch_state(manual: bool = False, total: int = 0, window=None):
    BATCH_STATE.update({
        "running": True,
        "manual": manual,
        "window": window,
        "total": total,
        "done": 0,
        "failed": 0,
        "account_id": None,
        "task_id": None,
        "task_name": "",
        "started_at": datetime.now().astimezone().isoformat(timespec="seconds"),
    })


async def catch_up_missed_runs():
    """容器重启后，若当天的定时时刻已过、且当天没有成功记录，就补跑一次。

    只在错过时间点后的 CATCHUP_WINDOW_HOURS 内补跑，避免中午重启时突然刷一排签到。
    """
    await asyncio.sleep(60)
    async with batch_execution_lock:
        # 在取得批次锁后再读 runs，避免刚结束的定时批次被重复补跑。
        now = datetime.now(timezone.utc)
        groups: dict[int, list[dict]] = {}
        with db() as conn:
            tasks = [dict(row) for row in conn.execute("SELECT * FROM tasks WHERE enabled=1 ORDER BY account_id, id")]
        for task in tasks:
            try:
                hour, minute = [int(x) for x in task["run_time"].split(":", 1)]
                tz = ZoneInfo(task["timezone"])
                local_now = now.astimezone(tz)
                due = local_now.replace(hour=hour, minute=minute, second=0, microsecond=0)
                if local_now < due:
                    continue
                if (local_now - due).total_seconds() > CATCHUP_WINDOW_HOURS * 3600:
                    continue
                if has_success_since(task["id"], due):
                    continue
                groups.setdefault(task["account_id"] or 1, []).append(task)
            except (ValueError, ZoneInfoNotFoundError) as exc:
                print(f"Catch-up skipped for task {task['id']}: {exc}", flush=True)
        if not groups:
            return
        reset_batch_state(manual=False, total=sum(len(items) for items in groups.values()), window=None)
        try:
            for account_id, items in sorted(groups.items()):
                print(f"Catch-up account {account_id}: {len(items)} tasks", flush=True)
                try:
                    await run_serial(items)
                except Exception as exc:
                    print(f"Catch-up failed for account {account_id}: {exc}", flush=True)
                await asyncio.sleep(BATCH_ACCOUNT_GAP)
        finally:
            BATCH_STATE["running"] = False
            BATCH_STATE["task_id"] = None
            BATCH_STATE["task_name"] = ""


async def run_task_record(task_id: int, run_id: int | None = None) -> dict:
    task = get_task(task_id)
    if not task:
        return {"status": "failed", "detail": "找不到签到任务", "run_id": run_id}
    if run_id is None:
        run_id = create_run_row(task)
    # 同一账号加锁：手动“立即运行”和批次同时点到同一账号时，后到的排队等，不会并发发送。
    lock = account_run_lock(task["account_id"])
    try:
        async with lock:
            result = await asyncio.wait_for(execute_task(task_id), timeout=TASK_TIMEOUT_SECONDS)
        detail = result["detail"]
        status = "success"
    except asyncio.TimeoutError:
        detail = f"执行超时（超过 {TASK_TIMEOUT_SECONDS} 秒）"
        status = "failed"
    except Exception as exc:
        detail = str(exc)[:1000]
        status = "failed"
    finished = datetime.now().astimezone().isoformat(timespec="seconds")
    with db() as conn:
        conn.execute("UPDATE runs SET status=?,finished_at=?,detail=? WHERE id=?", (status, finished, detail, run_id))
        row = conn.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
    trim_runs()
    if row is not None:
        try:
            await notify_task_result(dict(row), task)
        except Exception as exc:
            print(f"Notification failed: {exc}", flush=True)
    return {"status": status, "detail": detail, "run_id": run_id}


def window_minutes(task) -> int:
    """执行区间长度（分钟）；未设置结束时间则为 0，表示按点执行。"""
    end = (task.get("run_end_time") or "").strip()
    if not end:
        return 0
    try:
        eh, em = [int(x) for x in end.split(":", 1)]
        sh, sm = [int(x) for x in task["run_time"].split(":", 1)]
    except (ValueError, KeyError):
        return 0
    start, finish = sh * 60 + sm, eh * 60 + em
    return max(0, finish - start)


BATCH_TASK_GAP = 5
BATCH_ACCOUNT_GAP = 10


def batch_key(task) -> tuple[str, str, str]:
    return task["run_time"], (task["run_end_time"] or "").strip(), task["timezone"]


def load_enabled_tasks() -> list[dict]:
    with db() as conn:
        return [dict(row) for row in conn.execute("SELECT * FROM tasks WHERE enabled=1 ORDER BY account_id, id")]


def group_by_account(tasks) -> dict[int, list[dict]]:
    groups: dict[int, list[dict]] = {}
    for task in tasks:
        groups.setdefault(task["account_id"] or 1, []).append(task)
    return groups


async def run_serial(items) -> int:
    """同一账号内逐条执行，前一条跑完再跑下一条。"""
    started = 0
    for index, task in enumerate(items):
        if index:
            await asyncio.sleep(BATCH_TASK_GAP)
        BATCH_STATE.update({"account_id": task["account_id"], "task_id": task["id"], "task_name": task["name"]})
        if task["id"] in running_task_ids():
            BATCH_STATE["done"] += 1
            continue
        run_id = create_run_row(task)
        result = await run_task_record(task["id"], run_id)
        if result.get("status") != "success":
            BATCH_STATE["failed"] += 1
        started += 1
        BATCH_STATE["done"] += 1
    return started


async def run_account_batches(run_time: str, run_end_time: str, tz_name: str):
    """到点后在窗口内随机等一会儿，再按账号顺序串行跑完每个账号的全部任务。"""
    # 只有手动批次需要让路（避免你点了“全部运行”又被定时批次重复跑一遍）。
    # 其它定时窗口的任务不同，交给 batch_execution_lock 排队，不能跳过整批，否则那批任务当天就漏跑了。
    if manual_batch_pending:
        print(f"Batch skipped for {run_time}-{run_end_time or 'point'}: manual batch is pending", flush=True)
        return
    async with batch_execution_lock:
        window = (run_time, run_end_time, tz_name)
        tasks = [task for task in load_enabled_tasks() if batch_key(task) == window]
        if not tasks:
            return
        # 刚被补跑或手动跑成功过的任务不再重发（例如重启补跑恰好发生在定时点前后）。
        try:
            hour, minute = [int(x) for x in run_time.split(":", 1)]
            due = datetime.now(ZoneInfo(tz_name)).replace(hour=hour, minute=minute, second=0, microsecond=0)
        except (ValueError, ZoneInfoNotFoundError):
            due = None
        if due is not None:
            tasks = [task for task in tasks if not has_success_since(task["id"], due)]
        if not tasks:
            print(f"Batch skipped for {run_time}-{run_end_time or 'point'} ({tz_name}): already succeeded today", flush=True)
            return
        reset_batch_state(manual=False, total=len(tasks), window=window)
        try:
            span = window_minutes({"run_time": run_time, "run_end_time": run_end_time})
            if span > 0:
                delay = random.randint(0, span * 60)
                print(f"Batch delay {delay}s for window {run_time}-{run_end_time or 'point'} ({tz_name})", flush=True)
                await asyncio.sleep(delay)
            for account_id, items in sorted(group_by_account(tasks).items()):
                print(f"Batch account {account_id}: {len(items)} tasks", flush=True)
                await run_serial(items)
                await asyncio.sleep(BATCH_ACCOUNT_GAP)
        finally:
            print(f"Batch finished: {BATCH_STATE['done']}/{BATCH_STATE['total']} done, {BATCH_STATE['failed']} failed", flush=True)
            BATCH_STATE["running"] = False
            BATCH_STATE["task_id"] = None
            BATCH_STATE["task_name"] = ""


async def run_all_tasks(task_ids: set[int] | None = None):
    """手动“全部运行”也按账号顺序串行，避免一次全打出去。"""
    global manual_batch_pending
    try:
        async with batch_execution_lock:
            tasks = load_enabled_tasks()
            if task_ids is not None:
                tasks = [task for task in tasks if task["id"] in task_ids]
            reset_batch_state(manual=True, total=len(tasks), window=None)
            for account_id, items in sorted(group_by_account(tasks).items()):
                print(f"Manual run account {account_id}: {len(items)} tasks", flush=True)
                await run_serial(items)
                await asyncio.sleep(BATCH_ACCOUNT_GAP)
    finally:
        manual_batch_pending = False
        if BATCH_STATE["manual"]:
            BATCH_STATE["running"] = False
            BATCH_STATE["manual"] = False
            BATCH_STATE["task_id"] = None
            BATCH_STATE["task_name"] = ""


def configure_schedule():
    with db() as conn:
        rows = conn.execute("SELECT run_time,run_end_time,timezone FROM tasks WHERE enabled=1").fetchall()
    for job in scheduler.get_jobs():
        if job.id.startswith("task-") or job.id.startswith("batch-"):
            scheduler.remove_job(job.id)
    windows = sorted({(row["run_time"], (row["run_end_time"] or "").strip(), row["timezone"]) for row in rows})
    for run_time, run_end_time, tz_name in windows:
        try:
            hour, minute = [int(x) for x in run_time.split(":", 1)]
            tz = ZoneInfo(tz_name)
        except (ValueError, ZoneInfoNotFoundError):
            print(f"Invalid schedule window {run_time}", flush=True)
            continue
        job_id = f"batch-{run_time}-{run_end_time or 'point'}-{tz_name}".replace(":", "")
        scheduler.add_job(run_account_batches, CronTrigger(hour=hour, minute=minute, timezone=tz), args=[run_time, run_end_time, tz_name], id=job_id, replace_existing=True, coalesce=True, max_instances=1)
        print(f"Batch job {job_id}", flush=True)
    configure_digest_jobs()


@asynccontextmanager
async def lifespan(_: FastAPI):
    secret = os.getenv("SESSION_SECRET", "")
    if len(secret) < 32 or secret == "replace-with-a-random-secret-at-least-32-characters":
        raise RuntimeError("请在 .env 中设置至少 32 个字符的随机 SESSION_SECRET")
    if not os.getenv("ADMIN_PASSWORD") or os.getenv("ADMIN_PASSWORD") == "replace-with-a-long-password":
        raise RuntimeError("请在 .env 中设置独立且足够强的 ADMIN_PASSWORD")
    init_db()
    with db() as conn:
        conn.execute(
            "UPDATE runs SET status='interrupted', finished_at=? WHERE status='running'",
            (datetime.now().astimezone().isoformat(timespec="seconds"),),
        )
    configure_schedule()
    scheduler.start()
    settings = get_settings()
    if settings.get("api_id") and settings.get("api_hash"):
        with db() as conn:
            account_ids = [row[0] for row in conn.execute("SELECT id FROM accounts")]
        for account_id in account_ids:
            try:
                tg = await ensure_client(account_id)
                if await tg.is_user_authorized():
                    print(f"Telegram user session {account_id} connected", flush=True)
                    await sync_account_name(account_id, tg)
            except Exception as exc:
                print(f"Telegram session {account_id} not connected: {exc}", flush=True)
    spawn(catch_up_missed_runs())
    yield
    scheduler.shutdown(wait=False)
    for tg in clients.values():
        if tg.is_connected():
            await tg.disconnect()


app = FastAPI(title="Telegram Check-in", lifespan=lifespan)
app.add_middleware(GZipMiddleware, minimum_size=800)
app.add_middleware(SessionMiddleware, secret_key=os.getenv("SESSION_SECRET", "missing-session-secret"), https_only=False, same_site="lax")
app.mount("/static", StaticFiles(directory=Path(__file__).parent / "static"), name="static")


@app.middleware("http")
async def security_headers(request: Request, call_next):
    """统一补上安全响应头；HTML 不缓存，保证界面更新后刷新即生效。"""
    response = await call_next(request)
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("Referrer-Policy", "same-origin")
    response.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
    if response.headers.get("content-type", "").startswith("text/html"):
        response.headers["Cache-Control"] = "no-store"
    return response


APP_STARTED_AT = time.time()
APP_VERSION = os.getenv("APP_VERSION", "dev")


@app.get("/healthz")
async def healthz():
    """健康检查同时验证数据库可读，避免“进程活着但数据层挂了”被误判为健康。"""
    try:
        with db() as conn:
            conn.execute("SELECT 1").fetchone()
        db_ok = True
    except Exception:
        db_ok = False
    body = {
        "ok": db_ok,
        "db": db_ok,
        "version": APP_VERSION,
        "uptime_seconds": int(time.time() - APP_STARTED_AT),
        "scheduler_running": bool(scheduler.running),
    }
    return JSONResponse(body, status_code=200 if db_ok else 503)


@app.get("/", response_class=HTMLResponse)
async def home(request: Request):
    if not request.session.get("authenticated"):
        return RedirectResponse("/login")
    return (Path(__file__).parent / "static" / "index.html").read_text(encoding="utf-8")


@app.get("/login", response_class=HTMLResponse)
async def login_page():
    return (Path(__file__).parent / "static" / "login.html").read_text(encoding="utf-8")


LOGIN_MAX_FAILURES = 5
LOGIN_WINDOW_SECONDS = 300


@app.post("/login")
async def login(request: Request, password: str = Form(...)):
    expected = os.getenv("ADMIN_PASSWORD", "")
    if not expected:
        raise HTTPException(503, "请在 .env 中设置 ADMIN_PASSWORD")
    ip = request.client.host if request.client else "unknown"
    now = time.time()
    with db() as conn:
        conn.execute("DELETE FROM login_failures WHERE at < ?", (now - 86400,))
        recent = conn.execute("SELECT COUNT(*) FROM login_failures WHERE ip=? AND at>=?", (ip, now - LOGIN_WINDOW_SECONDS)).fetchone()[0]
    if recent >= LOGIN_MAX_FAILURES:
        raise HTTPException(429, "密码尝试过于频繁，请 5 分钟后再试")
    # compare_digest 只接受 ASCII 或 bytes，用 bytes 比较以支持含中文/符号的密码
    if not hmac.compare_digest(password.encode("utf-8"), expected.encode("utf-8")):
        with db() as conn:
            conn.execute("INSERT INTO login_failures(ip, at) VALUES(?,?)", (ip, now))
        raise HTTPException(401, "密码不正确")
    with db() as conn:
        conn.execute("DELETE FROM login_failures WHERE ip=?", (ip,))
    request.session["authenticated"] = True
    return RedirectResponse("/", status_code=303)


@app.post("/logout")
async def logout(request: Request):
    request.session.clear()
    return RedirectResponse("/login", status_code=303)


@app.get("/api/status", dependencies=[Depends(require_login)])
async def status():
    state = {}
    for account_id, tg in clients.items():
        try:
            state[account_id] = bool(tg.is_connected() and await tg.is_user_authorized())
        except Exception:
            state[account_id] = False
    return {"authorized": any(state.values()), "accounts": state, "scheduled": any(job.id.startswith("task-") or job.id.startswith("batch-") for job in scheduler.get_jobs())}


@app.get("/api/config", dependencies=[Depends(require_login)])
async def config():
    s = get_settings()
    return {"api_id": s.get("api_id", ""), "api_id_set": bool(s.get("api_id")), "api_hash_set": bool(s.get("api_hash"))}


@app.post("/api/config", dependencies=[Depends(require_login)])
async def save_config(request: Request):
    payload = await request.json()
    allowed = {"api_id", "api_hash"}
    values = {k: str(v).strip() for k, v in payload.items() if k in allowed and str(v).strip()}
    set_settings(values)
    configure_schedule()
    return {"ok": True}


def mask_phone(phone: str) -> str:
    """已登录账号在界面上隐藏手机号，只留前后几位便于辨认。"""
    text = str(phone or "").strip()
    if len(text) <= 7:
        return "****" if text else ""
    return text[:6] + "****" + text[-3:]


@app.get("/api/accounts", dependencies=[Depends(require_login)])
async def list_accounts():
    with db() as conn:
        rows = conn.execute("SELECT id,name,phone,created_at FROM accounts ORDER BY id").fetchall()
    result = []
    for row in rows:
        item = dict(row)
        tg = clients.get(item["id"])
        try:
            item["authorized"] = bool(tg and tg.is_connected() and await tg.is_user_authorized())
        except Exception:
            item["authorized"] = False
        if item["authorized"]:
            item["phone"] = mask_phone(item["phone"])
            item["phone_hidden"] = True
        else:
            item["phone_hidden"] = False
        result.append(item)
    return result


@app.post("/api/accounts", dependencies=[Depends(require_login)])
async def add_account(request: Request):
    payload = await request.json()
    name, phone = str(payload.get("name", "")).strip(), str(payload.get("phone", "")).strip()
    if not phone:
        raise HTTPException(400, "手机号必填")
    name = name or f"账号 {phone[-4:]}"
    now = datetime.now().astimezone().isoformat(timespec="seconds")
    with db() as conn:
        cur = conn.execute("INSERT INTO accounts(name,phone,created_at) VALUES(?,?,?)", (name[:100], phone, now))
    return {"id": cur.lastrowid, "ok": True}


@app.put("/api/accounts/{account_id}", dependencies=[Depends(require_login)])
async def update_account(account_id: int, request: Request):
    payload = await request.json()
    name = str(payload.get("name", "")).strip()
    phone = str(payload.get("phone", "")).strip()
    with db() as conn:
        row = conn.execute("SELECT name,phone FROM accounts WHERE id=?", (account_id,)).fetchone()
        if not row:
            raise HTTPException(404, "找不到账号")
        # 账号名称由 Telegram 昵称自动同步；手机号在已登录账号上做了掩码，带 * 或留空都按“保持原样”处理
        name = name or row["name"]
        if not phone or "*" in phone:
            phone = row["phone"]
        conn.execute("UPDATE accounts SET name=?,phone=? WHERE id=?", (name[:100], phone, account_id))
    return {"ok": True}


@app.delete("/api/accounts/{account_id}", dependencies=[Depends(require_login)])
async def delete_account(account_id: int):
    with db() as conn:
        count = conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0]
        linked = conn.execute("SELECT COUNT(*) FROM tasks WHERE account_id=?", (account_id,)).fetchone()[0]
        exists = conn.execute("SELECT 1 FROM accounts WHERE id=?", (account_id,)).fetchone()
    if not exists:
        raise HTTPException(404, "找不到账号")
    if count <= 1:
        raise HTTPException(400, "至少保留一个 Telegram 账号")
    if linked:
        raise HTTPException(400, "该账号仍有关联任务，请先删除或改派这些任务")
    tg = clients.pop(account_id, None)
    login_phone_code_hash.pop(account_id, None)
    qr_state = qr_states.pop(account_id, None)
    if qr_state and qr_state.get("task"):
        qr_state["task"].cancel()
    if tg and tg.is_connected():
        try:
            if await tg.is_user_authorized():
                await tg.log_out()
            else:
                await tg.disconnect()
        except Exception:
            await tg.disconnect()
    session_file = DATA_DIR / f"telegram-account-{account_id}.session"
    for path in (session_file, Path(str(session_file) + "-journal"), Path(str(session_file) + "-wal"), Path(str(session_file) + "-shm")):
        if path.exists():
            path.unlink()
    with db() as conn:
        conn.execute("DELETE FROM accounts WHERE id=?", (account_id,))
    return {"ok": True}


@app.post("/api/login-code", dependencies=[Depends(require_login)])
async def send_login_code(request: Request):
    payload = await request.json()
    account_id = int(payload.get("account_id", 1))
    tg = await ensure_client(account_id)
    with db() as conn:
        row = conn.execute("SELECT phone FROM accounts WHERE id=?", (account_id,)).fetchone()
    phone = row["phone"].strip() if row else ""
    if not phone:
        raise HTTPException(400, "请先填写该账号的手机号")
    sent = await tg.send_code_request(phone)
    login_phone_code_hash[account_id] = sent.phone_code_hash
    return {"ok": True, "message": "验证码已发送到 Telegram"}


def qr_image_data(url: str) -> str:
    qr = qrcode.QRCode(error_correction=qrcode.constants.ERROR_CORRECT_M, box_size=5, border=3)
    qr.add_data(url)
    qr.make(fit=True)
    image = qr.make_image(image_factory=SvgPathImage)
    output = io.BytesIO()
    image.save(output)
    return "data:image/svg+xml;base64," + base64.b64encode(output.getvalue()).decode("ascii")


async def sync_account_name(account_id: int, tg=None):
    """登录成功后把账号名称同步成 Telegram 昵称，不再依赖手动填写。"""
    tg = tg or clients.get(account_id)
    if not tg:
        return
    try:
        me = await tg.get_me()
    except Exception as exc:
        print(f"Sync name failed for account {account_id}: {exc}", flush=True)
        return
    if not me:
        return
    name = " ".join(part for part in (me.first_name or "", me.last_name or "") if part).strip()
    if not name:
        name = f"@{me.username}" if me.username else ""
    if not name:
        return
    with db() as conn:
        conn.execute("UPDATE accounts SET name=? WHERE id=?", (name[:100], account_id))
    print(f"Account {account_id} name synced: {name}", flush=True)


async def qr_waiter(account_id: int):
    state = qr_states.get(account_id)
    if not state:
        return
    tg = state["client"]
    try:
        for _ in range(20):
            qr = state["qr"]
            try:
                await qr.wait(timeout=30)
                state["status"] = "authorized"
                state["message"] = "扫码登录成功"
                state["image"] = None
                await sync_account_name(account_id, tg)
                state["qr"] = None
                state["client"] = None
                return
            except asyncio.TimeoutError:
                qr = await tg.qr_login()
                state["qr"] = qr
                state["image"] = qr_image_data(qr.url)
                state["status"] = "waiting"
                state["message"] = "二维码已刷新，请扫描新码"
            except SessionPasswordNeededError:
                state["status"] = "password_required"
                state["message"] = "账号启用了两步验证，请输入密码完成登录"
                state["image"] = None
                return
        state["status"] = "expired"
        state["message"] = "二维码登录等待超时，请重新开始"
        state["image"] = None
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        state["status"] = "failed"
        state["message"] = str(exc)[:300]
        state["image"] = None


@app.post("/api/accounts/{account_id}/qr", dependencies=[Depends(require_login)])
async def start_qr_login(account_id: int):
    tg = await ensure_client(account_id)
    if await tg.is_user_authorized():
        raise HTTPException(400, "该账号已经登录")
    old = qr_states.get(account_id)
    if old and old.get("task") and not old["task"].done():
        old["task"].cancel()
    qr = await tg.qr_login()
    qr_states[account_id] = {"qr": qr, "client": tg, "status": "waiting", "message": "请使用已登录的 Telegram 手机 App 扫描二维码", "image": qr_image_data(qr.url)}
    qr_states[account_id]["task"] = asyncio.create_task(qr_waiter(account_id))
    state = qr_states[account_id]
    return {"status": state["status"], "message": state["message"], "image": state["image"]}


@app.get("/api/accounts/{account_id}/qr", dependencies=[Depends(require_login)])
async def get_qr_status(account_id: int):
    state = qr_states.get(account_id)
    if not state:
        raise HTTPException(404, "没有进行中的二维码登录")
    return {"status": state["status"], "message": state["message"], "image": state.get("image")}


@app.post("/api/accounts/{account_id}/qr/password", dependencies=[Depends(require_login)])
async def qr_login_password(account_id: int, request: Request):
    state = qr_states.get(account_id)
    if not state or state.get("status") != "password_required":
        raise HTTPException(400, "当前没有等待两步验证密码的登录")
    payload = await request.json()
    try:
        await state["client"].sign_in(password=payload.get("password", ""))
    except Exception as exc:
        raise HTTPException(400, str(exc))
    state["status"] = "authorized"
    state["message"] = "扫码登录成功"
    await sync_account_name(account_id, state.get("client"))
    state["client"] = None
    state["qr"] = None
    return {"ok": True}


@app.delete("/api/accounts/{account_id}/qr", dependencies=[Depends(require_login)])
async def cancel_qr_login(account_id: int):
    state = qr_states.pop(account_id, None)
    if state and state.get("task"):
        state["task"].cancel()
    return {"ok": True}


@app.post("/api/verify-code", dependencies=[Depends(require_login)])
async def verify_code(request: Request):
    payload = await request.json()
    account_id = int(payload.get("account_id", 1))
    tg = await ensure_client(account_id)
    if account_id not in login_phone_code_hash:
        raise HTTPException(400, "请先获取验证码")
    try:
        if payload.get("password"):
            await tg.sign_in(password=payload["password"])
        else:
            with db() as conn:
                row = conn.execute("SELECT phone FROM accounts WHERE id=?", (account_id,)).fetchone()
            await tg.sign_in(phone=row["phone"], code=payload.get("code", ""), phone_code_hash=login_phone_code_hash[account_id])
    except SessionPasswordNeededError:
        return {"password_required": True}
    login_phone_code_hash.pop(account_id, None)
    await sync_account_name(account_id, tg)
    return {"ok": True}


@app.get("/api/accounts/{account_id}/chats", dependencies=[Depends(require_login)])
async def list_account_chats(account_id: int, limit: int = 100):
    """拉取该 Telegram 账号的会话列表，供新建任务时直接挑选机器人。"""
    tg = await ensure_client(account_id)
    if not await tg.is_user_authorized():
        raise HTTPException(400, "该账号尚未登录，无法读取会话")
    items = []
    try:
        async for dialog in tg.iter_dialogs(limit=max(1, min(limit, 300))):
            entity = dialog.entity
            username = getattr(entity, "username", None) or ""
            is_bot = bool(getattr(entity, "bot", False))
            items.append({
                "id": dialog.id,
                "name": dialog.name or username or str(dialog.id),
                "username": username,
                "is_bot": is_bot,
                "is_group": bool(getattr(entity, "megagroup", False) or getattr(entity, "gigagroup", False)),
            })
    except Exception as exc:
        raise HTTPException(400, f"读取会话失败：{str(exc)[:120]}")
    items.sort(key=lambda x: (not x["is_bot"], not x["username"], x["name"]))
    return items


@app.post("/api/run", dependencies=[Depends(require_login)])
async def run_all_now():
    global manual_batch_pending
    with db() as conn:
        rows = [dict(row) for row in conn.execute("SELECT * FROM tasks WHERE enabled=1 ORDER BY id")]
    if not rows:
        raise HTTPException(400, "还没有启用的签到任务")
    if BATCH_STATE["running"] or manual_batch_pending:
        raise HTTPException(409, "已有批次在执行，请等这一轮跑完再点")
    busy = running_task_ids()
    pending = [task for task in rows if task["id"] not in busy]
    if not pending:
        return {"ok": True, "count": 0, "skipped": len(rows), "message": "所有任务都在执行中，已跳过"}
    # 先置独立标记再起协程，避免连点两下时两次请求都判定为“空闲”而重复发。
    # BATCH_STATE 只由实际持有批次锁的协程维护，避免排队的手动任务覆盖定时批次进度。
    manual_batch_pending = True
    spawn(run_all_tasks({task["id"] for task in pending}))
    skipped = len(rows) - len(pending)
    message = f"已开始按账号顺序串行执行 {len(pending)} 个任务" + (f"，{skipped} 个正在执行中已跳过" if skipped else "")
    return {"ok": True, "count": len(pending), "skipped": skipped, "message": message}


@app.get("/api/notifications", dependencies=[Depends(require_login)])
async def notifications():
    with db() as conn:
        rows = conn.execute("SELECT id,name,chat_id,enabled,mode,digest_time,last_sent_at,last_sent_ok,last_error,last_digest_at FROM notifications ORDER BY id").fetchall()
    return [dict(row) for row in rows]


def notice_payload(payload: dict) -> dict:
    name = str(payload.get("name", "")).strip()
    token = str(payload.get("token", "")).strip()
    chat_id = str(payload.get("chat_id", "")).strip()
    mode = str(payload.get("mode", "per_task")).strip()
    digest_time = str(payload.get("digest_time", "00:15")).strip()
    if not name or not token or not chat_id:
        raise HTTPException(400, "名称、Bot Token 和 Chat ID 都需要填写")
    if mode not in NOTICE_MODES:
        raise HTTPException(400, "通知模式只支持 per_task / digest / failure_only")
    try:
        hour, minute = [int(x) for x in digest_time.split(":", 1)]
        if not (0 <= hour < 24 and 0 <= minute < 60):
            raise ValueError()
    except ValueError:
        raise HTTPException(400, "汇总通知时间格式应为 HH:MM")
    return {"name": name[:80], "token": token, "chat_id": chat_id, "mode": mode, "digest_time": digest_time, "enabled": 1 if payload.get("enabled", True) else 0}


@app.post("/api/notifications", dependencies=[Depends(require_login)])
async def add_notification(request: Request):
    values = notice_payload(await request.json())
    with db() as conn:
        cur = conn.execute("INSERT INTO notifications(name,token,chat_id,mode,digest_time,enabled) VALUES(:name,:token,:chat_id,:mode,:digest_time,:enabled)", values)
        new_id = cur.lastrowid
    configure_digest_jobs()
    return {"id": new_id, "ok": True}


@app.put("/api/notifications/{notification_id}", dependencies=[Depends(require_login)])
async def update_notification(notification_id: int, request: Request):
    payload = await request.json()
    # 编辑表单不回显 Bot Token，留空表示“沿用原 Token”
    if not str(payload.get("token", "")).strip():
        with db() as conn:
            row = conn.execute("SELECT token FROM notifications WHERE id=?", (notification_id,)).fetchone()
        if not row:
            raise HTTPException(404, "找不到通知机器人")
        payload["token"] = row["token"]
    values = notice_payload(payload)
    values["id"] = notification_id
    with db() as conn:
        cur = conn.execute("UPDATE notifications SET name=:name,token=:token,chat_id=:chat_id,mode=:mode,digest_time=:digest_time,enabled=:enabled WHERE id=:id", values)
        if not cur.rowcount:
            raise HTTPException(404, "找不到通知机器人")
    configure_digest_jobs()
    return {"ok": True}


@app.delete("/api/notifications/{notification_id}", dependencies=[Depends(require_login)])
async def delete_notification(notification_id: int):
    with db() as conn:
        conn.execute("DELETE FROM notifications WHERE id=?", (notification_id,))
    configure_digest_jobs()
    return {"ok": True}


@app.post("/api/notifications/{notification_id}/test", dependencies=[Depends(require_login)])
async def test_notification(notification_id: int):
    with db() as conn:
        row = conn.execute("SELECT * FROM notifications WHERE id=?", (notification_id,)).fetchone()
    if not row:
        raise HTTPException(404, "找不到通知机器人")
    tz = ZoneInfo("Asia/Shanghai")
    now = datetime.now(tz)
    sample = {
        "status": "success", "started_at": now.isoformat(timespec="seconds"),
        "account_name": "efls", "account_id": 3, "task_name": "Ai 会员专属（奥创）", "detail": "",
    }
    if row["mode"] == "digest":
        text = f"📅 {now.strftime('%Y-%m-%d')} 签到汇总：成功 1 / 失败 0 / 共 1\n" + run_line(sample, tz)
    else:
        text = "🔔 通知测试\n" + run_line(sample, tz)
    ok, error = await push_message(row["token"], row["chat_id"], text)
    record_push(row["id"], ok, error)
    if not ok:
        raise HTTPException(400, "Telegram Bot API 返回错误，请检查 Token 和 Chat ID")
    return {"ok": True}


def normalize_target(value: str) -> str:
    """接受 @user、user、t.me/user、https://t.me/user 等写法，统一存成 @user。"""
    text = str(value or "").strip()
    if not text:
        return ""
    lower = text.lower()
    if lower.startswith("https://t.me/"):
        text = text[len("https://t.me/"):]
    elif lower.startswith("http://t.me/"):
        text = text[len("http://t.me/"):]
    elif lower.startswith("t.me/"):
        text = text[len("t.me/"):]
    elif lower.startswith("telegram.me/"):
        text = text[len("telegram.me/"):]
    text = text.split("?", 1)[0].strip().strip("/")
    if text.startswith("@"):
        return text
    return "@" + text


def task_payload(payload: dict):
    name = str(payload.get("name", "")).strip()
    target = normalize_target(payload.get("target", ""))
    command = str(payload.get("command", "")).strip()
    run_time = str(payload.get("run_time", "09:00")).strip()
    run_end_time = str(payload.get("run_end_time", "")).strip()
    timezone = str(payload.get("timezone", "Asia/Shanghai")).strip()
    try:
        hour, minute = [int(x) for x in run_time.split(":", 1)]
        if not (0 <= hour < 24 and 0 <= minute < 60):
            raise ValueError()
        ZoneInfo(timezone)
        if run_end_time:
            eh, em = [int(x) for x in run_end_time.split(":", 1)]
            if not (0 <= eh < 24 and 0 <= em < 60):
                raise ValueError()
            if eh * 60 + em <= hour * 60 + minute:
                raise HTTPException(400, "结束时间必须晚于开始时间（不支持跨零点区间）")
    except HTTPException:
        raise
    except (ValueError, ZoneInfoNotFoundError):
        raise HTTPException(400, "请检查签到时间和时区")
    keywords = payload.get("success_keywords", [])
    if isinstance(keywords, str):
        keywords = [x.strip() for x in keywords.splitlines() if x.strip()]
    if not isinstance(keywords, list) or any(not isinstance(x, str) for x in keywords):
        raise HTTPException(400, "成功关键词格式不正确")
    if not target or not command:
        raise HTTPException(400, "机器人用户名和签到命令都必填")
    name = name or target
    try:
        account_id = int(payload.get("account_id", 1))
    except (TypeError, ValueError):
        raise HTTPException(400, "请选择 Telegram 账号")
    with db() as conn:
        if not conn.execute("SELECT 1 FROM accounts WHERE id=?", (account_id,)).fetchone():
            raise HTTPException(400, "所选 Telegram 账号不存在")
    actions = payload.get("actions") or [{"type": "send", "text": command}]
    if not isinstance(actions, list) or len(actions) > 30:
        raise HTTPException(400, "动作需要是最多 30 项的列表")
    clean_actions = []
    for action in actions:
        if not isinstance(action, dict) or action.get("type") not in {"send", "click", "wait", "expect"}:
            raise HTTPException(400, "动作类型只支持 send、click、wait、expect")
        kind = action["type"]
        if kind in {"send", "click"} and not str(action.get("text", "")).strip():
            raise HTTPException(400, f"{kind} 动作需要填写文本")
        item = {"type": kind}
        if kind in {"send", "click"}:
            item["text"] = str(action.get("text", "")).strip()[:2000]
        elif kind == "wait":
            item["seconds"] = _as_int(action.get("seconds", 1), 1, 1, 300)
        elif kind == "expect":
            expected = action.get("keywords", [])
            if isinstance(expected, str):
                expected = [x.strip() for x in expected.split(",") if x.strip()]
            if not isinstance(expected, list) or not expected:
                raise HTTPException(400, "expect 动作至少需要一个关键词")
            item["keywords"] = [str(x)[:100] for x in expected[:30]]
        clean_actions.append(item)
    random_seconds = _as_int(payload.get("random_seconds", 0), 0, 0, 3600)
    if random_seconds >= TASK_TIMEOUT_SECONDS:
        raise HTTPException(400, f"随机延迟必须小于总超时 {TASK_TIMEOUT_SECONDS} 秒")
    return {
        "name": name[:100], "target": target, "command": command, "account_id": account_id,
        "run_time": run_time, "run_end_time": run_end_time, "timezone": timezone,
        "wait_seconds": _as_int(payload.get("wait_seconds", 30), 30, 5, 300),
        "retry_count": _as_int(payload.get("retry_count", 1), 1, 0, 5),
        "random_seconds": random_seconds,
        "success_keywords": json.dumps(keywords[:30], ensure_ascii=False),
        "actions": json.dumps(clean_actions, ensure_ascii=False),
        "enabled": 1 if payload.get("enabled", True) else 0,
    }


@app.get("/api/tasks", dependencies=[Depends(require_login)])
async def list_tasks():
    next_runs: dict[tuple[str, str, str], str | None] = {}
    for job in scheduler.get_jobs():
        if job.id.startswith("batch-"):
            try:
                key = (job.args[0], (job.args[1] or "").strip(), job.args[2])
            except (AttributeError, IndexError, TypeError):
                continue
            next_runs[key] = job.next_run_time.isoformat(timespec="seconds") if job.next_run_time else None
    queue: dict[int, dict] = {}
    plan: dict[tuple[str, str, str], list[dict]] = {}
    for row in load_enabled_tasks():
        plan.setdefault(batch_key(row), []).append(row)
    for key, rows in plan.items():
        offset, total = 0, len(rows)
        span = window_minutes({"run_time": key[0], "run_end_time": key[1]})
        if span > 0:
            offset = (span * 60) // 2  # 批次在窗口内随机开始，取中位数估算
        for pos, row in enumerate(rows, 1):
            queue[row["id"]] = {"queue_pos": pos, "queue_total": total, "est_offset": offset}
            offset += max(1, _as_int(row["wait_seconds"], 30, 1, 300)) + BATCH_TASK_GAP
    result = []
    metrics: dict[int, dict] = {}
    with db() as conn:
        for run in conn.execute("SELECT task_id,status,started_at FROM runs ORDER BY id DESC").fetchall():
            item = metrics.setdefault(run["task_id"], {"fail_streak": 0, "last_success_at": None, "open": True})
            if not item["open"]:
                continue
            if run["status"] == "success":
                item["last_success_at"] = run["started_at"]
                item["open"] = False
            elif run["status"] == "failed":
                item["fail_streak"] += 1
        # 一次查出每个任务的最后一条执行记录，避免在循环里做 N 次查询
        last_runs = {
            row["task_id"]: dict(row)
            for row in conn.execute(
                "SELECT r.id,r.task_id,r.status,r.started_at,r.finished_at,r.detail FROM runs r "
                "JOIN (SELECT task_id, MAX(id) AS mid FROM runs GROUP BY task_id) m ON r.id = m.mid"
            ).fetchall()
        }
        rows = conn.execute("SELECT * FROM tasks ORDER BY account_id, id").fetchall()
        for row in rows:
            item = dict(row)
            item["success_keywords"] = json.loads(item["success_keywords"] or "[]")
            item["actions"] = json.loads(item["actions"] or "[]")
            item["next_run"] = next_runs.get(batch_key(item))
            item["fail_streak"] = metrics.get(item["id"], {}).get("fail_streak", 0)
            item["last_success_at"] = metrics.get(item["id"], {}).get("last_success_at")
            plan_item = queue.get(item["id"])
            item["queue_pos"] = plan_item["queue_pos"] if plan_item else None
            item["queue_total"] = plan_item["queue_total"] if plan_item else None
            item["est_run"] = None
            if item["next_run"] and plan_item:
                try:
                    base = datetime.fromisoformat(item["next_run"])
                    item["est_run"] = (base + timedelta(seconds=plan_item["est_offset"])).isoformat(timespec="seconds")
                except ValueError:
                    pass
            item["last_run"] = last_runs.get(item["id"])
            result.append(item)
    return result


@app.get("/api/batch", dependencies=[Depends(require_login)])
async def batch_status():
    job = next((j for j in scheduler.get_jobs() if j.id.startswith("batch-")), None)
    return {
        **BATCH_STATE,
        "pending_manual": manual_batch_pending,
        "next_run": job.next_run_time.isoformat(timespec="seconds") if job and job.next_run_time else None,
    }


@app.get("/api/overview", dependencies=[Depends(require_login)])
async def overview():
    """前端一次轮询取回全部状态，替代原来每 30 秒分别请求 5 个接口。"""
    tz = ZoneInfo("Asia/Shanghai")
    today_start = datetime.now(tz).replace(hour=0, minute=0, second=0, microsecond=0)
    with db() as conn:
        rows = conn.execute("SELECT status,started_at FROM runs ORDER BY id DESC LIMIT 500").fetchall()
    ok = failed = 0
    for row in rows:
        when = _local_dt(row["started_at"], tz)
        if not when or when < today_start:
            continue
        if row["status"] == "success":
            ok += 1
        elif row["status"] == "failed":
            failed += 1
    return {
        "status": await status(),
        "accounts": await list_accounts(),
        "tasks": await list_tasks(),
        "batch": await batch_status(),
        "today": {"success": ok, "failed": failed},
        "server_time": datetime.now().astimezone().isoformat(timespec="seconds"),
        "version": APP_VERSION,
    }


@app.post("/api/tasks/{task_id}/toggle", dependencies=[Depends(require_login)])
async def toggle_task(task_id: int):
    """任务卡上的启停开关：只翻转 enabled，不改其它配置。"""
    with db() as conn:
        row = conn.execute("SELECT enabled FROM tasks WHERE id=?", (task_id,)).fetchone()
        if not row:
            raise HTTPException(404, "找不到任务")
        enabled = 0 if row["enabled"] else 1
        conn.execute(
            "UPDATE tasks SET enabled=?, updated_at=? WHERE id=?",
            (enabled, datetime.now().astimezone().isoformat(timespec="seconds"), task_id),
        )
    configure_schedule()
    return {"ok": True, "enabled": bool(enabled)}


@app.post("/api/tasks", dependencies=[Depends(require_login)])
async def create_task(request: Request):
    values = task_payload(await request.json())
    now = datetime.now().astimezone().isoformat(timespec="seconds")
    with db() as conn:
        cur = conn.execute("""INSERT INTO tasks(name,target,command,account_id,run_time,run_end_time,timezone,wait_seconds,retry_count,random_seconds,success_keywords,actions,enabled,created_at,updated_at)
            VALUES(:name,:target,:command,:account_id,:run_time,:run_end_time,:timezone,:wait_seconds,:retry_count,:random_seconds,:success_keywords,:actions,:enabled,:now,:now)""", {**values, "now": now})
        task_id = cur.lastrowid
    configure_schedule()
    return {"id": task_id, "ok": True}


@app.put("/api/tasks/{task_id}", dependencies=[Depends(require_login)])
async def update_task(task_id: int, request: Request):
    values = task_payload(await request.json())
    values["updated_at"] = datetime.now().astimezone().isoformat(timespec="seconds")
    with db() as conn:
        cur = conn.execute("""UPDATE tasks SET name=:name,target=:target,command=:command,account_id=:account_id,run_time=:run_time,run_end_time=:run_end_time,timezone=:timezone,
            wait_seconds=:wait_seconds,retry_count=:retry_count,random_seconds=:random_seconds,success_keywords=:success_keywords,actions=:actions,
            enabled=:enabled,updated_at=:updated_at WHERE id=:id""", {**values, "id": task_id})
    if not cur.rowcount:
        raise HTTPException(404, "找不到任务")
    configure_schedule()
    return {"ok": True}


@app.delete("/api/tasks/{task_id}", dependencies=[Depends(require_login)])
async def delete_task(task_id: int):
    with db() as conn:
        conn.execute("DELETE FROM tasks WHERE id=?", (task_id,))
    configure_schedule()
    return {"ok": True}


@app.post("/api/tasks/{task_id}/run", dependencies=[Depends(require_login)])
async def run_task_now(task_id: int):
    task = get_task(task_id)
    if not task:
        raise HTTPException(404, "找不到任务")
    if task_id in running_task_ids():
        raise HTTPException(409, "该任务正在执行中，请等待本次结果")
    run_id = create_run_row(task)
    spawn(run_task_record(task_id, run_id))
    return {"ok": True, "run_id": run_id, "message": "任务已开始执行，结果会写入执行记录"}


@app.get("/api/runs", dependencies=[Depends(require_login)])
async def list_runs(limit: int = 50, offset: int = 0, task_id: int | None = None, status: str | None = None):
    limit = max(1, min(limit, 200))
    offset = max(0, offset)
    where, params = [], []
    if task_id:
        where.append("task_id=?")
        params.append(task_id)
    if status:
        where.append("status=?")
        params.append(status)
    clause = (" WHERE " + " AND ".join(where)) if where else ""
    with db() as conn:
        total = conn.execute("SELECT COUNT(*) FROM runs" + clause, params).fetchone()[0]
        rows = conn.execute("SELECT * FROM runs" + clause + " ORDER BY id DESC LIMIT ? OFFSET ?", params + [limit, offset]).fetchall()
    return {"total": total, "items": [dict(row) for row in rows]}


@app.get("/api/runs/export", dependencies=[Depends(require_login)])
async def export_runs(task_id: int | None = None, status: str | None = None):
    """按当前筛选条件导出执行记录，Excel 直接可打开。"""
    where, params = [], []
    if task_id:
        where.append("task_id=?")
        params.append(task_id)
    if status:
        where.append("status=?")
        params.append(status)
    clause = (" WHERE " + " AND ".join(where)) if where else ""
    with db() as conn:
        rows = conn.execute("SELECT * FROM runs" + clause + " ORDER BY id DESC LIMIT 5000", params).fetchall()
    tz = ZoneInfo("Asia/Shanghai")
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(["编号", "任务", "账号", "目标机器人", "结果", "开始时间", "结束时间", "详情"])
    for row in rows:
        started = _local_dt(row["started_at"], tz)
        finished = _local_dt(row["finished_at"], tz) if row["finished_at"] else None
        writer.writerow([
            row["id"], row["task_name"], row["account_name"] or f"账号 {row['account_id']}", row["target"],
            status_label(row["status"]),
            started.strftime("%Y-%m-%d %H:%M:%S") if started else row["started_at"],
            finished.strftime("%Y-%m-%d %H:%M:%S") if finished else "",
            row["detail"] or "",
        ])
    filename = f"runs-{datetime.now(tz).strftime('%Y%m%d-%H%M')}.csv"
    return Response(
        content=buffer.getvalue().encode("utf-8-sig"),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.delete("/api/runs/{run_id}", dependencies=[Depends(require_login)])
async def delete_run(run_id: int):
    with db() as conn:
        cur = conn.execute("DELETE FROM runs WHERE id=?", (run_id,))
        if not cur.rowcount:
            raise HTTPException(404, "找不到这条执行记录")
    return {"ok": True}


@app.post("/api/runs/clear", dependencies=[Depends(require_login)])
async def clear_runs(keep: int = 0):
    with db() as conn:
        if keep > 0:
            conn.execute("DELETE FROM runs WHERE id NOT IN (SELECT id FROM runs ORDER BY id DESC LIMIT ?)", (keep,))
        else:
            conn.execute("DELETE FROM runs")
    return {"ok": True}
