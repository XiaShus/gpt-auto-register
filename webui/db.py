"""SQLite 号池 + 注册结果存储。

表结构：
  outlook_accounts: 接码号池（多种邮箱混放，kind 列区分 + 状态机）
  registered:       注册成功结果（凭证 JSON）

关于 outlook_accounts 这个表名：
    它现在装的不止 outlook（还有 gmail / icloud / qq ...），名字已经不准，
    但改表名要动迁移和一堆 SQL，收益只是好看一点，风险不值。
    真正区分类型的是 kind 列。

凭证字段用「并集列」而不是 extra_json：
    outlook/gmail 用 password+client_id+refresh_token，
    icloud 这类中转只用 relay_url，各自把不用的列留空。
    几种邮箱的规模下，并集列比 JSON 好 —— 能建索引、能加约束、
    SQL 里直接看得见。加新邮箱时如果要新字段，就再 ALTER 加一列。
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import random
import sqlite3
import sys
import threading
import time
from pathlib import Path
from typing import Optional

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

DB_PATH = Path(__file__).resolve().parent / "webui.db"

_lock = threading.Lock()  # SQLite 写入串行化


def _conn() -> sqlite3.Connection:
    con = sqlite3.connect(str(DB_PATH), check_same_thread=False, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    return con


def init_db():
    con = _conn()
    con.executescript("""
        CREATE TABLE IF NOT EXISTS outlook_accounts (
            email           TEXT PRIMARY KEY,
            password        TEXT,
            client_id       TEXT,
            refresh_token   TEXT,
            relay_url       TEXT,       -- 中转取码 URL（icloud 类用，其余留空）
            kind            TEXT NOT NULL DEFAULT 'outlook',
                            -- 邮箱类型，对应 mail_providers 注册表的 kind
            status          TEXT NOT NULL DEFAULT 'available',
                            -- available / in_use / done / failed
            imported_at     REAL,
            claimed_at      REAL,
            finished_at     REAL,
            fail_reason     TEXT,
            attempts        INTEGER NOT NULL DEFAULT 0
                            -- 该邮箱被尝试注册的次数（跨 claim）。
                            -- 网络/会话类失败不再无限 release 回池，见 attempts 上限。
        );

        CREATE INDEX IF NOT EXISTS idx_outlook_status ON outlook_accounts(status);
        -- idx_outlook_kind 不在这里建：老库此刻还没有 kind 列，
        -- 建索引会当场报错。放到下面补完列之后再建。

        CREATE TABLE IF NOT EXISTS settings (
            key     TEXT PRIMARY KEY,
            value   TEXT
        );

        CREATE TABLE IF NOT EXISTS registered (
            email           TEXT PRIMARY KEY,
            password        TEXT,
            access_token    TEXT,
            session_token   TEXT,
            refresh_token   TEXT,
            id_token        TEXT,
            device_id       TEXT,
            csrf_token      TEXT,
            cookie_header   TEXT,
            totp_secret     TEXT,
            totp_factor_id  TEXT,
            extra_json      TEXT,
            created_at      REAL
        );

        CREATE TABLE IF NOT EXISTS runs (
            run_id          TEXT PRIMARY KEY,
            email           TEXT,
            status          TEXT,        -- running / done / failed
            started_at      REAL,
            finished_at     REAL,
            log_path        TEXT,
            error           TEXT,
            error_category  TEXT         -- network / account / unknown
        );

        -- 推送目标：取代原来三个写死的导出槽位。
        -- 每次注册成功按 weight 随机选一个 enabled 目标推送，默认全为 1 即 1:1。
        CREATE TABLE IF NOT EXISTS push_targets (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            name            TEXT NOT NULL,
            type            TEXT NOT NULL,   -- cpa / sub2api / chatgpt2api / chat2api_go
            url             TEXT NOT NULL,
            credential      TEXT,            -- 管理密钥；chat2api_go 用 X-Admin-Token
            group_id        TEXT,
            weight          INTEGER NOT NULL DEFAULT 1,
            enabled         INTEGER NOT NULL DEFAULT 1,
            timeout         INTEGER NOT NULL DEFAULT 15,
            fail_count      INTEGER NOT NULL DEFAULT 0,
            last_error      TEXT,
            created_at      REAL,
            updated_at      REAL
        );

        -- VeilImage CDK 自动提号队列（卡密明文仅存服务端，前端仅返回 key_masked）
        CREATE TABLE IF NOT EXISTS veilimage_cdks (
            id                INTEGER PRIMARY KEY AUTOINCREMENT,
            cdk_key           TEXT NOT NULL,
            key_hash          TEXT NOT NULL UNIQUE,
            key_masked        TEXT NOT NULL,
            note              TEXT NOT NULL DEFAULT '',
            status            TEXT NOT NULL DEFAULT 'active',
            remaining_balance INTEGER,
            last_allocated    INTEGER NOT NULL DEFAULT 0,
            total_claimed     INTEGER NOT NULL DEFAULT 0,
            last_claimed_at   REAL,
            last_error        TEXT NOT NULL DEFAULT '',
            sort_order        INTEGER NOT NULL DEFAULT 0,
            created_at        REAL,
            updated_at        REAL
        );
        CREATE INDEX IF NOT EXISTS idx_veilimage_cdks_status
            ON veilimage_cdks(status, sort_order, id);
    """)
    con.commit()
    # 老 DB migrate：error_category 在后期才加，对已建表补列
    cur = con.execute("PRAGMA table_info(runs)")
    cols = {r[1] for r in cur.fetchall()}
    if "error_category" not in cols:
        con.execute("ALTER TABLE runs ADD COLUMN error_category TEXT")
        con.commit()

    # 老 DB migrate：号池多邮箱混放（kind / relay_url 在后期才加）
    # 存量行全部是 outlook 时代导进去的，DEFAULT 'outlook' 正好把它们
    # 归位，不需要额外 UPDATE。重复执行无副作用。
    cur = con.execute("PRAGMA table_info(outlook_accounts)")
    acc_cols = {r[1] for r in cur.fetchall()}
    if "kind" not in acc_cols:
        con.execute(
            "ALTER TABLE outlook_accounts ADD COLUMN kind TEXT NOT NULL DEFAULT 'outlook'"
        )
        con.commit()
    if "relay_url" not in acc_cols:
        con.execute("ALTER TABLE outlook_accounts ADD COLUMN relay_url TEXT")
        con.commit()
    # 老 DB migrate：重试计数（毒邮箱熔断用）。SQLite/MySQL/Postgres 都支持
    # 带默认值的 ADD COLUMN；存量行补 0 而不是补历史次数是有意为之 ——
    # 历史次数无从还原，把存量号当「全新」放行一次比误熔断安全。
    if "attempts" not in acc_cols:
        con.execute(
            "ALTER TABLE outlook_accounts ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0"
        )
        con.commit()
    # 索引建在补列之后，否则老库上 CREATE INDEX 会因为没有 kind 列而失败
    con.execute(
        "CREATE INDEX IF NOT EXISTS idx_outlook_kind ON outlook_accounts(kind, status)"
    )
    con.commit()

    # 老 DB migrate：registered 的 2FA 两列（totp_secret / totp_factor_id）后期才加。
    # secret 一次性下发、服务端取不回，务必单独补列持久化。重复执行无副作用。
    cur = con.execute("PRAGMA table_info(registered)")
    reg_cols = {r[1] for r in cur.fetchall()}
    if "totp_secret" not in reg_cols:
        con.execute("ALTER TABLE registered ADD COLUMN totp_secret TEXT")
        con.commit()
    if "totp_factor_id" not in reg_cols:
        con.execute("ALTER TABLE registered ADD COLUMN totp_factor_id TEXT")
        con.commit()


# ──────────────────────── outlook 号池 ────────────────────────


def parse_lines(text: str, kind: str = "") -> list[dict]:
    """解析导入文本，委托给 mail_providers 注册表。

    kind 指定 → 用该 provider 的格式解析（推荐）
    kind 为空 → 按段数猜（段数唯一时才行，Outlook/Gmail 都是 4 段会猜不出）

    非法行抛 ImportValidationError（带行号和原因），**不再静默跳过**。
    以前这里是 `if len(parts) != 4: continue`，用户看到"导入成功"
    但号少了几个，完全没法排查。
    """
    from mail_providers import parse_import_text

    return parse_import_text(text or "", kind)


def import_parsed_accounts(rows: list[dict], default_kind: str = "outlook") -> dict:
    """将已校验解析的账号列表原子写入 outlook_accounts 并按 email 去重。"""
    now = time.time()
    inserted = updated = skipped = 0
    if not rows:
        return {"parsed": 0, "inserted": 0, "updated": 0, "skipped": 0}
    with _lock:
        con = _conn()
        try:
            for r in rows:
                row_kind = (r.get("kind") or default_kind or "outlook").strip().lower()
                email = (r.get("email") or "").strip().lower()
                if not email:
                    continue
                password = r.get("password", "") or ""
                client_id = r.get("client_id", "") or ""
                refresh = r.get("refresh_token", "") or ""
                relay = r.get("relay_url", "") or ""

                cur = con.execute(
                    "SELECT refresh_token, relay_url, kind FROM outlook_accounts WHERE email=?",
                    (email,),
                )
                existing = cur.fetchone()
                if existing is None:
                    con.execute(
                        "INSERT INTO outlook_accounts(email, password, client_id, refresh_token, "
                        "relay_url, kind, status, imported_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, 'available', ?)",
                        (email, password, client_id, refresh, relay, row_kind, now),
                    )
                    inserted += 1
                elif (
                    (existing["refresh_token"] or "") != refresh
                    or (existing["relay_url"] or "") != relay
                    or (existing["kind"] or "") != row_kind
                ):
                    con.execute(
                        "UPDATE outlook_accounts SET refresh_token=?, password=?, client_id=?, "
                        "relay_url=?, kind=?, status='available', imported_at=?, fail_reason=NULL "
                        "WHERE email=?",
                        (refresh, password, client_id, relay, row_kind, now, email),
                    )
                    updated += 1
                else:
                    skipped += 1
            con.commit()
        finally:
            con.close()
    return {"parsed": len(rows), "inserted": inserted, "updated": updated, "skipped": skipped}


def import_accounts(text: str, kind: str = "") -> dict:
    """批量入库。已存在的 email 仅在凭证变化时更新。

    解析阶段全对才写：有一行非法就整批拒绝（抛 ImportValidationError），
    不会出现"写进去一半"对不上账的情况。
    """
    rows = parse_lines(text, kind)
    return import_parsed_accounts(rows, default_kind=kind or "outlook")


def count_active_mail_available(mail_source: str = "") -> int:
    """按当前启用邮箱来源统计真正可领取的 available 数量（防止跨类型号池虚高）。"""
    src = (mail_source or get_setting("mail_source", "outlook")).strip().lower()
    try:
        from mail_providers import get_provider_class

        if not get_provider_class(src).pooled:
            return 999999
    except Exception:
        pass
    return count_accounts(status="available", kind=src)


def count_accounts(status: str = "", kind: str = "") -> int:
    con = _conn()
    sql = "SELECT COUNT(*) FROM outlook_accounts"
    where, args = [], []
    if status:
        where.append("status=?")
        args.append(status)
    if kind:
        where.append("kind=?")
        args.append(kind.strip().lower())
    if where:
        sql += " WHERE " + " AND ".join(where)
    return con.execute(sql, args).fetchone()[0]


def list_accounts(
    status: str = "", limit: int = 50, offset: int = 0, kind: str = ""
) -> list[dict]:
    con = _conn()
    sql = "SELECT * FROM outlook_accounts"
    where, args = [], []
    if status:
        where.append("status=?")
        args.append(status)
    if kind:
        where.append("kind=?")
        args.append(kind.strip().lower())
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY imported_at DESC LIMIT ? OFFSET ?"
    args += [limit, offset]
    return [dict(r) for r in con.execute(sql, args).fetchall()]


def stats_by_kind() -> dict:
    """按邮箱类型分组统计，给 WebUI 顶部展示"每种邮箱各有多少号"。"""
    con = _conn()
    cur = con.execute(
        "SELECT kind, status, COUNT(*) AS n FROM outlook_accounts GROUP BY kind, status"
    )
    out: dict[str, dict] = {}
    for r in cur.fetchall():
        k = r["kind"] or "outlook"
        slot = out.setdefault(
            k, {"available": 0, "in_use": 0, "done": 0, "failed": 0, "total": 0}
        )
        slot[r["status"]] = r["n"]
        slot["total"] += r["n"]
    return out


def get_account(email: str) -> Optional[dict]:
    con = _conn()
    cur = con.execute("SELECT * FROM outlook_accounts WHERE email=?", (email.lower(),))
    row = cur.fetchone()
    return dict(row) if row else None


def claim_account(email: str) -> Optional[dict]:
    """原子 claim 指定邮箱（available / failed -> in_use）。

    failed 也允许重试 claim：之前 OpenAI 风控误判 / 网络抖动等导致 fail 的号
    应允许用户手动重试，已 done 的号才禁止重 claim（防误覆盖凭证）。

    按 email 指定时不过滤 kind —— 用户点名要这个号，它是什么类型
    由记录自己的 kind 列说了算，调用方读 account["kind"] 即可。
    """
    email = (email or "").strip().lower()
    if not email:
        return None
    with _lock:
        con = _conn()
        cur = con.execute(
            "SELECT * FROM outlook_accounts WHERE email=? AND status IN ('available', 'failed')",
            (email,),
        )
        row = cur.fetchone()
        if not row:
            return None
        rc = con.execute(
            "UPDATE outlook_accounts SET status='in_use', claimed_at=?, fail_reason=NULL "
            "WHERE email=? AND status IN ('available', 'failed')",
            (time.time(), email),
        )
        con.commit()
        if rc.rowcount != 1:
            return None
        return dict(row)


def claim_next(kind: str = "") -> Optional[dict]:
    """原子 claim 任一 available 号。

    kind 指定 → 只从该类型里挑（"选了 gmail 就只跑 gmail 号"）
    kind 为空 → 全池子里挑最新导入的

    新号优先（ORDER BY imported_at DESC）：刚导入的号最新鲜。
    单事务领取，避免 100 worker 把 claim 打成误报空池。

    多类型混放的关键就在这里：号池里 outlook 和 gmail 并存，
    但当前配置选了哪种，就只 claim 哪种，不会串。
    """
    k = (kind or "").strip().lower()
    with _lock:
        con = _conn()
        con.execute("BEGIN IMMEDIATE")
        try:
            if k:
                cur = con.execute(
                    "SELECT * FROM outlook_accounts WHERE status='available' AND kind=? "
                    "ORDER BY imported_at DESC, rowid DESC LIMIT 1",
                    (k,),
                )
            else:
                cur = con.execute(
                    "SELECT * FROM outlook_accounts WHERE status='available' "
                    "ORDER BY imported_at DESC, rowid DESC LIMIT 1"
                )
            row = cur.fetchone()
            if not row:
                con.commit()
                return None
            rc = con.execute(
                "UPDATE outlook_accounts SET status='in_use', claimed_at=? "
                "WHERE email=? AND status='available'",
                (time.time(), row["email"]),
            )
            if rc.rowcount != 1:
                con.rollback()
                return None
            con.commit()
            return dict(row)
        except Exception:
            con.rollback()
            raise


def mark_done(email: str) -> None:
    with _lock:
        con = _conn()
        con.execute(
            "UPDATE outlook_accounts SET status='done', finished_at=?, fail_reason=NULL, "
            "attempts=0 WHERE email=?",
            (time.time(), email.lower()),
        )
        con.commit()


def bump_attempts(email: str) -> int:
    """该邮箱尝试次数 +1，返回累加后的值（行不存在时返回 0）。

    调用方用它做毒邮箱熔断：连续失败到上限就 mark_failed，
    不再 release 回池 —— 否则一个 409 死号能被无限重试（实测有号被跑 33 次）。
    """
    with _lock:
        con = _conn()
        con.execute(
            "UPDATE outlook_accounts SET attempts=COALESCE(attempts, 0) + 1 "
            "WHERE lower(email)=lower(?)",
            (email.lower(),),
        )
        con.commit()
        row = con.execute(
            "SELECT attempts FROM outlook_accounts WHERE lower(email)=lower(?)",
            (email.lower(),),
        ).fetchone()
        return int(row["attempts"] or 0) if row else 0


def mark_failed(email: str, reason: str = "") -> None:
    with _lock:
        con = _conn()
        con.execute(
            "UPDATE outlook_accounts SET status='failed', finished_at=?, fail_reason=? WHERE email=?",
            (time.time(), (reason or "")[:500], email.lower()),
        )
        con.commit()


def release_unused(email: str) -> None:
    """claim 后没真注册（异常 / 用户取消）→ 还回 available。"""
    with _lock:
        con = _conn()
        con.execute(
            "UPDATE outlook_accounts SET status='available', claimed_at=NULL "
            "WHERE email=? AND status='in_use'",
            (email.lower(),),
        )
        con.commit()


def reset_to_available(email: str) -> bool:
    """手动重置单个号：done / failed → available，清空时间戳和失败原因。

    场景：注册成功但 refresh_token 没拿到，主人想重新跑一遍这个号。
    """
    with _lock:
        con = _conn()
        rc = con.execute(
            "UPDATE outlook_accounts SET status='available', claimed_at=NULL, "
            "finished_at=NULL, fail_reason=NULL, attempts=0 "
            "WHERE lower(email)=lower(?)",
            (email,),
        )
        con.commit()
        return rc.rowcount > 0


def bulk_reset_to_available(emails: list[str]) -> int:
    """批量重置多个号。返回实际被改的行数。"""
    if not emails:
        return 0
    with _lock:
        con = _conn()
        rc = con.execute(
            f"UPDATE outlook_accounts SET status='available', claimed_at=NULL, "
            f"finished_at=NULL, fail_reason=NULL, attempts=0 "
            f"WHERE lower(email) IN ({','.join(['lower(?)'] * len(emails))})",
            emails,
        )
        con.commit()
        return rc.rowcount


def reset_failed_to_available() -> int:
    """把所有 failed 号一次性重置为 available（清掉 fail_reason）。返回受影响行数。

    场景：代理短暂抽风导致一波号被冤枉标 failed，主人想给它们一次机会。
    """
    with _lock:
        con = _conn()
        rc = con.execute(
            "UPDATE outlook_accounts SET status='available', fail_reason=NULL, "
            "finished_at=NULL, attempts=0 WHERE status='failed'"
        )
        con.commit()
        return rc.rowcount


def release_stale_in_use(stale_seconds: float = 1800) -> int:
    """把 claimed_at 超过 N 秒还在 in_use 的号释放回 available。

    场景：上次 webui 强退/进程崩溃，号卡在 in_use 永远不释放。
    stale_seconds <= 0 表示立即释放全部 in_use（仅限进程刚启动、无任何在跑 worker 时调用）。
    """
    with _lock:
        con = _conn()
        try:
            if stale_seconds <= 0:
                rc = con.execute(
                    "UPDATE outlook_accounts SET status='available', claimed_at=NULL "
                    "WHERE status='in_use'"
                )
            else:
                cutoff = time.time() - stale_seconds
                rc = con.execute(
                    "UPDATE outlook_accounts SET status='available', claimed_at=NULL "
                    "WHERE status='in_use' AND (claimed_at IS NULL OR claimed_at < ?)",
                    (cutoff,),
                )
            con.commit()
            return rc.rowcount
        finally:
            con.close()


def delete_account(email: str) -> bool:
    with _lock:
        con = _conn()
        rc = con.execute("DELETE FROM outlook_accounts WHERE email=?", (email.lower(),))
        con.commit()
        return rc.rowcount > 0


def delete_accounts_by_status(status: str) -> int:
    """按状态批量删除。status 必须是 available/in_use/done/failed 之一；
    传 'all' 删全部。返回受影响行数。"""
    valid = {"available", "in_use", "done", "failed", "all"}
    s = (status or "").strip().lower()
    if s not in valid:
        return 0
    with _lock:
        con = _conn()
        if s == "all":
            rc = con.execute("DELETE FROM outlook_accounts")
        else:
            rc = con.execute("DELETE FROM outlook_accounts WHERE status=?", (s,))
        con.commit()
        return rc.rowcount


def delete_accounts_by_emails(emails: list[str]) -> int:
    """按 email 列表批量删除。返回受影响行数。"""
    cleaned = [e.strip().lower() for e in (emails or []) if e and e.strip()]
    if not cleaned:
        return 0
    with _lock:
        con = _conn()
        placeholders = ",".join("?" * len(cleaned))
        rc = con.execute(
            f"DELETE FROM outlook_accounts WHERE email IN ({placeholders})",
            cleaned,
        )
        con.commit()
        return rc.rowcount


def stats() -> dict:
    con = _conn()
    try:
        cur = con.execute(
            "SELECT status, COUNT(*) AS n FROM outlook_accounts GROUP BY status"
        )
        out = {"available": 0, "in_use": 0, "done": 0, "failed": 0, "total": 0}
        for r in cur.fetchall():
            out[r["status"]] = r["n"]
            out["total"] += r["n"]
        return out
    finally:
        con.close()


# ──────────────────────── 注册结果存储 ────────────────────────


def save_registered(d: dict) -> None:
    """保存注册成功（或部分成功）的凭证。覆盖同邮箱旧记录。

    凭证三件套（access_token / session_token / refresh_token）单独存列；
    其余字段（如 device_id / cookie_header / id_token / 自定义元数据）打包进 extra_json。
    """
    email = (d.get("email") or "").lower()
    if not email:
        return
    password = d.get("password", "") or ""
    extra = {k: v for k, v in d.items() if k not in {
        "email", "password", "access_token", "session_token", "refresh_token",
        "id_token", "device_id", "csrf_token", "cookie_header",
        "totp_secret", "totp_factor_id",
    }}
    with _lock:
        con = _conn()
        # ⚠️ INSERT OR REPLACE 是**整行替换**，不是按字段合并 —— 没写的列会被清空。
        #    重跑同一个邮箱时这会咬人：第一轮 register_password 设了密码但 OTP 超时，
        #    save_password_early 把密码存下了；第二轮 OpenAI 已经认识这个邮箱了，
        #    走 passwordless_login 分支根本不调 register_password，
        #    这一轮的 d["password"] 是空的 —— 直接 REPLACE 就把上一轮的密码冲没了。
        #    密码是 OpenAI 侧的**持久状态**，"这一轮没设" ≠ "这个号没有密码"，
        #    所以空值不覆盖非空旧值。
        #    token 三件套正相反：每轮跑都是全新的，旧的可能已失效，照常整列覆盖。
        # totp_secret 和密码同理，甚至更严：secret【一次性下发、服务端取不回】，
        #    丢了 = 该号 2FA 永久锁死。重跑同邮箱（已绑过 2FA）时这一轮不会再绑，
        #    d 里没有 secret —— 绝不能拿空值把库里已存的 secret 冲没。
        #    与密码合成一次 SELECT，顺带把两列旧值一起兜住。
        totp_secret = (d.get("totp_secret") or "").strip()
        totp_factor_id = (d.get("totp_factor_id") or "").strip()
        if not password or not totp_secret:
            row = con.execute(
                "SELECT password, totp_secret, totp_factor_id FROM registered WHERE email=?",
                (email,),
            ).fetchone()
            if row:
                if not password and (row["password"] or "").strip():
                    password = row["password"]
                if not totp_secret and (row["totp_secret"] or "").strip():
                    totp_secret = row["totp_secret"]
                    # factor_id 跟着 secret 走：本轮没绑就沿用旧的
                    totp_factor_id = totp_factor_id or (row["totp_factor_id"] or "")
        con.execute(
            "INSERT OR REPLACE INTO registered "
            "(email, password, access_token, session_token, refresh_token, "
            "id_token, device_id, csrf_token, cookie_header, "
            "totp_secret, totp_factor_id, extra_json, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                email,
                password,
                d.get("access_token", ""),
                d.get("session_token", ""),
                d.get("refresh_token", ""),
                d.get("id_token", ""),
                d.get("device_id", ""),
                d.get("csrf_token", ""),
                d.get("cookie_header", ""),
                totp_secret,
                totp_factor_id,
                json.dumps(extra, ensure_ascii=False) if extra else None,
                time.time(),
            ),
        )
        con.commit()


def save_password_early(email: str, password: str) -> None:
    """密码一在 OpenAI 侧生效就落盘，不等整个注册流程跑完。

    由 AuthFlow 的 on_password 回调触发（register_password 里 POST 200 之后）。
    此刻账号+密码在 OpenAI 那边已经建好，但本地还要过发码/验证/建账户三关，
    挂在任何一关都走不到 save_registered ——
    密码只活在内存里，进程一退号就成了谁也登不进去的孤儿。

    只写 email + password；token 三件套留空，等流程跑通后 save_registered
    用同一个 email 主键覆盖同一行补上。extra_json 打 pending 标记，
    方便一眼认出"有密码没凭证"的半成品行（跑通后会被 save_registered 清掉）。

    ⚠️ 行已存在时**只 UPDATE password**，绝不动已有的 token：
       重跑一个之前跑通过的邮箱时，不能把人家的凭证清空。
    """
    email = (email or "").strip().lower()
    password = (password or "").strip()
    if not email or not password:
        return
    with _lock:
        con = _conn()
        con.execute(
            "INSERT INTO registered "
            "(email, password, access_token, session_token, refresh_token, "
            "id_token, device_id, csrf_token, cookie_header, extra_json, created_at) "
            "VALUES (?, ?, '', '', '', '', '', '', '', ?, ?) "
            "ON CONFLICT(email) DO UPDATE SET password=excluded.password",
            (
                email,
                password,
                json.dumps({"pending": True}, ensure_ascii=False),
                time.time(),
            ),
        )
        con.commit()


def save_totp_early(email: str, secret: str, factor_id: str = "") -> None:
    """2FA secret 一从 enroll 响应拿到就落盘，不等整个注册流程跑完。

    由 registrar 的 _bind_2fa_hook 触发（钩子在「拿到 session」和「Codex 授权 /
    绑手机号接码」之间调 bind_totp_2fa_inline，成功即拿到 secret）。

    ⚠️ 早落盘的理由和 save_password_early 一模一样、甚至更急：
       secret 绑成之后，流程还要走 Codex 授权 + add-phone 接码（可能好几分钟），
       这段时间 secret 只活在 registrar 内存的 _tfa_box 里。接码太久用户一关进程，
       secret 就永久蒸发 —— 而它【一次性下发、服务端取不回】，丢了该号 2FA 锁死。
       所以一拿到手就先写库，后面接码怎么中断都不怕。

    只写 totp 两列；token / 密码留给后续 save_registered 用同一 email 主键补齐。
    ⚠️ 行已存在时**只 UPDATE totp 两列**，绝不动已有的密码 / token
       —— 重跑老号时不能把人家已存的凭证清空。
    """
    email = (email or "").strip().lower()
    secret = (secret or "").strip()
    if not email or not secret:
        return
    factor_id = (factor_id or "").strip()
    with _lock:
        con = _conn()
        con.execute(
            "INSERT INTO registered "
            "(email, password, access_token, session_token, refresh_token, "
            "id_token, device_id, csrf_token, cookie_header, "
            "totp_secret, totp_factor_id, extra_json, created_at) "
            "VALUES (?, '', '', '', '', '', '', '', '', ?, ?, ?, ?) "
            "ON CONFLICT(email) DO UPDATE SET "
            "totp_secret=excluded.totp_secret, "
            "totp_factor_id=excluded.totp_factor_id",
            (
                email,
                secret,
                factor_id,
                json.dumps({"pending": True}, ensure_ascii=False),
                time.time(),
            ),
        )
        con.commit()


def normalize_totp_secret(raw: str) -> str:
    """把用户手填的 TOTP secret 规范化成可用的 base32，非法值抛 ValueError。

    登录侧（auth_flow._totp_now）拿到 secret 直接 b32decode，**不做任何校验** ——
    脏值存进去要等到真登录时才炸，那时只看到一句 base32 解码异常，
    根本看不出是手填填错了。所以校验必须挡在写库这一关。

    接受的输入：
      - 裸 base32:  JBSWY3DPEHPK3PXP / jbswy3dp ehpk 3pxp / JBSW-Y3DP-EHPK
      - otpauth URI: otpauth://totp/ChatGPT:a@b.com?secret=JBSWY3DP&issuer=...
        （从手机 App 导出/二维码解码出来的就是这个格式，直接粘进来很常见）
    """
    s = (raw or "").strip()
    if not s:
        return ""
    # otpauth:// URI 抽 secret 参数
    if s.lower().startswith("otpauth://"):
        try:
            from urllib.parse import urlparse, parse_qs
            qs = parse_qs(urlparse(s).query)
            s = (qs.get("secret") or [""])[0]
        except Exception:
            raise ValueError("otpauth 链接解析失败，请直接填 secret")
        if not s:
            raise ValueError("otpauth 链接里没有 secret 参数")
    # 去掉分隔符（手机 App 展示时常带空格/连字符）并统一大写
    s = s.replace(" ", "").replace("-", "").replace("_", "").upper()
    # base32 只有 A-Z 和 2-7，先挡掉明显非法字符再解码，报错更好懂
    if not s or any(c not in "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567=" for c in s):
        raise ValueError("TOTP secret 含非法字符（base32 只允许 A-Z 和 2-7）")
    try:
        # 补 padding 后试解，解得开才算合法。auth_flow 那边也是这么补的。
        decoded = base64.b32decode(s + "=" * (-len(s) % 8))
    except Exception:
        raise ValueError("TOTP secret 不是合法的 base32")
    if len(decoded) < 10:
        raise ValueError(f"TOTP secret 太短（解出 {len(decoded)} 字节，通常应为 20 字节）")
    return s


def update_registered_manual(email: str, password: Optional[str] = None,
                             totp_secret: Optional[str] = None) -> bool:
    """手动修正某个已注册账号的密码 / TOTP secret。

    ⚠️ 只改**本地库**，不会同步到 OpenAI —— 这里改密码不等于改了账号密码。
       用途是把外部已知的凭证补进来，或修正记录错误。

    传 None = 该字段不动（不是清空）。用 None 而不是空串做"不修改"的标记，
    是为了留出"主人真想清空某字段"的余地（传空串即清空）。

    totp_secret 会先过 normalize_totp_secret 校验，非法直接抛 ValueError；
    宁可这里报错，也不能让脏值躺进库里等登录时才炸。

    返回 False 表示该邮箱不存在（不会凭空插入新行 —— 手填是"修正已有记录"，
    真要新增外部账号是另一件事，走单独的导入功能）。
    """
    email = (email or "").strip().lower()
    if not email:
        return False
    sets, vals = [], []
    if password is not None:
        sets.append("password=?")
        vals.append(password)
    if totp_secret is not None:
        # 空串 = 主人主动清空；非空则必须过校验
        sets.append("totp_secret=?")
        vals.append(normalize_totp_secret(totp_secret) if totp_secret.strip() else "")
    if not sets:
        return False
    with _lock:
        con = _conn()
        row = con.execute("SELECT email FROM registered WHERE email=?", (email,)).fetchone()
        if not row:
            return False
        vals.append(email)
        con.execute(f"UPDATE registered SET {', '.join(sets)} WHERE email=?", vals)
        con.commit()
        return True


def update_plus_check(email: str, plus_info: dict) -> None:
    """把 Plus 检查结果写入 extra_json.plus_check。"""
    email = email.lower()
    con = _conn()
    cur = con.execute("SELECT extra_json FROM registered WHERE email=?", (email,))
    row = cur.fetchone()
    if not row:
        return
    extra = {}
    if row["extra_json"]:
        try:
            extra = json.loads(row["extra_json"])
        except Exception:
            extra = {}
    extra["plus_check"] = plus_info
    with _lock:
        con.execute(
            "UPDATE registered SET extra_json=? WHERE email=?",
            (json.dumps(extra, ensure_ascii=False), email),
        )
        con.commit()


def _registered_where(filt: str) -> str:
    if filt == "has_rt":
        return "WHERE length(refresh_token) > 0"
    if filt == "no_rt":
        return "WHERE coalesce(length(refresh_token),0) = 0"
    if filt == "unchecked":
        return "WHERE (extra_json IS NULL OR extra_json NOT LIKE '%\"plus_check\"%')"
    if filt == "free":
        return "WHERE extra_json LIKE '%\"free\"%'"
    if filt == "plus":
        return "WHERE (extra_json LIKE '%\"plus_eligible\"%' OR extra_json LIKE '%\"plus_active\"%')"
    if filt == "banned":
        return "WHERE extra_json LIKE '%\"banned\"%'"
    if filt == "token_invalid":
        # token_invalid 从 2026-08-10 起会写库，得能筛出来，否则等于埋了：
        # 它既不在 unchecked 里（已有结论），又不在 free/plus/banned 里。
        return "WHERE extra_json LIKE '%\"token_invalid\"%'"
    return ""


def count_registered(filter_rt: str = "all") -> int:
    con = _conn()
    cur = con.execute(f"SELECT COUNT(*) FROM registered {_registered_where(filter_rt)}")
    return cur.fetchone()[0]


def list_registered(limit: int = 20, offset: int = 0, filter_rt: str = "all") -> list[dict]:
    con = _conn()
    where = _registered_where(filter_rt)
    cur = con.execute(
        f"SELECT email, password, totp_secret, "
        f"length(access_token) AS at_len, length(session_token) AS st_len, "
        f"length(refresh_token) AS rt_len, extra_json, created_at FROM registered "
        f"{where} ORDER BY created_at DESC LIMIT ? OFFSET ?",
        (limit, offset),
    )
    rows = []
    for r in cur.fetchall():
        d = dict(r)
        plus = None
        if d.get("extra_json"):
            try:
                extra = json.loads(d["extra_json"])
                plus = extra.get("plus_check")
            except Exception:
                pass
        d["plus_check"] = plus
        d.pop("extra_json", None)
        rows.append(d)
    return rows


def list_registered_full(limit: int = 5000) -> list[dict]:
    """返回完整凭证（用于批量导出）。每行同 get_registered 的格式，外加 relay_url。

    ⚠️ relay_url（中转取件链接）**不在 registered 表里**，它跟着号池那一行走
       （outlook_accounts.relay_url，icloud_relay 这类号一号一条 token）。
       导出格式「邮箱----密码----2FA----取件url」要用它，所以这里 LEFT JOIN 带出来。
       用 JOIN 而不是给 registered 加列的原因：不用迁移、**已经注册完的老号也能导**
       （只要号池那行还在）；号池行被删掉就是空串，照约定留空、分隔符保留。
    """
    con = _conn()
    cur = con.execute(
        "SELECT r.*, a.relay_url AS relay_url "
        "FROM registered r LEFT JOIN outlook_accounts a ON a.email = r.email "
        "ORDER BY r.created_at DESC LIMIT ?",
        (limit,),
    )
    out = []
    for row in cur.fetchall():
        d = dict(row)
        if d.get("extra_json"):
            try:
                d["extra"] = json.loads(d["extra_json"])
            except Exception:
                d["extra"] = {}
        d.pop("extra_json", None)
        out.append(d)
    return out


def list_registered_by_emails(emails: list[str]) -> list[dict]:
    """按 email 列表返回完整凭证（批量导出勾选的号用）。

    - 行序 = created_at 倒序，和「注册结果」表格里看到的一致，方便核对。
    - 查不到的 email 直接不出现（号已被删掉的情况），不报错。
    - SQLite 单条语句变量数有上限（默认 999），所以分批查。
    - relay_url 从号池表 LEFT JOIN 带出（原因见 list_registered_full）。
    """
    cleaned = [e.strip().lower() for e in (emails or []) if e and e.strip()]
    if not cleaned:
        return []

    con = _conn()
    out = []
    CHUNK = 500
    for i in range(0, len(cleaned), CHUNK):
        part = cleaned[i:i + CHUNK]
        placeholders = ",".join("?" * len(part))
        cur = con.execute(
            f"SELECT r.*, a.relay_url AS relay_url "
            f"FROM registered r LEFT JOIN outlook_accounts a ON a.email = r.email "
            f"WHERE r.email IN ({placeholders})",
            part,
        )
        for row in cur.fetchall():
            d = dict(row)
            if d.get("extra_json"):
                try:
                    d["extra"] = json.loads(d["extra_json"])
                except Exception:
                    d["extra"] = {}
            d.pop("extra_json", None)
            out.append(d)

    out.sort(key=lambda d: d.get("created_at") or 0, reverse=True)
    return out


def get_registered(email: str) -> Optional[dict]:
    con = _conn()
    cur = con.execute("SELECT * FROM registered WHERE email=?", (email.lower(),))
    row = cur.fetchone()
    if not row:
        return None
    out = dict(row)
    if out.get("extra_json"):
        try:
            out["extra"] = json.loads(out["extra_json"])
        except Exception:
            out["extra"] = {}
    out.pop("extra_json", None)
    return out


def delete_registered(email: str) -> bool:
    with _lock:
        con = _conn()
        rc = con.execute("DELETE FROM registered WHERE email=?", (email.lower(),))
        con.commit()
        return rc.rowcount > 0


def delete_registered_by_emails(emails: list[str]) -> int:
    cleaned = [e.strip().lower() for e in (emails or []) if e and e.strip()]
    if not cleaned:
        return 0
    with _lock:
        con = _conn()
        placeholders = ",".join("?" * len(cleaned))
        rc = con.execute(
            f"DELETE FROM registered WHERE email IN ({placeholders})",
            cleaned,
        )
        con.commit()
        return rc.rowcount


def delete_all_registered() -> int:
    with _lock:
        con = _conn()
        rc = con.execute("DELETE FROM registered")
        con.commit()
        return rc.rowcount


# ──────────────────────── 运行记录 ────────────────────────


def create_run(run_id: str, email: str, log_path: str) -> None:
    with _lock:
        con = _conn()
        con.execute(
            "INSERT INTO runs(run_id, email, status, started_at, log_path) "
            "VALUES (?, ?, 'running', ?, ?)",
            (run_id, email.lower(), time.time(), log_path),
        )
        con.commit()


def finish_run(run_id: str, status: str, error: str = "", category: str = "") -> None:
    with _lock:
        con = _conn()
        con.execute(
            "UPDATE runs SET status=?, finished_at=?, error=?, error_category=? WHERE run_id=?",
            (status, time.time(), (error or "")[:500], category or None, run_id),
        )
        con.commit()


def fail_stale_running_runs(reason: str = "进程重启中断") -> int:
    """进程刚启动时把上次崩溃遗留的 status='running' 记录收口为 failed，避免 Runs 表残留僵尸行。"""
    with _lock:
        con = _conn()
        try:
            rc = con.execute(
                "UPDATE runs SET status='failed', finished_at=?, error=?, error_category='network' "
                "WHERE status='running'",
                (time.time(), (reason or "进程重启中断")[:500]),
            )
            con.commit()
            return rc.rowcount
        finally:
            con.close()


def list_runs(limit: int = 50) -> list[dict]:
    con = _conn()
    cur = con.execute(
        "SELECT * FROM runs ORDER BY started_at DESC LIMIT ?", (limit,),
    )
    return [dict(r) for r in cur.fetchall()]


# ──────────────────────── settings (KV) ────────────────────────


def get_setting(key: str, default: str = "") -> str:
    con = _conn()
    try:
        cur = con.execute("SELECT value FROM settings WHERE key=?", (key,))
        row = cur.fetchone()
        return row["value"] if row else default
    finally:
        con.close()


def set_setting(key: str, value) -> None:
    with _lock:
        con = _conn()
        try:
            con.execute(
                "INSERT INTO settings(key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(value)),
            )
            con.commit()
        finally:
            con.close()


# ──────────────────────── 邮箱来源配置 ────────────────────────


def get_mail_config() -> dict:
    """返回邮箱来源配置（密码类字段隐藏明文）。

    provider 声明的配置项自动带出来 —— 加新邮箱时这里不用改，
    新 provider 的 config_fields 会自动出现在返回值里。
    """
    from mail_providers import list_providers

    out = {"mail_source": get_setting("mail_source", "outlook")}
    for p in list_providers():
        for f in p["config_fields"]:
            key = f["key"]
            if f.get("type") == "password":
                out[key] = "***" if get_setting(key) else ""
            else:
                out[key] = get_setting(key, "")
    return out


def save_mail_config(data: dict) -> None:
    """保存邮箱配置。password 类字段传 '***' 表示不修改。

    mail_source 校验改成查 mail_providers 注册表：
        以前是写死的白名单 ("outlook", "cf_temp")，选了别的会被
        **静默改回 outlook** —— 用户看到的是"保存成功但选择没生效"。
        现在未知来源直接抛错，问题当场暴露。
    """
    from mail_providers import get_provider_class, list_providers

    if "mail_source" in data:
        src = str(data["mail_source"]).strip().lower()
        get_provider_class(src)  # 未注册的 kind 会抛 MailProviderError
        set_setting("mail_source", src)

    # 按 provider 声明的字段保存，加新邮箱时这里零改动
    for p in list_providers():
        for f in p["config_fields"]:
            key = f["key"]
            if key not in data:
                continue
            val = data[key]
            if f.get("type") == "password":
                if not val or val == "***":
                    continue  # 没填 / 是掩码 → 保持原值
            set_setting(key, str(val).strip())


def get_secret_setting(key: str) -> str:
    """内部用：拿密码类配置的明文。"""
    return get_setting(key, "")


def get_mail_settings() -> dict:
    """内部用：给 create_mail_provider 的 settings（含明文密钥）。

    跟 get_mail_config 的区别：这个不打码，只在服务端构造 provider 时用，
    绝不能直接返回给前端。
    """
    from mail_providers import list_providers

    out = {"mail_source": get_setting("mail_source", "outlook")}
    for p in list_providers():
        for f in p["config_fields"]:
            out[f["key"]] = get_setting(f["key"], "")
    return out


def get_cf_admin_token() -> str:
    """内部用：拿明文 admin_token。"""
    return get_setting("cf_admin_token", "")


# ──────────────────────── SMS 接码配置 ────────────────────────


def get_sms_config() -> dict:
    """返回 SMS 接码配置（api_key 隐藏明文）。

    sms_enabled:        '0'/'1' 是否启用接码（命中 add-phone 时才会用）
    sms_provider:       smsbower
    sms_country:        国家代码或 ID（推荐 '52' = Thailand，OpenAI 走 SMS 的唯一稳定国家）
    sms_service:        服务代码（OpenAI = 'dr'）
    sms_max_price:      号码最高单价（SmsBower / SmsBower 用，单位平台货币；空 / -1 = 不限）
    sms_reuse_phone:    '0'/'1' 同号复用（SmsBower / SmsBower 支持，省钱）
    sms_phone_success_max: 同号最多复用几次（默认 3）
    sms_auto_country:   '0'/'1' 自动选最优国家（按价格 + 库存）
    sms_auto_min_stock: 自动选国家最低库存（默认 20）
    sms_auto_max_price: 自动选国家最高单价（默认 0 = 不限）
    """
    return {
        "sms_enabled":             get_setting("sms_enabled", "0"),
        "sms_provider":            get_setting("sms_provider", "smsbower"),
        "sms_api_key":             "***" if get_setting("sms_api_key") else "",
        "sms_country":             get_setting("sms_country", "52"),
        "sms_service":             get_setting("sms_service", "dr"),
        "sms_max_price":           get_setting("sms_max_price", ""),
        "sms_fixed_price":         get_setting("sms_fixed_price", ""),
        "sms_reuse_phone":         get_setting("sms_reuse_phone", "0"),
        "sms_phone_success_max":   get_setting("sms_phone_success_max", "3"),
        "sms_auto_country":        get_setting("sms_auto_country", "0"),
        "sms_strict_whitelist":    get_setting("sms_strict_whitelist", "0"),
        "sms_allowed_countries":   get_setting("sms_allowed_countries", ""),
        "sms_auto_min_stock":      get_setting("sms_auto_min_stock", "20"),
        "sms_auto_max_price":      get_setting("sms_auto_max_price", ""),
        "sms_max_phone_attempts":  get_setting("sms_max_phone_attempts", ""),
        "sms_per_phone_timeout":   get_setting("sms_per_phone_timeout", "80"),
    }


def save_sms_config(data: dict) -> None:
    """保存 SMS 配置。sms_api_key 传 '***' 表示不修改。"""
    # 校验 provider
    valid_providers = {"smsbower", "herosms"}
    if "sms_provider" in data:
        p = str(data["sms_provider"]).strip().lower()
        if p not in valid_providers:
            p = "smsbower"
        set_setting("sms_provider", p)
    # 字符串字段直接落
    for key in (
        "sms_country", "sms_service", "sms_max_price", "sms_fixed_price",
        "sms_phone_success_max", "sms_auto_min_stock", "sms_auto_max_price",
        "sms_max_phone_attempts", "sms_per_phone_timeout",
        "sms_allowed_countries",
    ):
        if key in data:
            set_setting(key, str(data[key]).strip())
    # 布尔字段（前端传 '0'/'1' 或 bool）
    for key in ("sms_enabled", "sms_reuse_phone", "sms_auto_country", "sms_strict_whitelist"):
        if key in data:
            v = data[key]
            if isinstance(v, bool):
                set_setting(key, "1" if v else "0")
            else:
                s = str(v).strip().lower()
                set_setting(key, "1" if s in ("1", "true", "yes", "on") else "0")
    # API key（'***' 不修改）
    if data.get("sms_api_key") and data["sms_api_key"] != "***":
        set_setting("sms_api_key", str(data["sms_api_key"]).strip())


def get_sms_internal_config() -> dict:
    """内部用：拿明文 sms_api_key,供 sms_provider 实例化使用。"""
    return {
        "sms_enabled":             get_setting("sms_enabled", "0") in ("1", "true"),
        "sms_provider":            get_setting("sms_provider", "smsbower"),
        "sms_api_key":             get_setting("sms_api_key", ""),
        "sms_country":             get_setting("sms_country", "52"),
        "sms_service":             get_setting("sms_service", "dr"),
        "sms_max_price":           get_setting("sms_max_price", ""),
        "sms_fixed_price":         get_setting("sms_fixed_price", ""),
        "sms_reuse_phone":         get_setting("sms_reuse_phone", "0") in ("1", "true"),
        "sms_phone_success_max":   get_setting("sms_phone_success_max", "3"),
        "sms_auto_country":        get_setting("sms_auto_country", "0") in ("1", "true"),
        "sms_strict_whitelist":    get_setting("sms_strict_whitelist", "0") in ("1", "true"),
        "sms_allowed_countries":   get_setting("sms_allowed_countries", ""),
        "sms_auto_min_stock":      get_setting("sms_auto_min_stock", "20"),
        "sms_auto_max_price":      get_setting("sms_auto_max_price", ""),
        "sms_max_phone_attempts":  get_setting("sms_max_phone_attempts", ""),
        "sms_per_phone_timeout":   get_setting("sms_per_phone_timeout", "80"),
    }


# ──────────────────────── 自动导出配置 (CPA / SUB2API / ChatGPT2API) ────────────────────────


def get_export_config() -> dict:
    """返回导出配置（敏感字段做明文/'***' 占位）。

    给前端展示用：
      cpa_mgmt_key / sub2api_api_key / chatgpt2api_admin_key 已设置时返回 '***'，未设置返回 ''。
      保存时传 '***' 代表不修改。
    """
    return {
        # CPA
        "cpa_enabled":     get_setting("export_cpa_enabled", "0"),
        "cpa_url":         get_setting("export_cpa_url", ""),
        "cpa_mgmt_key":    "***" if get_setting("export_cpa_mgmt_key") else "",
        "cpa_timeout":     get_setting("export_cpa_timeout", "30"),
        # SUB2API
        "sub2api_enabled":    get_setting("export_sub2api_enabled", "0"),
        "sub2api_url":        get_setting("export_sub2api_url", ""),
        "sub2api_api_key":    "***" if get_setting("export_sub2api_api_key") else "",
        "sub2api_group_ids":  get_setting("export_sub2api_group_ids", "2"),
        "sub2api_timeout":    get_setting("export_sub2api_timeout", "30"),
        # ChatGPT2API
        "chatgpt2api_enabled": get_setting("export_chatgpt2api_enabled", "0"),
        "chatgpt2api_url": get_setting("export_chatgpt2api_url", ""),
        "chatgpt2api_admin_key": "***" if get_setting("export_chatgpt2api_admin_key") else "",
        "chatgpt2api_target_group_id": get_setting("export_chatgpt2api_target_group_id", ""),
        "chatgpt2api_sync_after_import": get_setting("export_chatgpt2api_sync_after_import", "1"),
        "chatgpt2api_timeout": get_setting("export_chatgpt2api_timeout", "60"),
    }


def save_export_config(data: dict) -> None:
    """保存导出配置。密文字段传 '***' 表示不修改。"""
    # 布尔开关
    for key_in, key_out in (
        ("cpa_enabled",     "export_cpa_enabled"),
        ("sub2api_enabled", "export_sub2api_enabled"),
        ("chatgpt2api_enabled", "export_chatgpt2api_enabled"),
    ):
        if key_in in data:
            v = data[key_in]
            if isinstance(v, bool):
                set_setting(key_out, "1" if v else "0")
            else:
                s = str(v).strip().lower()
                set_setting(key_out, "1" if s in ("1", "true", "yes", "on") else "0")
    # 字符串字段（明文）
    for key_in, key_out in (
        ("cpa_url",            "export_cpa_url"),
        ("cpa_timeout",        "export_cpa_timeout"),
        ("sub2api_url",        "export_sub2api_url"),
        ("sub2api_group_ids",  "export_sub2api_group_ids"),
        ("sub2api_timeout",    "export_sub2api_timeout"),
        ("chatgpt2api_url", "export_chatgpt2api_url"),
        ("chatgpt2api_target_group_id", "export_chatgpt2api_target_group_id"),
        ("chatgpt2api_sync_after_import", "export_chatgpt2api_sync_after_import"),
        ("chatgpt2api_timeout", "export_chatgpt2api_timeout"),
    ):
        if key_in in data:
            set_setting(key_out, str(data[key_in] or "").strip())
    # 密文字段（'***' 不修改）
    if data.get("cpa_mgmt_key") and data["cpa_mgmt_key"] != "***":
        set_setting("export_cpa_mgmt_key", str(data["cpa_mgmt_key"]).strip())
    if data.get("sub2api_api_key") and data["sub2api_api_key"] != "***":
        set_setting("export_sub2api_api_key", str(data["sub2api_api_key"]).strip())
    if data.get("chatgpt2api_admin_key") and data["chatgpt2api_admin_key"] != "***":
        set_setting("export_chatgpt2api_admin_key", str(data["chatgpt2api_admin_key"]).strip())


def get_export_internal_config() -> dict:
    """内部用：拿明文密钥 + 解析后的 enabled 布尔。供 registrar / app.test 调用。

    返回两个子配置 dict，可分别传给 exporter.export_to_cpa / export_to_sub2api。
    """
    cpa = {
        "enabled":      get_setting("export_cpa_enabled", "0") in ("1", "true"),
        "cpa_url":      get_setting("export_cpa_url", ""),
        "cpa_mgmt_key": get_setting("export_cpa_mgmt_key", ""),
        "cpa_timeout":  get_setting("export_cpa_timeout", "30"),
    }
    sub2api = {
        "enabled":            get_setting("export_sub2api_enabled", "0") in ("1", "true"),
        "sub2api_url":        get_setting("export_sub2api_url", ""),
        "sub2api_api_key":    get_setting("export_sub2api_api_key", ""),
        "sub2api_group_ids":  get_setting("export_sub2api_group_ids", "2"),
        "sub2api_timeout":    get_setting("export_sub2api_timeout", "30"),
    }
    chatgpt2api = {
        "enabled": get_setting("export_chatgpt2api_enabled", "0") in ("1", "true"),
        "chatgpt2api_url": get_setting("export_chatgpt2api_url", ""),
        "chatgpt2api_admin_key": get_setting("export_chatgpt2api_admin_key", ""),
        "chatgpt2api_target_group_id": get_setting("export_chatgpt2api_target_group_id", ""),
        "chatgpt2api_sync_after_import": get_setting("export_chatgpt2api_sync_after_import", "1"),
        "chatgpt2api_timeout": get_setting("export_chatgpt2api_timeout", "60"),
    }
    return {"cpa": cpa, "sub2api": sub2api, "chatgpt2api": chatgpt2api}


# ──────────────────────── 推送目标（push_targets） ────────────────────────

PUSH_TARGET_TYPES = ("cpa", "sub2api", "chatgpt2api", "chat2api_go")
PUSH_TARGET_TYPE_LABELS = {
    "cpa": "CPA",
    "sub2api": "SUB2API",
    "chatgpt2api": "ChatGPT2API(Python)",
    "chat2api_go": "chat2api-Go",
}
_MIGRATION_KEY = "push_targets_migrated_v2"


def _target_row(row: sqlite3.Row) -> dict:
    item = dict(row)
    item["weight"] = int(item.get("weight") or 1)
    item["enabled"] = bool(item.get("enabled"))
    item["timeout"] = int(item.get("timeout") or 15)
    item["fail_count"] = int(item.get("fail_count") or 0)
    return item


def list_push_targets(*, include_disabled: bool = True) -> list[dict]:
    con = _conn()
    try:
        sql = "SELECT * FROM push_targets"
        if not include_disabled:
            sql += " WHERE enabled = 1"
        sql += " ORDER BY id"
        return [_target_row(r) for r in con.execute(sql).fetchall()]
    finally:
        con.close()


def get_push_target(target_id: int) -> Optional[dict]:
    con = _conn()
    try:
        row = con.execute("SELECT * FROM push_targets WHERE id=?", (int(target_id),)).fetchone()
        return _target_row(row) if row else None
    finally:
        con.close()


def create_push_target(data: dict) -> int:
    now = time.time()
    kind = str(data.get("type") or "").strip()
    if kind not in PUSH_TARGET_TYPES:
        raise ValueError(f"unsupported target type: {kind}")
    con = _conn()
    try:
        with _lock:
            cur = con.execute(
                "INSERT INTO push_targets"
                "(name, type, url, credential, group_id, weight, enabled, timeout,"
                " fail_count, last_error, created_at, updated_at)"
                " VALUES (?,?,?,?,?,?,?,?,0,NULL,?,?)",
                (
                    str(data.get("name") or kind).strip() or kind,
                    kind,
                    str(data.get("url") or "").strip(),
                    str(data.get("credential") or "").strip(),
                    str(data.get("group_id") or "").strip(),
                    max(1, int(data.get("weight") or 1)),
                    1 if data.get("enabled", True) else 0,
                    max(1, int(data.get("timeout") or 15)),
                    now,
                    now,
                ),
            )
            con.commit()
            return int(cur.lastrowid)
    finally:
        con.close()


def update_push_target(target_id: int, data: dict) -> bool:
    fields: list[str] = []
    params: list = []
    for key, coerce in (
        ("name", lambda v: str(v or "").strip()),
        ("type", lambda v: str(v or "").strip()),
        ("url", lambda v: str(v or "").strip()),
        ("credential", lambda v: str(v or "").strip()),
        ("group_id", lambda v: str(v or "").strip()),
        ("weight", lambda v: max(1, int(v or 1))),
        ("enabled", lambda v: 1 if v else 0),
        ("timeout", lambda v: max(1, int(v or 15))),
    ):
        if key not in data:
            continue
        value = coerce(data[key])
        if key == "type" and value not in PUSH_TARGET_TYPES:
            raise ValueError(f"unsupported target type: {value}")
        # 密文字段传 '***' 表示「不修改」，与既有导出配置的约定一致
        if key == "credential" and value == "***":
            continue
        fields.append(f"{key}=?")
        params.append(value)
    if not fields:
        return False
    fields.append("updated_at=?")
    params.append(time.time())
    params.append(int(target_id))
    con = _conn()
    try:
        with _lock:
            cur = con.execute(
                f"UPDATE push_targets SET {', '.join(fields)} WHERE id=?", params
            )
            con.commit()
            return cur.rowcount > 0
    finally:
        con.close()


def delete_push_target(target_id: int) -> bool:
    con = _conn()
    try:
        with _lock:
            cur = con.execute("DELETE FROM push_targets WHERE id=?", (int(target_id),))
            con.commit()
            return cur.rowcount > 0
    finally:
        con.close()


def record_push_result(target_id: int, ok: bool, message: str = "") -> None:
    """记录一次推送结果。失败累加 fail_count，便于前端看出哪个目标在坏。"""
    con = _conn()
    try:
        with _lock:
            if ok:
                con.execute(
                    "UPDATE push_targets SET fail_count=0, last_error=NULL, updated_at=? WHERE id=?",
                    (time.time(), int(target_id)),
                )
            else:
                con.execute(
                    "UPDATE push_targets SET fail_count=fail_count+1, last_error=?, updated_at=? WHERE id=?",
                    (str(message or "")[:500], time.time(), int(target_id)),
                )
            con.commit()
    finally:
        con.close()


def pick_push_target() -> Optional[dict]:
    """按权重随机挑一个启用中的目标。

    权重是「相对比例」而不是绝对配额：全为 1 即 1:1，配 3:1 即 75%/25%。
    用整数权重逐个累加后取随机点，避免浮点误差。
    """
    targets = [t for t in list_push_targets(include_disabled=False) if t["weight"] > 0]
    if not targets:
        return None
    total = sum(t["weight"] for t in targets)
    point = random.uniform(0, total)
    cursor = 0.0
    for target in targets:
        cursor += target["weight"]
        if point <= cursor:
            return target
    return targets[-1]


def mark_registered_push(email: str, payload: dict) -> None:
    """把推送结果写进 registered.extra_json.push（不改表结构）。"""
    con = _conn()
    try:
        with _lock:
            row = con.execute("SELECT extra_json FROM registered WHERE email=?", (email,)).fetchone()
            if not row:
                return
            try:
                extra = json.loads(row["extra_json"] or "{}")
                if not isinstance(extra, dict):
                    extra = {}
            except (TypeError, ValueError):
                extra = {}
            extra["push"] = payload
            con.execute(
                "UPDATE registered SET extra_json=? WHERE email=?",
                (json.dumps(extra, ensure_ascii=False), email),
            )
            con.commit()
    finally:
        con.close()


def list_registered_push_pending(
    limit: int = 50,
    *,
    min_created_at: float = 0.0,
    require_access_token: bool = True,
) -> list[dict]:
    """列出推送失败或从未推送过的已注册账号。

    require_access_token=True（默认）会跳过 save_password_early 留下的无凭证半成品行。
    min_created_at > 0 时仅捞取该时间戳之后的记录，避免误翻几周前的历史旧号。
    """
    con = _conn()
    try:
        where: list[str] = []
        args: list = []
        if require_access_token:
            where.append("length(coalesce(access_token, '')) > 0")
        if min_created_at > 0:
            where.append("created_at >= ?")
            args.append(float(min_created_at))
        where_sql = ("WHERE " + " AND ".join(where)) if where else ""
        args.append(max(1, int(limit)) * 5)
        rows = con.execute(
            f"SELECT * FROM registered {where_sql} ORDER BY created_at DESC LIMIT ?",
            args,
        ).fetchall()
    finally:
        con.close()
    pending: list[dict] = []
    for row in rows:
        item = dict(row)
        try:
            extra = json.loads(item.get("extra_json") or "{}")
        except (TypeError, ValueError):
            extra = {}
        if isinstance(extra, dict) and extra.get("pending") and not (item.get("access_token") or "").strip():
            continue
        push = extra.get("push") if isinstance(extra, dict) else None
        if isinstance(push, dict) and push.get("ok"):
            continue
        pending.append(item)
        if len(pending) >= limit:
            break
    return pending


def count_recent_push_results(since_ts: float) -> dict[str, int]:
    """统计 since_ts 以来带有效凭证的注册账号推送结果分布。"""
    con = _conn()
    try:
        rows = con.execute(
            "SELECT extra_json FROM registered "
            "WHERE created_at >= ? AND length(coalesce(access_token, '')) > 0",
            (float(since_ts),),
        ).fetchall()
    finally:
        con.close()
    pushed_ok = 0
    pushed_fail = 0
    unpushed = 0
    for row in rows:
        try:
            extra = json.loads(row["extra_json"] or "{}")
        except (TypeError, ValueError):
            extra = {}
        push = extra.get("push") if isinstance(extra, dict) else None
        if not isinstance(push, dict) or "ok" not in push:
            unpushed += 1
        elif push.get("ok"):
            pushed_ok += 1
        else:
            pushed_fail += 1
    return {
        "total": len(rows),
        "pushed_ok": pushed_ok,
        "pushed_fail": pushed_fail,
        "unpushed": unpushed,
    }


def migrate_legacy_export_targets() -> int:
    """把旧的三个固定槽位一次性转成 push_targets 记录。

    旧键保留不删：回滚到旧版本时仍能读到原配置。迁移只跑一次，
    靠 settings 里的 push_targets_migrated_v2 标记。
    """
    if get_setting(_MIGRATION_KEY, "") == "1":
        return 0
    created = 0
    legacy = (
        ("cpa", "CPA(迁移)", "export_cpa_enabled", "export_cpa_url",
         "export_cpa_mgmt_key", "", "export_cpa_timeout"),
        ("sub2api", "SUB2API(迁移)", "export_sub2api_enabled", "export_sub2api_url",
         "export_sub2api_api_key", "export_sub2api_group_ids", "export_sub2api_timeout"),
        ("chatgpt2api", "ChatGPT2API(迁移)", "export_chatgpt2api_enabled",
         "export_chatgpt2api_url", "export_chatgpt2api_admin_key",
         "export_chatgpt2api_target_group_id", "export_chatgpt2api_timeout"),
    )
    for kind, name, enabled_key, url_key, cred_key, group_key, timeout_key in legacy:
        if get_setting(enabled_key, "0") not in ("1", "true"):
            continue
        url = get_setting(url_key, "")
        if not url:
            continue
        try:
            create_push_target({
                "name": name,
                "type": kind,
                "url": url,
                "credential": get_setting(cred_key, ""),
                "group_id": get_setting(group_key, "") if group_key else "",
                "weight": 1,
                "enabled": True,
                "timeout": get_setting(timeout_key, "15") or 15,
            })
            created += 1
        except (ValueError, TypeError):
            continue
    set_setting(_MIGRATION_KEY, "1")
    return created


# ──────────────────────── VeilImage CDK 自动提号配置与卡密队列 ────────────────────────

VEILIMAGE_CDK_STATUSES = ("active", "exhausted", "paused", "error")
VEILIMAGE_MODES = ("both", "original_only")
VEILIMAGE_DEFAULT_LOW_WATERMARK = 100
VEILIMAGE_DEFAULT_CLAIM_QUANTITY = 200


def mask_cdk_key(raw: str) -> str:
    """脱敏展示 CDK 卡密，仅保留前后缀。"""
    s = (raw or "").strip()
    if len(s) >= 10:
        return f"{s[:4]}****{s[-4:]}"
    if len(s) >= 6:
        return f"{s[:2]}****{s[-2:]}"
    return "****"


def _cdk_key_hash(raw: str) -> str:
    return hashlib.sha256((raw or "").strip().encode("utf-8")).hexdigest()


def get_veilimage_identity_key() -> tuple[str, str]:
    """内部使用：获取 X-API-Identity 明文及来源（db / env / none）。严禁对外返回明文。"""
    db_val = (get_setting("veilimage_identity_key", "") or "").strip()
    if db_val:
        return db_val, "db"
    env_val = (os.environ.get("VEILIMAGE_API_IDENTITY", "") or "").strip()
    if env_val:
        return env_val, "env"
    return "", "none"


def get_veilimage_config() -> dict:
    """返回 VeilImage CDK 配置与非敏感运行状态（绝不返回任何密钥明文）。"""
    _, id_source = get_veilimage_identity_key()
    mode = (get_setting("veilimage_mode", "both") or "both").strip().lower()
    if mode not in VEILIMAGE_MODES:
        mode = "both"
    try:
        low_wm = max(0, int(get_setting("veilimage_low_watermark", str(VEILIMAGE_DEFAULT_LOW_WATERMARK)) or VEILIMAGE_DEFAULT_LOW_WATERMARK))
    except (TypeError, ValueError):
        low_wm = VEILIMAGE_DEFAULT_LOW_WATERMARK
    try:
        qty = max(1, min(1000, int(get_setting("veilimage_claim_quantity", str(VEILIMAGE_DEFAULT_CLAIM_QUANTITY)) or VEILIMAGE_DEFAULT_CLAIM_QUANTITY)))
    except (TypeError, ValueError):
        qty = VEILIMAGE_DEFAULT_CLAIM_QUANTITY
    try:
        cooldown_until = float(get_setting("veilimage_cooldown_until", "0") or 0)
    except (TypeError, ValueError):
        cooldown_until = 0.0
    try:
        last_claim_at = float(get_setting("veilimage_last_claim_at", "0") or 0)
    except (TypeError, ValueError):
        last_claim_at = 0.0
    summary_raw = get_setting("veilimage_last_claim_summary", "")
    last_summary = None
    if summary_raw:
        try:
            last_summary = json.loads(summary_raw)
        except Exception:
            last_summary = None
    return {
        "enabled": get_setting("veilimage_enabled", "0") in ("1", "true"),
        "mode": mode,
        "low_watermark": low_wm,
        "claim_quantity": qty,
        "has_identity": id_source != "none",
        "identity_source": id_source,
        "mail_source": get_setting("mail_source", "outlook"),
        "auth_paused": get_setting("veilimage_auth_paused", "0") in ("1", "true"),
        "cooldown_until": cooldown_until,
        "last_error": get_setting("veilimage_last_error", ""),
        "last_claim_at": last_claim_at,
        "last_claim_summary": last_summary,
    }


def save_veilimage_config(data: dict) -> dict:
    """保存 VeilImage CDK 配置。identity_key 传 '***' 不改，传 '' 清空 DB 覆盖，非空更新。"""
    if "enabled" in data and data["enabled"] is not None:
        v = data["enabled"]
        flag = v if isinstance(v, bool) else str(v).strip().lower() in ("1", "true", "yes", "on")
        set_setting("veilimage_enabled", "1" if flag else "0")
    if "mode" in data and data["mode"] is not None:
        mode = str(data["mode"]).strip().lower()
        if mode not in VEILIMAGE_MODES:
            raise ValueError(f"不支持的提取模式: {mode}")
        set_setting("veilimage_mode", mode)
    if "low_watermark" in data and data["low_watermark"] is not None:
        wm = max(0, min(50000, int(data["low_watermark"])))
        set_setting("veilimage_low_watermark", str(wm))
    if "claim_quantity" in data and data["claim_quantity"] is not None:
        qty = max(1, min(1000, int(data["claim_quantity"])))
        set_setting("veilimage_claim_quantity", str(qty))
    if "identity_key" in data and data["identity_key"] is not None:
        raw_id = str(data["identity_key"]).strip()
        if raw_id != "***":
            set_setting("veilimage_identity_key", raw_id)
            set_setting("veilimage_auth_paused", "0")
            set_setting("veilimage_last_error", "")
    if data.get("clear_auth_pause"):
        set_setting("veilimage_auth_paused", "0")
        set_setting("veilimage_last_error", "")
    if data.get("switch_mail_source"):
        from mail_providers import get_provider_class

        get_provider_class("icloud_relay")
        set_setting("mail_source", "icloud_relay")
    return get_veilimage_config()


def set_veilimage_runtime_state(
    *,
    auth_paused: Optional[bool] = None,
    cooldown_until: Optional[float] = None,
    last_error: Optional[str] = None,
    last_claim_at: Optional[float] = None,
    last_claim_summary: Optional[dict] = None,
) -> None:
    if auth_paused is not None:
        set_setting("veilimage_auth_paused", "1" if auth_paused else "0")
    if cooldown_until is not None:
        set_setting("veilimage_cooldown_until", str(float(cooldown_until)))
    if last_error is not None:
        set_setting("veilimage_last_error", str(last_error)[:300])
    if last_claim_at is not None:
        set_setting("veilimage_last_claim_at", str(float(last_claim_at)))
    if last_claim_summary is not None:
        set_setting(
            "veilimage_last_claim_summary",
            json.dumps(last_claim_summary, ensure_ascii=False),
        )


def list_veilimage_cdks(*, include_secret: bool = False) -> list[dict]:
    """列出队列中的 CDK。默认绝不查询也不返回 cdk_key 明文。"""
    cols = (
        "id, cdk_key, key_masked, note, status, remaining_balance, "
        "last_allocated, total_claimed, last_claimed_at, last_error, "
        "sort_order, created_at, updated_at"
        if include_secret
        else
        "id, key_masked, note, status, remaining_balance, "
        "last_allocated, total_claimed, last_claimed_at, last_error, "
        "sort_order, created_at, updated_at"
    )
    con = _conn()
    try:
        rows = con.execute(
            f"SELECT {cols} FROM veilimage_cdks ORDER BY sort_order ASC, id ASC"
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        con.close()


def add_veilimage_cdks(keys: str | list[str], note: str = "") -> dict:
    """批量添加 CDK 卡密（按 sha256 去重），返回新增/跳过计数。"""
    if isinstance(keys, str):
        raw_lines = keys.splitlines()
    else:
        raw_lines = [str(k or "") for k in (keys or [])]

    cleaned: list[str] = []
    seen_batch: set[str] = set()
    added = skipped = 0
    for line in raw_lines:
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        if any(ch.isspace() for ch in s):
            raise ValueError("CDK 卡密不能包含空白字符，请每行粘贴一张")
        h = _cdk_key_hash(s)
        if h in seen_batch:
            skipped += 1
            continue
        seen_batch.add(h)
        cleaned.append(s)

    if not cleaned:
        raise ValueError("未检测到有效 CDK 卡密")

    now = time.time()
    clean_note = (note or "").strip()[:120]
    with _lock:
        con = _conn()
        try:
            row_max = con.execute("SELECT COALESCE(MAX(sort_order), 0) FROM veilimage_cdks").fetchone()
            next_order = int(row_max[0] or 0) + 1
            for raw_key in cleaned:
                h = _cdk_key_hash(raw_key)
                exists = con.execute(
                    "SELECT id FROM veilimage_cdks WHERE key_hash=?", (h,)
                ).fetchone()
                if exists is not None:
                    skipped += 1
                    continue
                con.execute(
                    "INSERT INTO veilimage_cdks"
                    "(cdk_key, key_hash, key_masked, note, status, remaining_balance, "
                    "last_allocated, total_claimed, last_claimed_at, last_error, "
                    "sort_order, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, 'active', NULL, 0, 0, NULL, '', ?, ?, ?)",
                    (raw_key, h, mask_cdk_key(raw_key), clean_note, next_order, now, now),
                )
                next_order += 1
                added += 1
            con.commit()
            total = con.execute("SELECT COUNT(*) FROM veilimage_cdks").fetchone()[0]
        finally:
            con.close()
    if added > 0:
        set_setting("veilimage_auth_paused", "0")
    return {"added": added, "skipped": skipped, "total": int(total)}


def count_active_veilimage_cdks() -> int:
    con = _conn()
    try:
        return int(
            con.execute(
                "SELECT COUNT(*) FROM veilimage_cdks WHERE status='active'"
            ).fetchone()[0]
        )
    finally:
        con.close()


def get_next_active_veilimage_cdk(*, exclude_ids: Optional[set[int]] = None) -> Optional[dict]:
    """内部使用：按队列顺序取下一张 active CDK（含密钥明文用于发起请求）。"""
    ex = {int(i) for i in (exclude_ids or ())}
    con = _conn()
    try:
        rows = con.execute(
            "SELECT id, cdk_key, key_masked, note, status, remaining_balance, sort_order "
            "FROM veilimage_cdks WHERE status='active' ORDER BY sort_order ASC, id ASC"
        ).fetchall()
        for r in rows:
            if int(r["id"]) not in ex:
                return dict(r)
        return None
    finally:
        con.close()


def update_veilimage_cdk(
    cdk_id: int,
    *,
    status: Optional[str] = None,
    note: Optional[str] = None,
    reset: bool = False,
    remaining_balance: Optional[int] = None,
    last_error: Optional[str] = None,
    last_allocated: Optional[int] = None,
    add_claimed: int = 0,
    last_claimed_at: Optional[float] = None,
) -> bool:
    fields: list[str] = []
    params: list = []
    if reset:
        fields.append("status='active'")
        fields.append("last_error=''")
    elif status is not None:
        st = str(status).strip().lower()
        if st not in VEILIMAGE_CDK_STATUSES:
            raise ValueError(f"不支持的 CDK 状态: {st}")
        fields.append("status=?")
        params.append(st)
    if note is not None:
        fields.append("note=?")
        params.append(str(note).strip()[:120])
    if remaining_balance is not None:
        fields.append("remaining_balance=?")
        params.append(max(0, int(remaining_balance)))
    if last_error is not None and not reset:
        fields.append("last_error=?")
        params.append(str(last_error)[:300])
    if last_allocated is not None:
        fields.append("last_allocated=?")
        params.append(max(0, int(last_allocated)))
    if add_claimed:
        fields.append("total_claimed=COALESCE(total_claimed, 0) + ?")
        params.append(max(0, int(add_claimed)))
    if last_claimed_at is not None:
        fields.append("last_claimed_at=?")
        params.append(float(last_claimed_at))
    if not fields:
        return False
    fields.append("updated_at=?")
    params.append(time.time())
    params.append(int(cdk_id))
    with _lock:
        con = _conn()
        try:
            cur = con.execute(
                f"UPDATE veilimage_cdks SET {', '.join(fields)} WHERE id=?",
                params,
            )
            con.commit()
            ok = cur.rowcount > 0
        finally:
            con.close()
    if ok and (reset or status == "active"):
        set_setting("veilimage_auth_paused", "0")
    return ok


def delete_veilimage_cdk(cdk_id: int) -> bool:
    with _lock:
        con = _conn()
        try:
            cur = con.execute("DELETE FROM veilimage_cdks WHERE id=?", (int(cdk_id),))
            con.commit()
            return cur.rowcount > 0
        finally:
            con.close()


# 模块加载时自动建表
init_db()
# 旧的三槽位配置一次性搬进 push_targets（幂等，靠 settings 标记）
try:
    migrate_legacy_export_targets()
except Exception:  # 迁移失败不能阻断进程启动
    pass
