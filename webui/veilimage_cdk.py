"""VeilImage CDK 自动提号客户端、卡密队列管理与低水位自动补邮箱守护。

安全约定：
  - X-CDK-Key 与 X-API-Identity 仅通过 HTTP Request Header 传递，严禁放进 URL。
  - 严禁在日志、异常文本、返回值或持久化错误信息中输出完整 CDK 卡密、身份密钥或收件 API 明文。
"""
from __future__ import annotations

import json
import logging
import re
import threading
import time
import urllib.error
import urllib.request
from email.utils import parsedate_to_datetime
from typing import Any, Callable, Optional

from mail_providers import MailProviderError, get_provider_class

from . import db

logger = logging.getLogger("veilimage_cdk")

VEILIMAGE_CLAIM_URL = "https://cdk.veilimage.com/api/v1/open/claim?format=json"
VEILIMAGE_CLAIM_ORIGINAL_URL = "https://cdk.veilimage.com/api/v1/open/claim-original?format=json"

PAUSE_423_SECONDS = 600
DEFAULT_429_SECONDS = 60
TRANSIENT_BACKOFF_SECONDS = 60

_RE_URL_QUERY_SECRET = re.compile(r"([?&](?:key|token|access_key|cdk|identity)=)([^&\s]+)", re.I)
_RE_BEARER = re.compile(r"(Bearer\s+)([A-Za-z0-9._\-]+)", re.I)


def sanitize_error(message: str, secrets: tuple[str, ...] = ()) -> str:
    """脱敏错误文案，移除密钥、卡密与收件 API query token。"""
    text = str(message or "").strip()
    if not text:
        return ""
    for sec in secrets:
        s = (sec or "").strip()
        if s and len(s) >= 4:
            text = text.replace(s, "***")
    text = _RE_URL_QUERY_SECRET.sub(r"\1***", text)
    text = _RE_BEARER.sub(r"\1***", text)
    return text[:240]


def parse_retry_after(headers: Any, default: int = DEFAULT_429_SECONDS) -> int:
    """解析 429 Retry-After（支持整数秒与 HTTP-date），限制在 [5, 3600] 秒。"""
    if not headers:
        return default
    raw = None
    if hasattr(headers, "get"):
        raw = headers.get("Retry-After") or headers.get("retry-after")
    if raw is None:
        return default
    s = str(raw).strip()
    if not s:
        return default
    try:
        secs = int(float(s))
        return max(5, min(3600, secs))
    except (TypeError, ValueError):
        pass
    try:
        dt = parsedate_to_datetime(s)
        secs = int(dt.timestamp() - time.time())
        return max(5, min(3600, secs))
    except Exception:
        return default


def _safe_int(val: Any, default: Optional[int] = None) -> Optional[int]:
    if val is None or isinstance(val, bool):
        return default
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def _extract_error_message(body_text: str, status_code: int) -> str:
    txt = (body_text or "").strip()
    if txt.startswith("{"):
        try:
            obj = json.loads(txt)
            if isinstance(obj, dict):
                for k in ("message", "error", "detail", "msg"):
                    v = obj.get(k)
                    if isinstance(v, str) and v.strip():
                        return v.strip()
                    if isinstance(v, dict) and v.get("message"):
                        return str(v.get("message")).strip()
        except Exception:
            pass
    if txt:
        return f"HTTP {status_code}: {txt[:160]}"
    return f"HTTP {status_code}"


def _default_http_post(url: str, *, headers: dict[str, str], json_body: dict[str, Any], timeout: float) -> tuple[int, dict[str, str], str]:
    """单次直连 POST，不使用内置 429 自动重试，确保绝不静默重复扣费。"""
    try:
        from curl_cffi.requests import Session as CffiSession  # type: ignore

        sess = CffiSession(impersonate="chrome136")
        sess.trust_env = False
        sess.proxies = {"http": "", "https": ""}
        try:
            resp = sess.post(
                url,
                headers=headers,
                data=json.dumps(json_body, separators=(",", ":")),
                timeout=timeout,
            )
            hdrs = {str(k): str(v) for k, v in (resp.headers or {}).items()}
            return int(resp.status_code), hdrs, str(resp.text or "")
        finally:
            try:
                sess.close()
            except Exception:
                pass
    except ImportError:
        pass

    data_bytes = json.dumps(json_body, separators=(",", ":")).encode("utf-8")
    req = urllib.request.Request(url, data=data_bytes, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            hdrs = {str(k): str(v) for k, v in r.headers.items()}
            return int(r.status), hdrs, r.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        hdrs = {str(k): str(v) for k, v in (e.headers.items() if e.headers else ())}
        try:
            txt = e.read().decode("utf-8", errors="replace")
        except Exception:
            txt = ""
        return int(e.code), hdrs, txt


class VeilImageCDKClient:
    """VeilImage CDK Open API 客户端。"""

    def __init__(
        self,
        *,
        timeout: float = 30.0,
        http_post: Optional[Callable[..., Any]] = None,
    ):
        self.timeout = max(5.0, float(timeout))
        self._http_post = http_post or _default_http_post

    def claim(
        self,
        *,
        cdk_key: str,
        identity_key: str = "",
        quantity: int = 200,
        mode: str = "both",
    ) -> dict[str, Any]:
        clean_cdk = (cdk_key or "").strip()
        clean_id = (identity_key or "").strip()
        eff_mode = (mode or "both").strip().lower()
        if eff_mode not in ("both", "original_only"):
            raise ValueError(f"不支持的提取模式: {eff_mode}")
        qty = max(1, min(1000, int(quantity)))
        if not clean_cdk:
            return {
                "ok": False,
                "kind": "auth_or_config",
                "status_code": 400,
                "error": "CDK 卡密为空",
            }

        url = VEILIMAGE_CLAIM_URL if eff_mode == "both" else VEILIMAGE_CLAIM_ORIGINAL_URL
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-CDK-Key": clean_cdk,
        }
        if clean_id:
            headers["X-API-Identity"] = clean_id

        secrets = (clean_cdk, clean_id)
        try:
            raw_resp = self._http_post(
                url,
                headers=headers,
                json_body={"quantity": qty},
                timeout=self.timeout,
            )
            status_code, resp_headers, body_text = raw_resp
        except Exception as exc:
            return {
                "ok": False,
                "kind": "transient",
                "status_code": 0,
                "retry_after": TRANSIENT_BACKOFF_SECONDS,
                "error": sanitize_error(f"请求异常: {exc}", secrets),
            }

        if status_code == 200:
            try:
                payload = json.loads(body_text or "{}")
            except Exception as exc:
                return {
                    "ok": False,
                    "kind": "transient",
                    "status_code": 200,
                    "retry_after": TRANSIENT_BACKOFF_SECONDS,
                    "error": sanitize_error(f"响应 JSON 解析失败: {exc}", secrets),
                }
            if not isinstance(payload, dict) or payload.get("success") is False:
                err_msg = _extract_error_message(body_text, 200)
                return {
                    "ok": False,
                    "kind": "auth_or_config",
                    "status_code": 200,
                    "error": sanitize_error(err_msg, secrets),
                }
            data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
            items = data.get("items") if isinstance(data.get("items"), list) else []
            rem_val = _safe_int(data.get("remaining_balance"), None)
            return {
                "ok": True,
                "status_code": 200,
                "mode": eff_mode,
                "requested": _safe_int(data.get("requested"), qty) or qty,
                "allocated": _safe_int(data.get("allocated"), len(items)) if data.get("allocated") is not None else len(items),
                "current_balance": data.get("current_balance"),
                "charged": _safe_int(data.get("charged"), 0) or 0,
                "remaining_balance": rem_val,
                "items": items,
            }

        err_msg = sanitize_error(_extract_error_message(body_text, status_code), secrets)
        if status_code in (400, 401, 403):
            return {
                "ok": False,
                "kind": "auth_or_config",
                "status_code": status_code,
                "error": err_msg or f"配置或鉴权错误 (HTTP {status_code})",
            }
        if status_code == 409:
            return {
                "ok": False,
                "kind": "exhausted",
                "status_code": 409,
                "error": err_msg or "CDK 余额或库存不足 (HTTP 409)",
            }
        if status_code == 423:
            return {
                "ok": False,
                "kind": "paused_423",
                "status_code": 423,
                "retry_after": PAUSE_423_SECONDS,
                "error": err_msg or "上游兑换已暂停 (HTTP 423)",
            }
        if status_code == 429:
            wait_s = parse_retry_after(resp_headers, default=DEFAULT_429_SECONDS)
            return {
                "ok": False,
                "kind": "rate_limited",
                "status_code": 429,
                "retry_after": wait_s,
                "error": err_msg or f"请求过快 (HTTP 429，需等待 {wait_s}s)",
            }
        return {
            "ok": False,
            "kind": "transient",
            "status_code": status_code,
            "retry_after": TRANSIENT_BACKOFF_SECONDS,
            "error": err_msg or f"上游异常 HTTP {status_code}",
        }


def _items_to_account_rows(items: list[dict[str, Any]], *, mode: str) -> tuple[list[dict[str, Any]], int]:
    """把 VeilImage claim items 拆成 icloud_relay 号池行并做批内去重/校验。

    排序隔离：先写全部原始邮箱、再写全部 +alias 分裂邮箱，避免同一底层邮箱的原始号与分裂号
    在相邻 rowid 被多并发 worker 同时 claim 造成收件箱 OTP 互串。
    """
    relay_cls = get_provider_class("icloud_relay")
    primary_rows: list[dict[str, Any]] = []
    split_rows: list[dict[str, Any]] = []
    seen_emails: set[str] = set()
    invalid_count = 0

    def _add_pair(target: list[dict[str, Any]], em_raw: Any, api_raw: Any) -> None:
        nonlocal invalid_count
        em = str(em_raw or "").strip()
        api_url = str(api_raw or "").strip()
        if not em or not api_url:
            return
        low = em.lower()
        if low in seen_emails:
            return
        try:
            parsed = relay_cls.parse_line(f"{em}----{api_url}")
        except (ValueError, MailProviderError):
            invalid_count += 1
            return
        seen_emails.add(parsed["email"])
        target.append(parsed)

    for item in items or []:
        if not isinstance(item, dict):
            invalid_count += 1
            continue
        _add_pair(primary_rows, item.get("email"), item.get("api"))
        if mode == "both":
            _add_pair(split_rows, item.get("split_email"), item.get("split_api"))

    return primary_rows + split_rows, invalid_count


class VeilImageAutoClaimManager:
    """线程安全的 VeilImage CDK 队列调度与低水位自动补邮箱控制器。"""

    def __init__(self, client_factory: Optional[Callable[[], VeilImageCDKClient]] = None):
        self._claim_lock = threading.Lock()
        self._client_factory = client_factory or (lambda: VeilImageCDKClient())

    def is_enabled(self) -> bool:
        return db.get_setting("veilimage_enabled", "0") in ("1", "true")

    def is_in_flight(self) -> bool:
        return self._claim_lock.locked()

    def _build_client(self) -> VeilImageCDKClient:
        return self._client_factory()

    def maybe_auto_claim(
        self,
        *,
        reason: str = "auto_loop",
        min_needed: Optional[int] = None,
    ) -> dict[str, Any]:
        """非阻塞低水位自动补邮箱入口：任一时刻最多 1 个提取请求在途。"""
        cfg = db.get_veilimage_config()
        if not cfg["enabled"]:
            return {"ok": True, "skipped": True, "reason": "disabled"}
        if cfg["auth_paused"]:
            return {"ok": False, "skipped": True, "reason": "auth_paused", "error": cfg["last_error"]}
        now = time.time()
        if cfg["cooldown_until"] > now:
            return {
                "ok": True,
                "skipped": True,
                "reason": "cooldown",
                "cooldown_remaining_s": int(cfg["cooldown_until"] - now),
            }
        threshold = max(int(cfg["low_watermark"]), int(min_needed or 0))
        avail = db.count_accounts(status="available", kind="icloud_relay")
        if avail >= threshold:
            return {"ok": True, "skipped": True, "reason": "sufficient", "available": avail}
        if db.count_active_veilimage_cdks() <= 0:
            return {"ok": False, "skipped": True, "reason": "no_active_cdk"}

        return self.claim_now(
            trigger=reason,
            blocking=False,
            min_threshold=threshold,
        )

    def claim_now(
        self,
        *,
        quantity: Optional[int] = None,
        mode: Optional[str] = None,
        trigger: str = "manual",
        blocking: bool = False,
        min_threshold: Optional[int] = None,
    ) -> dict[str, Any]:
        """执行一次提取（手动或自动），带严格互斥防并发重复扣费锁与 409 自动切卡。"""
        acquired = self._claim_lock.acquire(blocking=blocking)
        if not acquired:
            return {
                "ok": False,
                "in_flight": True,
                "reason": "in_flight",
                "error": "已有 VeilImage 提取任务正在执行中，请勿并发重复扣费",
            }
        try:
            return self._claim_locked(
                quantity=quantity,
                mode=mode,
                trigger=trigger,
                min_threshold=min_threshold,
            )
        finally:
            self._claim_lock.release()

    def _claim_locked(
        self,
        *,
        quantity: Optional[int],
        mode: Optional[str],
        trigger: str,
        min_threshold: Optional[int],
    ) -> dict[str, Any]:
        cfg = db.get_veilimage_config()
        is_manual = trigger == "manual"

        if not is_manual:
            if not cfg["enabled"]:
                return {"ok": True, "skipped": True, "reason": "disabled"}
            if cfg["auth_paused"]:
                return {"ok": False, "skipped": True, "reason": "auth_paused", "error": cfg["last_error"]}
            now = time.time()
            if cfg["cooldown_until"] > now:
                return {
                    "ok": True,
                    "skipped": True,
                    "reason": "cooldown",
                    "cooldown_remaining_s": int(cfg["cooldown_until"] - now),
                }
            threshold = max(int(cfg["low_watermark"]), int(min_threshold or 0))
            avail = db.count_accounts(status="available", kind="icloud_relay")
            if avail >= threshold:
                return {"ok": True, "skipped": True, "reason": "sufficient", "available": avail}

        eff_mode = (mode or cfg["mode"] or "both").strip().lower()
        if eff_mode not in ("both", "original_only"):
            return {"ok": False, "reason": "invalid_mode", "error": f"不支持的提取模式: {eff_mode}"}

        target_qty = max(1, min(1000, int(quantity or cfg["claim_quantity"] or 200)))
        identity_key, _ = db.get_veilimage_identity_key()
        client = self._build_client()

        tried_ids: set[int] = set()
        switched_cdks: list[str] = []

        while True:
            cdk = db.get_next_active_veilimage_cdk(exclude_ids=tried_ids)
            if not cdk:
                err_msg = "没有可用 CDK（队列为空或已全部耗尽）"
                db.set_veilimage_runtime_state(last_error=err_msg)
                return {
                    "ok": False,
                    "reason": "no_active_cdk",
                    "switched_exhausted": switched_cdks,
                    "error": err_msg,
                }

            cdk_id = int(cdk["id"])
            cdk_masked = cdk["key_masked"]
            req_qty = target_qty
            rem_known = cdk.get("remaining_balance")
            if rem_known is not None and 0 < int(rem_known) < req_qty:
                req_qty = int(rem_known)

            logger.info(
                "[veilimage] 开始提取 trigger=%s mode=%s qty=%s cdk=%s(#%s)",
                trigger,
                eff_mode,
                req_qty,
                cdk_masked,
                cdk_id,
            )
            res = client.claim(
                cdk_key=cdk["cdk_key"],
                identity_key=identity_key,
                quantity=req_qty,
                mode=eff_mode,
            )

            if res.get("ok"):
                items = res.get("items") or []
                parsed_rows, invalid_cnt = _items_to_account_rows(items, mode=eff_mode)
                imp = db.import_parsed_accounts(parsed_rows, default_kind="icloud_relay")
                rem = res.get("remaining_balance")
                allocated = int(res.get("allocated") or len(items))
                now = time.time()
                next_status = "exhausted" if (rem is not None and int(rem) <= 0) else "active"
                db.update_veilimage_cdk(
                    cdk_id,
                    status=next_status,
                    remaining_balance=rem,
                    last_allocated=allocated,
                    add_claimed=allocated,
                    last_claimed_at=now,
                    last_error="",
                )
                avail_after = db.count_accounts(status="available", kind="icloud_relay")
                summary = {
                    "at": now,
                    "trigger": trigger,
                    "mode": eff_mode,
                    "cdk_id": cdk_id,
                    "cdk_masked": cdk_masked,
                    "requested": req_qty,
                    "allocated": allocated,
                    "charged": int(res.get("charged") or 0),
                    "remaining_balance": rem,
                    "parsed": len(parsed_rows),
                    "invalid": invalid_cnt,
                    "inserted": imp["inserted"],
                    "updated": imp["updated"],
                    "skipped": imp["skipped"],
                    "available_after": avail_after,
                }
                db.set_veilimage_runtime_state(
                    auth_paused=False,
                    cooldown_until=0.0,
                    last_error="",
                    last_claim_at=now,
                    last_claim_summary=summary,
                )
                logger.info(
                    "[veilimage] 提取成功 cdk=%s allocated=%s inserted=%s updated=%s skipped=%s rem=%s avail=%s",
                    cdk_masked,
                    allocated,
                    imp["inserted"],
                    imp["updated"],
                    imp["skipped"],
                    rem,
                    avail_after,
                )
                return {
                    "ok": True,
                    "switched_exhausted": switched_cdks,
                    **summary,
                }

            kind = res.get("kind") or "transient"
            err_msg = str(res.get("error") or "未知错误")

            if kind == "exhausted":
                db.update_veilimage_cdk(
                    cdk_id,
                    status="exhausted",
                    remaining_balance=0,
                    last_error=err_msg,
                )
                tried_ids.add(cdk_id)
                switched_cdks.append(cdk_masked)
                logger.warning(
                    "[veilimage] CDK %s(#%s) 返回 409 已耗尽，自动切换下一张 (%s)",
                    cdk_masked,
                    cdk_id,
                    err_msg,
                )
                continue

            if kind == "auth_or_config":
                status_code = int(res.get("status_code") or 401)
                paused_msg = f"鉴权/配置错误 (HTTP {status_code})，已暂停自动提取：{err_msg}"
                db.update_veilimage_cdk(cdk_id, last_error=err_msg)
                db.set_veilimage_runtime_state(auth_paused=True, last_error=paused_msg)
                logger.error("[veilimage] %s (cdk=%s)", paused_msg, cdk_masked)
                return {
                    "ok": False,
                    "reason": "auth_or_config",
                    "status_code": status_code,
                    "cdk_id": cdk_id,
                    "cdk_masked": cdk_masked,
                    "error": paused_msg,
                }

            if kind == "paused_423":
                wait_s = int(res.get("retry_after") or PAUSE_423_SECONDS)
                until = time.time() + wait_s
                msg = f"上游兑换已暂停(423)，冷却 {wait_s}s 后再试：{err_msg}"
                db.update_veilimage_cdk(cdk_id, last_error=msg)
                db.set_veilimage_runtime_state(cooldown_until=until, last_error=msg)
                logger.warning("[veilimage] %s (cdk=%s)", msg, cdk_masked)
                return {
                    "ok": False,
                    "reason": "paused_423",
                    "status_code": 423,
                    "cooldown_seconds": wait_s,
                    "error": msg,
                }

            if kind == "rate_limited":
                wait_s = int(res.get("retry_after") or DEFAULT_429_SECONDS)
                until = time.time() + wait_s
                msg = f"上游限流(429)，遵循 Retry-After 等待 {wait_s}s"
                db.update_veilimage_cdk(cdk_id, last_error=msg)
                db.set_veilimage_runtime_state(cooldown_until=until, last_error=msg)
                logger.warning("[veilimage] %s (cdk=%s)", msg, cdk_masked)
                return {
                    "ok": False,
                    "reason": "rate_limited",
                    "status_code": 429,
                    "cooldown_seconds": wait_s,
                    "error": msg,
                }

            wait_s = int(res.get("retry_after") or TRANSIENT_BACKOFF_SECONDS)
            until = time.time() + wait_s
            msg = f"请求失败，退避 {wait_s}s：{err_msg}"
            db.update_veilimage_cdk(cdk_id, last_error=msg)
            db.set_veilimage_runtime_state(cooldown_until=until, last_error=msg)
            logger.warning("[veilimage] %s (cdk=%s)", msg, cdk_masked)
            return {
                "ok": False,
                "reason": "transient",
                "status_code": int(res.get("status_code") or 0),
                "cooldown_seconds": wait_s,
                "error": msg,
            }

    def status(self) -> dict[str, Any]:
        cfg = db.get_veilimage_config()
        cdks = db.list_veilimage_cdks(include_secret=False)
        avail_icloud = db.count_accounts(status="available", kind="icloud_relay")
        now = time.time()
        cooldown_rem = max(0, int(round(cfg["cooldown_until"] - now))) if cfg["cooldown_until"] > now else 0

        active_cnt = sum(1 for c in cdks if c["status"] == "active")
        exhausted_cnt = sum(1 for c in cdks if c["status"] == "exhausted")
        paused_cnt = sum(1 for c in cdks if c["status"] == "paused")
        error_cnt = sum(1 for c in cdks if c["status"] == "error")
        known_balances = [int(c["remaining_balance"]) for c in cdks if c["status"] == "active" and c["remaining_balance"] is not None]

        alerts: list[dict[str, str]] = []
        if cfg["auth_paused"]:
            alerts.append({
                "level": "error",
                "code": "auth_paused",
                "message": cfg["last_error"] or "鉴权或配置错误，自动提取已暂停，请检查身份密钥与 CDK 后重试",
            })
        elif cooldown_rem > 0:
            alerts.append({
                "level": "warning",
                "code": "cooldown",
                "message": f"{cfg['last_error'] or '冷却退避中'}（剩余 {cooldown_rem}s）",
            })
        if cfg["enabled"] and active_cnt == 0:
            alerts.append({
                "level": "error" if cdks else "warning",
                "code": "no_active_cdk",
                "message": "CDK 队列中已无可用卡密（已全部耗尽或未添加），请补充新 CDK" if cdks else "尚未添加 CDK 卡密，请先添加卡密",
            })
        if cfg["enabled"] and cfg["mail_source"] != "icloud_relay":
            alerts.append({
                "level": "warning",
                "code": "mail_source_mismatch",
                "message": f"当前全局邮箱来源为 {cfg['mail_source']}，提取的 VeilImage 邮箱属于 icloud_relay，请切换邮箱来源以便自动注册领号",
            })

        return {
            "config": cfg,
            "cdks": cdks,
            "cdk_summary": {
                "total": len(cdks),
                "active": active_cnt,
                "exhausted": exhausted_cnt,
                "paused": paused_cnt,
                "error": error_cnt,
                "known_remaining_balance": sum(known_balances) if known_balances else None,
            },
            "available_icloud_relay": avail_icloud,
            "in_flight": self.is_in_flight(),
            "cooldown_remaining_s": cooldown_rem,
            "alerts": alerts,
        }


CONTROLLER = VeilImageAutoClaimManager()
