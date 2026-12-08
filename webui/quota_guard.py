"""推送渠道多维巡检与全自动自愈补号守卫。

设计目标：
  - 60s 级并发探活（单池 ≤ 8s，整体 < 8s）+ 后台缓存，状态接口零阻塞。
  - 复用 proxy_secrets.apply_for_auto_loop() 实测最优预设：ChatGPT 驱动 + 纯 ZooProxy 9 国黄金格 + 40 并发 + 边注边推（defer_panel_export=False, sync=True）。
  - 多维触发：总配额 / 总有效号 / 任意单池 active / 任意单池 quota / 坏池降级保底。
  - 完整防死锁与自愈：无进展止损、长期 paused 止损、后台线程异常免疫、配置变更即时唤醒、重启即清 in_use 并立即首检。
"""
from __future__ import annotations

import ctypes
import gc
import logging
import math
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Optional

from . import db, exporter, pool_balance, veilimage_cdk
from .auto_loop import CONTROLLER as AUTO_LOOP, AutoLoopState
from proxy_secrets import apply_for_auto_loop

logger = logging.getLogger("quota_guard")

SETTING_PREFIX = "quota_guard_"
DEFAULT_PROBE_TIMEOUT_SECONDS = 8.0
TRANSIENT_BLIP_CARRY_MAX_AGE_SECONDS = 300.0
DEGRADED_STREAK_MIN_GAP_SECONDS = 20.0

_PROBE_EXEC_LOCK = threading.Lock()
_PROBE_CACHE_LOCK = threading.RLock()
_CACHED_PROBE_ROWS: list[dict[str, Any]] = []
_CACHED_PROBE_SUMMARY: dict[str, Any] = {}
_CACHED_PROBE_AT: float = 0.0
_TARGET_METRIC_HISTORY: dict[int, list[dict[str, Any]]] = {}
_METRIC_HISTORY_WINDOW_SECONDS = 300.0


def _annotate_recent_deltas(rows: list[dict[str, Any]], *, at: float) -> None:
    """根据连续探活快照计算每池近 5 分钟新增失败数 / 切号数（自动处理跨整点归零）。"""
    cutoff = at - (_METRIC_HISTORY_WINDOW_SECONDS + 120.0)
    win_start = at - _METRIC_HISTORY_WINDOW_SECONDS
    with _PROBE_CACHE_LOCK:
        for r in rows:
            if not r.get("ok") or r.get("target_id") is None:
                continue
            tid = int(r["target_id"])
            hist = _TARGET_METRIC_HISTORY.setdefault(tid, [])
            if "curr_hour_failed_calls" not in r and "recent_failed_calls" not in r:
                r.setdefault("recent_failed_delta", 0)
                r.setdefault("recent_switch_delta", 0)
                continue
            point = {
                "at": at,
                "label": str(r.get("curr_hour_label") or ""),
                "failed": int(r.get("curr_hour_failed_calls") or 0),
                "switch": int(r.get("curr_hour_switch_count") or 0),
            }
            if not hist or (at - float(hist[-1]["at"])) >= 1.0:
                hist.append(point)
            else:
                hist[-1] = point
            hist[:] = [p for p in hist if float(p["at"]) >= cutoff]

            # 累加窗口内相邻样本增量
            fail_delta = 0
            switch_delta = 0
            in_win = [p for p in hist if float(p["at"]) >= win_start]
            if len(in_win) >= 2:
                for prev, curr in zip(in_win, in_win[1:]):
                    if curr["label"] == prev["label"]:
                        fail_delta += max(0, curr["failed"] - prev["failed"])
                        switch_delta += max(0, curr["switch"] - prev["switch"])
                    else:
                        fail_delta += max(0, curr["failed"])
                        switch_delta += max(0, curr["switch"])
            r["recent_failed_delta"] = fail_delta
            r["recent_switch_delta"] = switch_delta


def _trim_memory() -> None:
    """批次结束后回收 Python 垃圾并尝试把空闲 glibc 堆页归还给操作系统。"""
    try:
        gc.collect()
    except Exception:
        pass
    if sys.platform.startswith("linux"):
        try:
            ctypes.CDLL("libc.so.6").malloc_trim(0)
        except Exception:
            pass


def reset_probe_cache() -> None:
    """清空模块级探活缓存与失败增量历史（供测试使用）。"""
    global _CACHED_PROBE_ROWS, _CACHED_PROBE_SUMMARY, _CACHED_PROBE_AT
    with _PROBE_CACHE_LOCK:
        _CACHED_PROBE_ROWS = []
        _CACHED_PROBE_SUMMARY = {}
        _CACHED_PROBE_AT = 0.0
        _TARGET_METRIC_HISTORY.clear()


def _get_bool(key: str, default: bool = False) -> bool:
    raw = db.get_setting(SETTING_PREFIX + key, "1" if default else "0")
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


def _get_int(key: str, default: int) -> int:
    try:
        return int(db.get_setting(SETTING_PREFIX + key, str(default)) or default)
    except (TypeError, ValueError):
        return default


def _get_float(key: str, default: float) -> float:
    try:
        return float(db.get_setting(SETTING_PREFIX + key, str(default)) or default)
    except (TypeError, ValueError):
        return default


def get_config() -> dict[str, Any]:
    return {
        "enabled": _get_bool("enabled", False),
        "interval_seconds": max(30, min(86400, _get_int("interval_seconds", 60))),
        "min_total_quota": max(0, _get_int("min_total_quota", 80000)),
        "target_total_quota": max(0, _get_int("target_total_quota", 105000)),
        "min_total_active": max(0, _get_int("min_total_active", 4500)),
        "target_total_active": max(0, _get_int("target_total_active", 5500)),
        "max_batch_size": max(1, min(500, _get_int("max_batch_size", 200))),
        "min_mail_reserve": max(0, _get_int("min_mail_reserve", 200)),
        "quota_per_account": max(1, min(500, _get_int("quota_per_account", 20))),
        "min_trigger_batch": max(1, min(500, _get_int("min_trigger_batch", 30))),
        "push_after_batch": _get_bool("push_after_batch", True),
        "push_limit": max(1, min(2000, _get_int("push_limit", 500))),
        "batch_cooldown_seconds": max(15, min(86400, _get_int("batch_cooldown_seconds", 60))),
        "per_target_min_quota": max(0, _get_int("per_target_min_quota", 15000)),
        "per_target_critical_quota": max(0, _get_int("per_target_critical_quota", 10000)),
        "per_target_min_active": max(0, _get_int("per_target_min_active", 900)),
        "per_target_critical_active": max(0, _get_int("per_target_critical_active", 650)),
        "push_cap_per_batch": max(1, min(500, _get_int("push_cap_per_batch", 300))),
        "critical_batch_cooldown_seconds": max(0, min(86400, _get_int("critical_batch_cooldown_seconds", 15))),
        "concurrency": max(1, min(100, _get_int("concurrency", 45))),
        "stall_timeout_seconds": max(120, min(3600, _get_int("stall_timeout_seconds", 420))),
        "paused_timeout_seconds": max(60, min(1800, _get_int("paused_timeout_seconds", 240))),
        # 失败驱动补号阈值（近 5 分钟窗口增量 + 当前小时成功率）
        "fail_trigger_delta_calls": max(0, _get_int("fail_trigger_delta_calls", 3)),
        "fail_trigger_min_success_rate": max(0.0, min(100.0, _get_float("fail_trigger_min_success_rate", 97.0))),
        "switch_trigger_delta_calls": max(0, _get_int("switch_trigger_delta_calls", 25)),
        "failure_bonus_accounts": max(0, min(300, _get_int("failure_bonus_accounts", 60))),
    }


def save_config(data: dict[str, Any]) -> dict[str, Any]:
    mapping = {
        "enabled": lambda v: "1" if v else "0",
        "interval_seconds": lambda v: str(max(30, min(86400, int(v)))),
        "min_total_quota": lambda v: str(max(0, int(v))),
        "target_total_quota": lambda v: str(max(0, int(v))),
        "min_total_active": lambda v: str(max(0, int(v))),
        "target_total_active": lambda v: str(max(0, int(v))),
        "max_batch_size": lambda v: str(max(1, min(500, int(v)))),
        "min_mail_reserve": lambda v: str(max(0, int(v))),
        "quota_per_account": lambda v: str(max(1, min(500, int(v)))),
        "min_trigger_batch": lambda v: str(max(1, min(500, int(v)))),
        "push_after_batch": lambda v: "1" if v else "0",
        "push_limit": lambda v: str(max(1, min(2000, int(v)))),
        "batch_cooldown_seconds": lambda v: str(max(15, min(86400, int(v)))),
        "per_target_min_quota": lambda v: str(max(0, int(v))),
        "per_target_critical_quota": lambda v: str(max(0, int(v))),
        "per_target_min_active": lambda v: str(max(0, int(v))),
        "per_target_critical_active": lambda v: str(max(0, int(v))),
        "push_cap_per_batch": lambda v: str(max(1, min(500, int(v)))),
        "critical_batch_cooldown_seconds": lambda v: str(max(0, min(86400, int(v)))),
        "concurrency": lambda v: str(max(1, min(100, int(v)))),
        "stall_timeout_seconds": lambda v: str(max(120, min(3600, int(v)))),
        "paused_timeout_seconds": lambda v: str(max(60, min(1800, int(v)))),
        "fail_trigger_delta_calls": lambda v: str(max(0, int(v))),
        "fail_trigger_min_success_rate": lambda v: str(round(max(0.0, min(100.0, float(v))), 2)),
        "switch_trigger_delta_calls": lambda v: str(max(0, int(v))),
        "failure_bonus_accounts": lambda v: str(max(0, min(300, int(v)))),
    }
    for key, coerce in mapping.items():
        if key not in data or data[key] is None:
            continue
        db.set_setting(SETTING_PREFIX + key, coerce(data[key]))
    cfg = get_config()
    try:
        CONTROLLER.notify_config_changed()
    except Exception:
        pass
    return cfg


def _default_auto_options(cfg: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """统一复用实测最优预设：ChatGPT 驱动 + ZooProxy 主用/IPWO 热备容灾 + 边注边推。"""
    concurrency = 40
    if cfg and cfg.get("concurrency"):
        concurrency = max(1, min(100, int(cfg["concurrency"])))
    return apply_for_auto_loop({
        "registration_driver": "chatgpt",
        "concurrency": concurrency,
        "target_count": 0,
        "cool_down_seconds": 1.5,
        "otp_timeout": 180,
        "want_access_token": True,
        "want_session_token": True,
        "want_refresh_token": False,
        "want_2fa": False,
        "defer_panel_export": False,
        "chatgpt2api_sync_after_import": True,
        "auto_resume_on_network": True,
        "zooproxy_enabled": True,
        "ipwo_enabled": True,
        "proxy_dual_mode": "failover",
        "proxy_multi_country": True,
        "proxy_countries_zoo": "DE,NL,BR,SE,FR,JP,ES,US,SG",
        "proxy_countries_ipwo": "DE,FR,BR,CA,SE,NA,PL,AU,US",
        "proxy_max_in_flight_per_cell": 10,
        "stop_on_empty_pool": True,
    })


def probe_push_targets(
    *,
    timeout: float = DEFAULT_PROBE_TIMEOUT_SECONDS,
    force: bool = False,
    dedup_seconds: float = 5.0,
) -> tuple[list[dict], dict[str, Any]]:
    """并发拉取所有启用的 chatgpt2api 目标额度快照（单请求 ≤ 8s，整体 < 8s）。

    内置单飞互斥与 5s 去重窗口，避免主循环与批尾收尾线程在同秒重复探活并误计连续失败次数；
    显式刷新（force=True）仍串行执行但绕过去重窗口。
    """
    global _CACHED_PROBE_ROWS, _CACHED_PROBE_SUMMARY, _CACHED_PROBE_AT
    with _PROBE_EXEC_LOCK:
        if not force and dedup_seconds > 0:
            with _PROBE_CACHE_LOCK:
                if _CACHED_PROBE_AT > 0 and (time.time() - _CACHED_PROBE_AT) < dedup_seconds:
                    return [dict(r) for r in _CACHED_PROBE_ROWS], dict(_CACHED_PROBE_SUMMARY)

        targets = [
            t
            for t in db.list_push_targets(include_disabled=False)
            if t.get("type") == "chatgpt2api"
        ]
        per_timeout = max(1.0, min(DEFAULT_PROBE_TIMEOUT_SECONDS, float(timeout or DEFAULT_PROBE_TIMEOUT_SECONDS)))
        t0 = time.perf_counter()

        def _probe_one(target: dict) -> dict[str, Any]:
            req_timeout = min(per_timeout, max(1.0, float(target.get("timeout") or per_timeout)))
            try:
                snap = exporter.fetch_chatgpt2api_quota(target, timeout=req_timeout)
            except TypeError:
                # 兼容外部测试 monkeypatch 旧签名的 fetch_chatgpt2api_quota(target)
                snap = exporter.fetch_chatgpt2api_quota(target)
            except Exception as exc:
                snap = {"ok": False, "error": str(exc)[:300]}
            return {
                "target_id": target.get("id"),
                "name": target.get("name"),
                "url": target.get("url"),
                **snap,
            }

        ordered_rows: list[Optional[dict[str, Any]]] = [None] * len(targets)
        if targets:
            max_workers = min(8, len(targets))
            ex = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="quota-probe")
            futures = {ex.submit(_probe_one, t): idx for idx, t in enumerate(targets)}
            wait_cap = per_timeout + 2.0
            try:
                for fut in as_completed(futures, timeout=wait_cap):
                    idx = futures[fut]
                    t = targets[idx]
                    try:
                        ordered_rows[idx] = fut.result(timeout=0.1)
                    except Exception as exc:
                        ordered_rows[idx] = {
                            "target_id": t.get("id"),
                            "name": t.get("name"),
                            "url": t.get("url"),
                            "ok": False,
                            "error": f"probe error: {str(exc)[:240]}",
                        }
            except TimeoutError:
                pass
            finally:
                ex.shutdown(wait=False, cancel_futures=True)

            for idx, row in enumerate(ordered_rows):
                if row is None:
                    t = targets[idx]
                    ordered_rows[idx] = {
                        "target_id": t.get("id"),
                        "name": t.get("name"),
                        "url": t.get("url"),
                        "ok": False,
                        "error": f"probe timeout > {per_timeout:.0f}s",
                    }

        rows: list[dict[str, Any]] = [r for r in ordered_rows if r is not None]
        errors = [
            f"{r.get('name')}: {r.get('error', 'unknown')}"
            for r in rows
            if not r.get("ok")
        ]
        total_quota = sum(int(r.get("total_quota") or 0) for r in rows if r.get("ok"))
        total_active = sum(int(r.get("active") or 0) for r in rows if r.get("ok"))
        ok_count = sum(1 for r in rows if r.get("ok"))
        at = time.time()
        _annotate_recent_deltas(rows, at=at)
        summary = {
            "target_count": len(targets),
            "ok_count": ok_count,
            "failed_count": len(targets) - ok_count,
            "total_quota": total_quota,
            "total_active": total_active,
            "total_zombie_active": sum(int(r.get("zombie_active") or 0) for r in rows if r.get("ok")),
            "recent_failed_delta_total": sum(int(r.get("recent_failed_delta") or 0) for r in rows if r.get("ok")),
            "recent_switch_delta_total": sum(int(r.get("recent_switch_delta") or 0) for r in rows if r.get("ok")),
            "errors": errors,
            "probe_duration_ms": int((time.perf_counter() - t0) * 1000),
            "at": at,
        }
        pool_balance.cache_probe_rows(rows, at=at)
        with _PROBE_CACHE_LOCK:
            _CACHED_PROBE_ROWS = [dict(r) for r in rows]
            _CACHED_PROBE_SUMMARY = dict(summary)
            _CACHED_PROBE_AT = at
        return rows, summary


def get_cached_probe() -> tuple[list[dict[str, Any]], dict[str, Any], Optional[float]]:
    """无阻塞读取最近一次后台探活缓存，返回 (rows, summary, cache_age_seconds)。"""
    with _PROBE_CACHE_LOCK:
        if _CACHED_PROBE_AT <= 0:
            return [], {}, None
        age = round(max(0.0, time.time() - _CACHED_PROBE_AT), 2)
        return [dict(r) for r in _CACHED_PROBE_ROWS], dict(_CACHED_PROBE_SUMMARY), age


def _flush_deferred_push(
    limit: int,
    *,
    min_created_at: Optional[float] = None,
    max_consecutive_failures: int = 5,
) -> dict[str, int]:
    """批尾兜底补推：仅补推最近窗口内带有效凭证但尚未推成功的账号，连续失败熔断退出。"""
    since = float(min_created_at) if min_created_at is not None else (time.time() - 86400.0)
    try:
        pending = db.list_registered_push_pending(
            limit=limit,
            min_created_at=since,
            require_access_token=True,
        )
    except TypeError:
        pending = db.list_registered_push_pending(limit=limit)
    if not pending:
        return {"attempted": 0, "succeeded": 0, "failed": 0, "aborted": 0}

    attempted = 0
    succeeded = 0
    failed = 0
    consecutive_fail = 0
    aborted = 0
    for cred in pending:
        if not (cred.get("access_token") or "").strip():
            continue
        target = pool_balance.pick_push_target()
        if not target:
            aborted = 1
            break
        target_with_sync = {**target, "sync_after_import": True}
        attempted += 1
        result = exporter.run_exports_to_target(cred, target_with_sync)
        ok = bool(result.get("ok"))
        message = str(result.get("message") or result.get("error") or "")
        tid = int(target["id"])
        db.record_push_result(tid, ok, message)
        pool_balance.record_push_outcome(tid, ok)
        db.mark_registered_push(cred.get("email", ""), {
            "target_id": tid,
            "target_name": target.get("name"),
            "type": target.get("type"),
            "ok": ok,
            "message": message[:500],
            "at": time.time(),
        })
        if ok:
            succeeded += 1
            consecutive_fail = 0
        else:
            failed += 1
            consecutive_fail += 1
            if consecutive_fail >= max_consecutive_failures:
                logger.warning(
                    "quota_guard 批尾兜底补推连续失败 %s 次，提前终止防止空转",
                    consecutive_fail,
                )
                aborted = 1
                break
    return {
        "attempted": attempted,
        "succeeded": succeeded,
        "failed": failed,
        "aborted": aborted,
    }


def evaluate_deficit(
    rows: list[dict[str, Any]],
    summary: dict[str, Any],
    cfg: dict[str, Any],
    degraded_targets: Optional[list[dict[str, Any]]] = None,
    last_healthy_rows: Optional[dict[int, dict[str, Any]]] = None,
) -> dict[str, Any]:
    """多维缺口评估（纯函数，便于单测）。

    满足任一即触发补号：
      1. 总配额 < min_total_quota 或 总有效号 < min_total_active
      2. 任意健康单池 active < eff_per_target_min_active 或 quota < eff_per_target_min_quota
      3. 任意健康单池低于危急线（per_target_critical_active / per_target_critical_quota）
      4. 连续 ≥ 2 轮探活确认不可达的坏池，扣除其容量并按 target_count/ok_count（封顶 1.5x）抬高剩余健康池保底水位；
         单次偶发 8s 抖动（streak=1 且 5 分钟内有健康快照）仅告警+避推，沿用上轮健康快照计总水位，防止误发 batch=100。
    """
    target_count = int(summary.get("target_count") or len(rows))
    ok_count = int(summary.get("ok_count") or sum(1 for r in rows if r.get("ok")))
    degraded_list = list(degraded_targets or [])
    degraded_by_id = {
        int(d["target_id"]): d
        for d in degraded_list
        if d.get("target_id") is not None
    }
    healthy_cache = last_healthy_rows or {}
    now = float(summary.get("at") or time.time())

    confirmed_degraded_count = 0
    transient_blip_count = 0
    carry_active = 0
    carry_quota = 0
    for r in rows:
        if r.get("ok"):
            continue
        tid = r.get("target_id")
        tid_i = int(tid) if tid is not None else -1
        dinfo = degraded_by_id.get(tid_i)
        streak = int(dinfo.get("consecutive_failures") or 1) if dinfo else 1
        prev_ok = healthy_cache.get(tid_i)
        has_recent_ok = bool(
            prev_ok
            and (now - float(prev_ok.get("at") or 0)) <= TRANSIENT_BLIP_CARRY_MAX_AGE_SECONDS
        )
        if streak >= 2 or not has_recent_ok:
            confirmed_degraded_count += 1
        else:
            transient_blip_count += 1
            carry_active += int(prev_ok.get("active") or 0)
            carry_quota += int(prev_ok.get("total_quota") or 0)

    scale = 1.0
    if confirmed_degraded_count > 0 and ok_count > 0 and target_count > ok_count:
        scale = min(1.5, target_count / float(ok_count))

    qpa = max(1, int(cfg.get("quota_per_account") or 20))
    per_min_active = int(cfg.get("per_target_min_active") or 0)
    per_crit_active = int(cfg.get("per_target_critical_active") or 0)
    per_min_quota = int(cfg.get("per_target_min_quota") or 0)
    per_crit_quota = int(cfg.get("per_target_critical_quota") or 0)

    eff_min_active = int(math.ceil(per_min_active * scale)) if per_min_active > 0 else 0
    eff_min_quota = int(math.ceil(per_min_quota * scale)) if per_min_quota > 0 else 0

    total_q = int(summary.get("total_quota") or 0) + carry_quota
    total_active = int(summary.get("total_active") or 0) + carry_active
    min_total_q = int(cfg.get("min_total_quota") or 0)
    target_total_q = max(min_total_q, int(cfg.get("target_total_quota") or 0))
    min_total_a = int(cfg.get("min_total_active") or 0)
    target_total_a = max(min_total_a, int(cfg.get("target_total_active") or 0))

    low = False
    critical = False
    reasons: list[str] = []

    need_from_total_q = 0
    if min_total_q > 0 and total_q < min_total_q:
        low = True
        reasons.append(f"total_quota_low({total_q}<{min_total_q})")
        need_from_total_q = int(math.ceil(max(0, target_total_q - total_q) / qpa))
        if total_q < int(min_total_q * 0.75):
            critical = True

    need_from_total_a = 0
    if min_total_a > 0 and total_active < min_total_a:
        low = True
        reasons.append(f"total_active_low({total_active}<{min_total_a})")
        need_from_total_a = max(0, target_total_a - total_active)
        if total_active < int(min_total_a * 0.75):
            critical = True

    per_target_need_sum = 0
    fail_trig = max(0, int(cfg.get("fail_trigger_delta_calls") or 0))
    min_sr = float(cfg.get("fail_trigger_min_success_rate") or 0.0)
    switch_trig = max(0, int(cfg.get("switch_trigger_delta_calls") or 0))
    fail_bonus = max(0, int(cfg.get("failure_bonus_accounts") or 60))

    for r in rows:
        if not r.get("ok"):
            continue
        name = str(r.get("name") or r.get("target_id") or "pool")
        active = int(r.get("active") or 0)
        quota = int(r.get("total_quota") or 0)
        pool_need_a = 0
        pool_need_q = 0
        pool_need_fail = 0

        if eff_min_active > 0 and active < eff_min_active:
            low = True
            pool_need_a = eff_min_active - active
            reasons.append(f"per_target_low_active:{name}({active}<{eff_min_active})")
        if per_crit_active > 0 and active < per_crit_active:
            low = True
            critical = True
            pool_need_a = max(pool_need_a, max(eff_min_active, per_crit_active) - active)
            reasons.append(f"per_target_critical_active:{name}({active}<{per_crit_active})")

        if eff_min_quota > 0 and quota < eff_min_quota:
            low = True
            pool_need_q = int(math.ceil((eff_min_quota - quota) / qpa))
            reasons.append(f"per_target_low_quota:{name}({quota}<{eff_min_quota})")
        if per_crit_quota > 0 and quota < per_crit_quota:
            low = True
            critical = True
            pool_need_q = max(
                pool_need_q,
                int(math.ceil((max(eff_min_quota, per_crit_quota) - quota) / qpa)),
            )
            reasons.append(f"per_target_critical_quota:{name}({quota}<{per_crit_quota})")

        # 失败驱动补号：近 5 分钟新增失败 / 当前小时成功率跌破阈值 / 高频切号预警
        f_delta = int(r.get("recent_failed_delta") or 0)
        s_delta = int(r.get("recent_switch_delta") or 0)
        curr_total = int(r.get("curr_hour_total_calls") or 0)
        curr_fail = int(r.get("curr_hour_failed_calls") or 0)
        curr_sr_raw = r.get("curr_hour_success_rate")
        curr_sr = float(curr_sr_raw) if curr_sr_raw is not None else 100.0

        if fail_trig > 0 and f_delta >= fail_trig:
            low = True
            critical = True
            pool_need_fail = max(pool_need_fail, fail_bonus, f_delta * 3)
            reasons.append(f"per_target_recent_failures:{name}(+{f_delta}/5m,sr={curr_sr:.1f}%)")
        elif min_sr > 0 and curr_total >= 20 and curr_sr < min_sr and (f_delta > 0 or curr_fail >= max(3, fail_trig)):
            low = True
            critical = True
            pool_need_fail = max(pool_need_fail, fail_bonus)
            reasons.append(f"per_target_low_success_rate:{name}(sr={curr_sr:.1f}%<{min_sr:.1f}%,fail={curr_fail})")

        if switch_trig > 0 and s_delta >= switch_trig:
            low = True
            pool_need_fail = max(pool_need_fail, max(30, fail_bonus // 2))
            reasons.append(f"per_target_high_switches:{name}(+{s_delta}/5m)")

        per_target_need_sum += max(pool_need_a, pool_need_q, pool_need_fail)

    if confirmed_degraded_count > 0:
        if low:
            critical = True
        if scale > 1.0 and low:
            reasons.append(f"degraded_compensation({confirmed_degraded_count}/{target_count},scale={scale:.2f}x)")

    needed_accounts = max(need_from_total_q, need_from_total_a, per_target_need_sum) if low else 0
    return {
        "low": low,
        "critical": critical,
        "trigger_reasons": reasons,
        "needed_accounts": needed_accounts,
        "degraded_scale": round(scale, 3),
        "confirmed_degraded_count": confirmed_degraded_count,
        "transient_blip_count": transient_blip_count,
        "effective_total_active": total_active,
        "effective_total_quota": total_q,
        "effective_per_target_min_active": eff_min_active,
        "effective_per_target_min_quota": eff_min_quota,
    }


def _targets_critical(rows: list[dict], cfg: dict) -> bool:
    """兼容旧调用名：任意健康池低于危急配额或危急有效号。"""
    crit_q = int(cfg.get("per_target_critical_quota") or 0)
    crit_a = int(cfg.get("per_target_critical_active") or cfg.get("per_target_min_active") or 0)
    if crit_q <= 0 and crit_a <= 0:
        return False
    for r in rows:
        if not r.get("ok"):
            continue
        if crit_q > 0 and int(r.get("total_quota") or 0) < crit_q:
            return True
        if crit_a > 0 and int(r.get("active") or 0) < crit_a:
            return True
    return False


class QuotaGuardController:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._thread: Optional[threading.Thread] = None
        self._finish_thread: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._wakeup = threading.Event()
        self._last_tick_at: float = 0.0
        self._last_batch_at: float = 0.0
        self._guard_batch_active = False
        self._batch_started_at: float = 0.0
        self._batch_target: int = 0
        self._batch_progress: dict[str, Any] = {}
        self._last_snapshot: dict[str, Any] = {}
        self._last_action = ""
        self._last_error = ""
        self._last_trigger_reasons: list[str] = []
        self._last_stall_reason = ""
        self._last_stall_at: float = 0.0
        self._target_fail_streaks: dict[int, dict[str, Any]] = {}
        self._last_healthy_rows: dict[int, dict[str, Any]] = {}
        self._consecutive_zero_ok_batches: int = 0
        self._consecutive_push_fail_batches: int = 0
        self._last_push_stats: dict[str, Any] = {}

    def _build_degraded_list_locked(self) -> list[dict[str, Any]]:
        out = [
            {
                "target_id": tid,
                "name": info.get("name"),
                "consecutive_failures": info.get("streak", 1),
                "confirmed": int(info.get("streak", 1)) >= 2,
                "since": info.get("since"),
                "last_seen": info.get("last_seen"),
                "error": info.get("error", ""),
            }
            for tid, info in sorted(self._target_fail_streaks.items())
        ]
        return out

    def _build_alerts(
        self,
        cfg: dict[str, Any],
        pool_available: Optional[int],
        degraded: list[dict[str, Any]],
        summary: dict[str, Any],
    ) -> list[dict[str, Any]]:
        alerts: list[dict[str, Any]] = []
        avail = int(pool_available or 0)
        reserve = int(cfg.get("min_mail_reserve") or 0)
        min_batch = int(cfg.get("min_trigger_batch") or 15)
        usable = max(0, avail - reserve)
        warn_margin = max(200, min_batch * 5)

        if usable < min_batch:
            alerts.append({
                "code": "mail_pool_exhausted",
                "level": "critical",
                "message": f"可用邮箱 {avail} 低于安全水位（预留 {reserve} + 最小批次 {min_batch}），无法继续自动补号",
                "available": avail,
                "reserve": reserve,
            })
        elif usable < warn_margin:
            alerts.append({
                "code": "mail_pool_low",
                "level": "warning",
                "message": f"可用邮箱偏低（available={avail}, reserve={reserve}, usable={usable}），请及时补充",
                "available": avail,
                "reserve": reserve,
            })

        target_count = int(summary.get("target_count") or 0)
        ok_count = int(summary.get("ok_count") or 0)
        if target_count > 0 and ok_count == 0:
            alerts.append({
                "code": "all_targets_unreachable",
                "level": "critical",
                "message": f"全部 {target_count} 个推送号池探活失败",
            })

        for d in degraded:
            streak = int(d.get("consecutive_failures") or 1)
            alerts.append({
                "code": "target_degraded",
                "level": "critical" if streak >= 2 else "warning",
                "target_id": d.get("target_id"),
                "name": d.get("name"),
                "consecutive_failures": streak,
                "message": f"{d.get('name')} 连续 {streak} 次探活异常（已屏蔽推号）: {str(d.get('error') or '')[:120]}",
            })

        breakers = pool_balance.get_breaker_status()
        for tid, binfo in breakers.items():
            alerts.append({
                "code": "target_push_circuit_open",
                "level": "warning",
                "target_id": tid,
                "message": f"目标 #{tid} 连续推池失败 {binfo.get('fail_streak')} 次，熔断剩余 {binfo.get('remaining_seconds')}s",
            })

        with self._lock:
            push_fail_batches = self._consecutive_push_fail_batches
            zero_ok_batches = self._consecutive_zero_ok_batches
            stall_reason = self._last_stall_reason
            stall_at = self._last_stall_at

        if push_fail_batches >= 2:
            alerts.append({
                "code": "consecutive_push_failures",
                "level": "critical" if push_fail_batches >= 3 else "warning",
                "batches": push_fail_batches,
                "message": f"连续 {push_fail_batches} 批推池失败，已自动拉长冷却避免空转烧号",
            })

        if zero_ok_batches >= 2:
            alerts.append({
                "code": "consecutive_zero_ok_batches",
                "level": "critical" if zero_ok_batches >= 3 else "warning",
                "batches": zero_ok_batches,
                "message": f"连续 {zero_ok_batches} 批零注册成功，已自动退避并等待上游恢复",
            })

        if stall_reason and stall_at > 0 and (time.time() - stall_at) < 1800:
            alerts.append({
                "code": "recent_batch_stall_recovered",
                "level": "warning",
                "reason": stall_reason,
                "at": stall_at,
                "message": f"近期批次触发自愈止损（{stall_reason}），状态机已自动释放",
            })

        # 实时业务失败与宿主机内存限流（MEMORY_SHED 503）告警
        cached_rows, _, _ = get_cached_probe()
        fail_trig = max(1, int(cfg.get("fail_trigger_delta_calls") or 3))
        min_sr = float(cfg.get("fail_trigger_min_success_rate") or 97.0)
        for r in cached_rows:
            if not r.get("ok"):
                continue
            name = r.get("name")
            tid = r.get("target_id")
            mem_pct = float(r.get("memory_percent") or 0.0)
            act_req = int(r.get("active_requests") or 0)
            f_delta = int(r.get("recent_failed_delta") or 0)
            curr_total = int(r.get("curr_hour_total_calls") or 0)
            curr_fail = int(r.get("curr_hour_failed_calls") or 0)
            curr_sr = float(r.get("curr_hour_success_rate") if r.get("curr_hour_success_rate") is not None else 100.0)
            if mem_pct >= 88.0:
                alerts.append({
                    "code": "pool_memory_shedding",
                    "level": "critical" if mem_pct >= 90.0 else "warning",
                    "target_id": tid,
                    "name": name,
                    "memory_percent": mem_pct,
                    "active_requests": act_req,
                    "message": (
                        f"{name} 宿主机内存 {mem_pct:.1f}% ≥ 88%（active_requests={act_req}），"
                        "接近 MEMORY_SHED 90% 限流线，建议关注或重启该池容器"
                    ),
                })
            zombie = int(r.get("zombie_active") or 0)
            if zombie >= 200:
                alerts.append({
                    "code": "pool_zombie_accounts_high",
                    "level": "warning",
                    "target_id": tid,
                    "name": name,
                    "zombie_active": zombie,
                    "selectable_active": int(r.get("active") or 0),
                    "raw_active": int(r.get("raw_active") or 0),
                    "message": (
                        f"{name} 存在 {zombie} 个不可调度僵尸正常号（真实可用 {int(r.get('active') or 0)} / 账面 {int(r.get('raw_active') or 0)}），"
                        "巡检已自动按真实可用水位补号"
                    ),
                })
            if f_delta >= fail_trig or (curr_total >= 20 and curr_sr < min_sr and curr_fail >= fail_trig):
                alerts.append({
                    "code": "pool_high_failure_rate",
                    "level": "critical",
                    "target_id": tid,
                    "name": name,
                    "recent_failed_delta": f_delta,
                    "curr_hour_failed_calls": curr_fail,
                    "curr_hour_success_rate": curr_sr,
                    "message": (
                        f"{name} 近期业务失败偏高（近5分钟+{f_delta}，本小时成功率 {curr_sr:.1f}% / 失败 {curr_fail}），已触发优先补号"
                    ),
                })

        # 代理厂商级熔断告警（如 ZooProxy 被封 IP / 欠费拒接，自动切至 IPWO 兜底）
        try:
            from proxy_balance import get_balancer
            vc = get_balancer().vendor_circuit_snapshot()
            open_list = [(p, info) for p, info in vc.items() if info.get("open")]
            all_tripped = len(open_list) >= 2
            for prov, info in open_list:
                rem_s = int(info.get("remaining_s") or 0)
                err_txt = str(info.get("last_error") or "")[:120]
                fallback_hint = (
                    "所有代理商均已熔断，请检查代理余额/IP 白名单"
                    if all_tripped
                    else "已自动停打该网关并切换备选代理商（IPWO）继续补号，冷却后自动单探针探测恢复"
                )
                alerts.append({
                    "code": "proxy_vendor_circuit_open",
                    "level": "critical" if all_tripped else "warning",
                    "provider": prov,
                    "remaining_s": rem_s,
                    "trip_count": int(info.get("trip_count") or 0),
                    "message": f"代理商 {prov} 已熔断（剩余 {rem_s}s，原因：{err_txt}）；{fallback_hint}",
                })
        except Exception:
            pass

        return alerts

    def status(self) -> dict[str, Any]:
        cfg = get_config()
        auto = AUTO_LOOP.status()
        _, cached_summary, cache_age = get_cached_probe()
        now = time.time()
        with self._lock:
            degraded = self._build_degraded_list_locked()
            last_tick_age = round(max(0.0, now - self._last_tick_at), 2) if self._last_tick_at > 0 else None
            pool_avail = db.count_active_mail_available()
            summary = cached_summary or (self._last_snapshot.get("summary") or {})
            alerts = self._build_alerts(cfg, pool_avail, degraded, summary)
            return {
                "config": cfg,
                "enabled": cfg["enabled"],
                "thread_alive": bool(self._thread and self._thread.is_alive()),
                "last_tick_at": self._last_tick_at,
                "last_tick_age_seconds": last_tick_age,
                "last_batch_at": self._last_batch_at,
                "guard_batch_active": self._guard_batch_active,
                "batch_progress": dict(self._batch_progress) if self._guard_batch_active else {},
                "last_snapshot": self._last_snapshot,
                "cache_age_seconds": cache_age,
                "last_action": self._last_action,
                "last_error": self._last_error,
                "trigger_reasons": list(self._last_trigger_reasons),
                "degraded_targets": degraded,
                "alerts": alerts,
                "consecutive_zero_ok_batches": self._consecutive_zero_ok_batches,
                "consecutive_push_fail_batches": self._consecutive_push_fail_batches,
                "last_push_stats": dict(self._last_push_stats),
                "auto_state": auto.get("state"),
                "pool_available": pool_avail,
            }

    def notify_config_changed(self) -> None:
        """配置修改后立即唤醒巡检线程，不等当前周期结束。"""
        self._wakeup.set()

    def ensure_thread(self) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._stop.clear()
            self._wakeup.clear()
            self._thread = threading.Thread(
                target=self._loop, daemon=True, name="quota-guard"
            )
            self._thread.start()
            logger.info("quota_guard 后台线程已启动（将立即执行首轮巡检）")

    def shutdown(self) -> None:
        self._stop.set()
        self._wakeup.set()

    def run_once(self, *, sync: bool = False) -> dict[str, Any]:
        if sync:
            return self._tick(manual=True)
        threading.Thread(
            target=self._safe_manual_tick,
            daemon=True,
            name="quota-guard-once",
        ).start()
        return {"ok": True, "scheduled": True, "reason": "tick_started"}

    def _safe_manual_tick(self) -> None:
        try:
            self._tick(manual=True)
        except Exception as exc:
            logger.exception("quota_guard 手动巡检异常: %s", exc)
            with self._lock:
                self._last_error = str(exc)[:500]
                self._last_action = "tick_exception"

    def _wait_interruptible(self, seconds: float) -> bool:
        """等待指定秒数；若 _stop 触发返回 True，若 _wakeup 触发则提前返回 False。"""
        deadline = time.time() + max(1.0, float(seconds))
        while not self._stop.is_set():
            if self._wakeup.is_set():
                self._wakeup.clear()
                return False
            remaining = deadline - time.time()
            if remaining <= 0:
                return False
            self._wakeup.wait(timeout=min(1.0, remaining))
        return True

    def _loop(self) -> None:
        """后台巡检主循环：启动即首检、异常免疫、配置变更秒级唤醒。"""
        while not self._stop.is_set():
            wait = 60
            try:
                self._tick(manual=False)
                cfg_after = get_config()
                if cfg_after["enabled"]:
                    wait = max(30, int(cfg_after.get("interval_seconds") or 60))
                else:
                    # 即使关闭自动补号，仍维持 60s 内心跳与探活缓存，避免接口/watchdog 误判僵死
                    wait = min(60, max(30, int(cfg_after.get("interval_seconds") or 60)))
            except Exception as exc:
                logger.exception("quota_guard 巡检周期异常（线程继续存活）: %s", exc)
                with self._lock:
                    self._last_tick_at = time.time()
                    self._last_error = str(exc)[:500]
                    self._last_action = "tick_exception"
                wait = 30
            if self._wait_interruptible(wait):
                break

    def _update_degraded_targets(
        self,
        rows: list[dict[str, Any]],
        probe_at: Optional[float] = None,
    ) -> list[dict[str, Any]]:
        now = float(probe_at) if probe_at is not None else time.time()
        with self._lock:
            seen_ids: set[int] = set()
            for r in rows:
                tid = r.get("target_id")
                if tid is None:
                    continue
                tid_i = int(tid)
                seen_ids.add(tid_i)
                if r.get("ok"):
                    self._last_healthy_rows[tid_i] = {**r, "at": now}
                    if tid_i in self._target_fail_streaks:
                        logger.info("quota_guard 号池恢复健康: %s (#%s)", r.get("name"), tid_i)
                        self._target_fail_streaks.pop(tid_i, None)
                else:
                    prev = self._target_fail_streaks.get(tid_i)
                    if prev is None:
                        streak = 1
                        since = now
                        last_seen = now
                        bumped = True
                    else:
                        prev_seen = float(prev.get("last_seen") or 0)
                        since = float(prev.get("since") or now)
                        if (now - prev_seen) >= DEGRADED_STREAK_MIN_GAP_SECONDS:
                            streak = int(prev.get("streak", 1)) + 1
                            last_seen = now
                            bumped = True
                        else:
                            streak = int(prev.get("streak", 1))
                            last_seen = prev_seen
                            bumped = False
                    self._target_fail_streaks[tid_i] = {
                        "name": r.get("name"),
                        "streak": streak,
                        "since": since,
                        "last_seen": last_seen,
                        "error": str(r.get("error") or "unknown")[:240],
                    }
                    if bumped:
                        logger.warning(
                            "quota_guard 探活异常: %s (#%s) 连续失败=%s(%s) err=%s",
                            r.get("name"),
                            tid_i,
                            streak,
                            "已确认" if streak >= 2 else "瞬时待确认",
                            str(r.get("error") or "")[:120],
                        )
            for stale_tid in list(self._target_fail_streaks.keys()):
                if stale_tid not in seen_ids:
                    self._target_fail_streaks.pop(stale_tid, None)
            return self._build_degraded_list_locked()

    def _tick(self, *, manual: bool) -> dict[str, Any]:
        cfg = get_config()
        now = time.time()
        with self._lock:
            self._last_tick_at = now
        rows, summary = probe_push_targets(force=manual)
        degraded = self._update_degraded_targets(rows, probe_at=summary.get("at"))
        with self._lock:
            self._last_snapshot = {"targets": rows, "summary": summary}
            healthy_copy = {k: dict(v) for k, v in self._last_healthy_rows.items()}

        try:
            reb = pool_balance.maybe_rebalance(rows)
            if reb and reb.get("ok"):
                with self._lock:
                    self._last_action = "rebalanced_weights"
        except Exception as exc:
            logger.warning("pool_balance 拉平失败: %s", exc)

        result: dict[str, Any] = {
            "ok": True,
            "manual": manual,
            "summary": summary,
            "degraded_targets": degraded,
            "triggered": False,
            "reason": "",
            "trigger_reasons": [],
        }

        # 巡检顺带触发 VeilImage 低水位检查（仅在启用且当前邮箱来源为 icloud_relay 时生效）
        if not manual and veilimage_cdk.CONTROLLER.is_enabled():
            if (db.get_setting("mail_source", "outlook") or "outlook").strip().lower() == "icloud_relay":
                try:
                    veilimage_cdk.CONTROLLER.maybe_auto_claim(reason="quota_guard_tick")
                except Exception as exc:
                    logger.warning("quota_guard 触发 VeilImage 低水位检查失败: %s", exc)

        if not cfg["enabled"] and not manual:
            result["reason"] = "disabled"
            with self._lock:
                self._last_action = result["reason"]
                self._last_trigger_reasons = []
            return result

        if summary.get("ok_count", 0) == 0 and summary.get("target_count", 0) > 0:
            result["reason"] = "probe_failed"
            with self._lock:
                self._last_error = "; ".join(summary.get("errors") or [])[:500]
                self._last_action = result["reason"]
                self._last_trigger_reasons = []
            return result

        auto_st = AUTO_LOOP.status()
        auto_state = auto_st.get("state")

        # 状态机防死锁自检：修复 _guard_batch_active 与 _finish_thread 状态漂移
        with self._lock:
            finish_alive = bool(self._finish_thread and self._finish_thread.is_alive())
            if self._guard_batch_active and auto_state == AutoLoopState.STOPPED and not finish_alive:
                logger.warning("quota_guard 检测到 guard_batch_active 残留但 auto_loop 已停止，自动复位")
                self._guard_batch_active = False
                self._batch_progress = {}
            elif self._guard_batch_active and auto_state != AutoLoopState.STOPPED and not finish_alive:
                logger.warning("quota_guard 检测到收尾监控线程丢失，自动补挂监控线程")
                self._spawn_finish_batch(cfg, max(1, self._batch_target), self._batch_started_at or now)
                finish_alive = True
            guard_active = self._guard_batch_active

        # 空闲时顺手回收超时的遗留 in_use 邮箱
        if auto_state == AutoLoopState.STOPPED and not guard_active:
            try:
                rel = db.release_stale_in_use(stale_seconds=1800)
                if rel > 0:
                    logger.info("quota_guard 空闲巡检回收 %s 个超时 in_use 邮箱", rel)
            except Exception:
                pass

        if auto_state in (AutoLoopState.RUNNING, AutoLoopState.PAUSED) and not guard_active:
            result["reason"] = "auto_busy"
            with self._lock:
                self._last_action = result["reason"]
            return result

        if guard_active and auto_state != AutoLoopState.STOPPED:
            result["reason"] = "guard_waiting_auto"
            with self._lock:
                self._last_action = result["reason"]
            return result
        if finish_alive:
            result["reason"] = "guard_finishing_push"
            with self._lock:
                self._last_action = result["reason"]
            return result

        # 多维缺口判定（传入最近健康快照以屏蔽单次 8s 瞬时抖动）
        decision = evaluate_deficit(rows, summary, cfg, degraded, last_healthy_rows=healthy_copy)
        result["decision"] = decision
        result["trigger_reasons"] = list(decision["trigger_reasons"])
        with self._lock:
            self._last_trigger_reasons = list(decision["trigger_reasons"])

        if not decision["low"]:
            result["reason"] = "quota_sufficient"
            with self._lock:
                self._last_action = result["reason"]
            return result

        # 冷却判定（危急走危急冷却；连续零成功/连续推池失败自动退避防空转烧号）
        since_batch = time.time() - self._last_batch_at
        cooldown_s = int(cfg["batch_cooldown_seconds"])
        if decision["critical"]:
            cooldown_s = min(cooldown_s, int(cfg.get("critical_batch_cooldown_seconds") or 0))
        with self._lock:
            zero_ok_streak = self._consecutive_zero_ok_batches
            push_fail_streak = self._consecutive_push_fail_batches
        if push_fail_streak >= 3:
            cooldown_s = max(cooldown_s, 600)
        elif zero_ok_streak >= 3:
            cooldown_s = max(cooldown_s, min(900, 180 * (zero_ok_streak - 1)))

        if not manual and self._last_batch_at > 0 and since_batch < cooldown_s:
            result["reason"] = "batch_cooldown"
            result["cooldown_remaining_s"] = int(math.ceil(cooldown_s - since_batch))
            result["critical"] = bool(decision["critical"])
            with self._lock:
                self._last_action = result["reason"]
            return result

        available = db.count_active_mail_available()
        usable = max(0, available - cfg["min_mail_reserve"])
        if usable < cfg["min_trigger_batch"] and veilimage_cdk.CONTROLLER.is_enabled():
            if (db.get_setting("mail_source", "outlook") or "outlook").strip().lower() == "icloud_relay":
                try:
                    veilimage_cdk.CONTROLLER.maybe_auto_claim(
                        reason="quota_guard_refill",
                        min_needed=cfg["min_mail_reserve"] + cfg["min_trigger_batch"],
                    )
                    available = db.count_active_mail_available()
                    usable = max(0, available - cfg["min_mail_reserve"])
                except Exception as exc:
                    logger.warning("quota_guard 补号前触发 VeilImage 补邮箱失败: %s", exc)
        if usable < cfg["min_trigger_batch"]:
            result["reason"] = "insufficient_mail"
            result["mail_available"] = available
            with self._lock:
                self._last_action = result["reason"]
            return result

        needed_accounts = max(cfg["min_trigger_batch"], int(decision["needed_accounts"] or 0))
        batch = min(cfg["max_batch_size"], usable, needed_accounts)
        if batch < cfg["min_trigger_batch"]:
            result["reason"] = "batch_too_small"
            with self._lock:
                self._last_action = result["reason"]
            return result

        # 补号前若健康池权重尚未反映当前缺口，立刻拉平一次（不阻塞 SSH，只读缓存）
        try:
            pool_balance.rebalance_push_weights(rows, refresh_traffic=False)
        except Exception as exc:
            logger.warning("quota_guard 启动前快速拉平权重失败: %s", exc)

        options = _default_auto_options(cfg)
        options["target_count"] = batch
        batch_started_at = time.time()
        with self._lock:
            self._guard_batch_active = True
            self._batch_started_at = batch_started_at
            self._batch_target = batch
            self._batch_progress = {
                "started_at": batch_started_at,
                "target": batch,
                "registered_ok": 0,
                "registered_fail": 0,
                "last_progress_at": batch_started_at,
                "paused_since": 0.0,
            }
        logger.info(
            "quota_guard 触发补号 batch=%s critical=%s concurrency=%s total_active=%s total_quota=%s reasons=%s",
            batch,
            decision["critical"],
            options.get("concurrency"),
            summary.get("total_active"),
            summary.get("total_quota"),
            decision["trigger_reasons"],
        )
        start = AUTO_LOOP.start(options)
        if not start.get("ok"):
            with self._lock:
                self._guard_batch_active = False
                self._batch_progress = {}
                self._last_error = str(start.get("error") or "")[:500]
                self._last_action = "auto_start_failed"
            result["ok"] = False
            result["reason"] = "auto_start_failed"
            result["error"] = start.get("error")
            return result

        result["triggered"] = True
        result["batch"] = batch
        result["critical"] = bool(decision["critical"])
        with self._lock:
            self._last_batch_at = batch_started_at
            self._last_action = f"started_batch_{batch}"
        if manual:
            return self._wait_auto_finish(cfg, result, batch, batch_started_at)
        self._spawn_finish_batch(cfg, batch, batch_started_at)
        result["reason"] = "batch_started_async"
        return result

    def _spawn_finish_batch(self, cfg: dict, batch: int, batch_started_at: float) -> None:
        if self._finish_thread and self._finish_thread.is_alive():
            return

        def _runner() -> None:
            try:
                self._wait_auto_finish(cfg, {}, batch, batch_started_at)
            except Exception as exc:
                logger.exception("quota_guard 批后收尾失败: %s", exc)
                with self._lock:
                    self._guard_batch_active = False
                    self._batch_progress = {}
                    self._last_error = str(exc)[:500]
                    self._last_action = "finish_failed"

        self._finish_thread = threading.Thread(
            target=_runner,
            daemon=True,
            name="quota-guard-finish",
        )
        self._finish_thread.start()

    def _stop_auto_and_wait(self, reason: str, wait_seconds: float = 15.0) -> None:
        logger.warning("quota_guard 触发自愈止损停止 auto_loop: %s", reason)
        try:
            AUTO_LOOP.stop()
        except Exception as exc:
            logger.warning("quota_guard 调用 AUTO_LOOP.stop 异常: %s", exc)
        end = time.time() + max(1.0, wait_seconds)
        while time.time() < end and not self._stop.is_set():
            if AUTO_LOOP.status().get("state") == AutoLoopState.STOPPED:
                break
            time.sleep(0.5)

    def _wait_auto_finish(
        self,
        cfg: dict[str, Any],
        result: dict[str, Any],
        batch: int,
        batch_started_at: float,
    ) -> dict[str, Any]:
        deadline = time.time() + max(900, batch_timeout_estimate(cfg, batch))
        stall_timeout = max(120, int(cfg.get("stall_timeout_seconds") or 420))
        paused_timeout = max(60, int(cfg.get("paused_timeout_seconds") or 240))
        min_reserve = int(cfg.get("min_mail_reserve") or 0)

        last_reg_ok = 0
        last_progress_at = time.time()
        paused_since = 0.0
        empty_mail_since = 0.0
        stall_reason = ""

        try:
            while not self._stop.is_set():
                now = time.time()
                st = AUTO_LOOP.status()
                state = st.get("state")
                reg_ok = int(st.get("registered_ok") or 0)
                reg_fail = int(st.get("registered_fail") or 0)
                workers = st.get("workers") or []
                avail = int(
                    st.get("active_mail_available")
                    if st.get("active_mail_available") is not None
                    else ((st.get("pool_stats") or {}).get("available") or 0)
                )

                if reg_ok > last_reg_ok:
                    last_reg_ok = reg_ok
                    last_progress_at = now

                with self._lock:
                    self._batch_progress = {
                        "started_at": batch_started_at,
                        "target": batch,
                        "registered_ok": reg_ok,
                        "registered_fail": reg_fail,
                        "active_workers": len(workers),
                        "auto_state": state,
                        "last_progress_at": last_progress_at,
                        "paused_since": paused_since,
                    }

                if state == AutoLoopState.STOPPED:
                    break

                if now >= deadline:
                    stall_reason = "batch_deadline_exceeded"
                    self._stop_auto_and_wait(stall_reason)
                    break

                if state == AutoLoopState.PAUSED:
                    if paused_since <= 0:
                        paused_since = now
                    break_msg = str(st.get("last_break_reason") or "")
                    is_fatal_pause = "不自动恢复" in break_msg
                    limit_s = min(paused_timeout, 30) if is_fatal_pause else paused_timeout
                    if (now - paused_since) >= limit_s:
                        stall_reason = (
                            f"fatal_paused({break_msg[:80]})"
                            if is_fatal_pause
                            else f"paused_timeout({int(now - paused_since)}s)"
                        )
                        self._stop_auto_and_wait(stall_reason)
                        break
                else:
                    paused_since = 0.0

                if avail <= min_reserve and len(workers) == 0:
                    if veilimage_cdk.CONTROLLER.is_enabled() and (db.get_setting("mail_source", "outlook") or "outlook").strip().lower() == "icloud_relay":
                        try:
                            rep = veilimage_cdk.CONTROLLER.maybe_auto_claim(
                                reason="quota_guard_batch_refill",
                                min_needed=min_reserve + int(cfg.get("min_trigger_batch") or 1),
                            )
                            if rep.get("ok") and (rep.get("inserted", 0) > 0 or rep.get("updated", 0) > 0):
                                empty_mail_since = 0.0
                        except Exception:
                            pass
                    if empty_mail_since <= 0 and avail <= min_reserve:
                        empty_mail_since = now
                    elif (now - empty_mail_since) >= 20:
                        stall_reason = f"mail_reserve_reached(available={avail},reserve={min_reserve})"
                        self._stop_auto_and_wait(stall_reason)
                        break
                else:
                    empty_mail_since = 0.0

                if (now - last_progress_at) >= stall_timeout:
                    stall_reason = f"no_progress_timeout({int(now - last_progress_at)}s,ok={reg_ok}/{batch})"
                    self._stop_auto_and_wait(stall_reason)
                    break

                if self._stop.wait(5):
                    break

            st = AUTO_LOOP.status()
            reg_ok = int(st.get("registered_ok") or 0)
            result["auto_result"] = {
                "ok": reg_ok,
                "fail": st.get("registered_fail"),
                "state": st.get("state"),
                "stall_reason": stall_reason,
            }

            if stall_reason:
                with self._lock:
                    self._last_stall_reason = stall_reason
                    self._last_stall_at = time.time()
                    self._last_error = stall_reason[:500]

            with self._lock:
                if reg_ok > 0:
                    self._consecutive_zero_ok_batches = 0
                else:
                    self._consecutive_zero_ok_batches += 1

            # 边注边推后仍做一次轻量批尾兜底，补推本批或近期任何瞬时失败的 pending 账号
            push_flush: dict[str, int] = {"attempted": 0, "succeeded": 0, "failed": 0, "aborted": 0}
            if cfg.get("push_after_batch"):
                push_limit = min(
                    int(cfg["push_limit"]),
                    int(cfg.get("push_cap_per_batch") or 150),
                )
                push_flush = _flush_deferred_push(
                    push_limit,
                    min_created_at=min(batch_started_at - 3600.0, time.time() - 86400.0),
                )
                result["push"] = push_flush

            push_stats = {}
            try:
                push_stats = db.count_recent_push_results(batch_started_at - 5.0)
            except Exception:
                push_stats = {}

            pushed_ok = int(push_stats.get("pushed_ok") or 0) + int(push_flush.get("succeeded") or 0)
            pushed_fail = int(push_stats.get("pushed_fail") or 0) + int(push_flush.get("failed") or 0)
            with self._lock:
                self._last_push_stats = {
                    **push_stats,
                    "flush": push_flush,
                    "batch_started_at": batch_started_at,
                }
                if pushed_ok > 0:
                    self._consecutive_push_fail_batches = 0
                elif (reg_ok >= 5 and pushed_fail >= 5) or (push_flush.get("aborted") and push_flush.get("failed", 0) >= 5):
                    self._consecutive_push_fail_batches += 1

                if stall_reason:
                    self._last_action = f"recovered_{stall_reason[:60]}"
                elif push_flush.get("attempted", 0) > 0:
                    self._last_action = (
                        f"batch_done_ok={reg_ok}_flushed={push_flush['succeeded']}/{push_flush['attempted']}"
                    )
                else:
                    self._last_action = f"batch_done_ok={reg_ok}_inline_pushed={push_stats.get('pushed_ok', 0)}"

            try:
                rows2, summary2 = probe_push_targets()
                self._update_degraded_targets(rows2, probe_at=summary2.get("at"))
                result["summary_after"] = summary2
                with self._lock:
                    self._last_snapshot = {
                        "targets": rows2,
                        "summary": summary2,
                        "summary_after": summary2,
                    }
                pool_balance.maybe_rebalance(rows2)
            except Exception as exc:
                logger.warning("quota_guard 批后 probe 失败: %s", exc)
            return result
        finally:
            with self._lock:
                self._guard_batch_active = False
                self._batch_progress = {}
                self._last_batch_at = time.time()
            _trim_memory()


def batch_timeout_estimate(cfg: dict[str, Any], batch: Optional[int] = None) -> int:
    """粗估单批最长等待（秒）。"""
    n = max(1, int(batch or cfg.get("max_batch_size") or 100))
    return n * 45 + 600


CONTROLLER = QuotaGuardController()
