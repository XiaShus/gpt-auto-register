"""按网关流量与有效「正常」号数量，拉平五池推送权重并定向补缺。

设计原则：
  - 有效号以 chatgpt2api dashboard 的 active（status=正常）为准；total_quota 含大量限流/死号假象。
  - 热路径 pick_push_target() 严禁同步 SSH 或网络请求，仅读内存/DB 缓存，微秒级返回。
  - 流量占比仅在后台定时 rebalance（带 TTL，默认 30 分钟）刷新，失败自动退避回落缓存。
  - 绝不向探活失败（ok=False）或连续推池熔断中的坏池推送新号。
  - 缺口池（active < pin_below_active 或 deficit > 20）严格优先吃满新号；富余池权重压至 min_push_weight。
"""
from __future__ import annotations

import json
import logging
import math
import random
import subprocess
import threading
import time
from typing import Any, Optional

from . import db

logger = logging.getLogger("pool_balance")

SETTING_PREFIX = "pool_balance_"

# push_targets.id → new-api channels.id（与 AGENTS.md 一致）
TARGET_CHANNEL: dict[int, int] = {
    9: 28,
    10: 36,
    11: 35,
    12: 37,
    13: 43,
    14: 48,
    15: 49,
}

# 2026-12-04 7池默认流量占比回落
_DEFAULT_TRAFFIC: dict[int, float] = {
    28: 0.156,
    35: 0.140,
    36: 0.144,
    37: 0.149,
    43: 0.125,
    48: 0.143,
    49: 0.143,
}

_LOCK = threading.RLock()
_PROBE_CACHE: list[dict[str, Any]] = []
_PROBE_AT: float = 0.0
_TRAFFIC_CACHE: dict[int, float] = {}
_TRAFFIC_AT: float = 0.0
_TRAFFIC_LAST_ATTEMPT_AT: float = 0.0
_LOCAL_PUSH_DELTA: dict[int, int] = {}
_PUSH_FAIL_STREAKS: dict[int, int] = {}
_PUSH_BREAKER_UNTIL: dict[int, float] = {}
_RR_IDX: int = 0


def reset_runtime_state() -> None:
    """清空进程内缓存（供单元测试或显式重置使用）。"""
    global _PROBE_CACHE, _PROBE_AT, _TRAFFIC_CACHE, _TRAFFIC_AT
    global _TRAFFIC_LAST_ATTEMPT_AT, _RR_IDX
    with _LOCK:
        _PROBE_CACHE = []
        _PROBE_AT = 0.0
        _TRAFFIC_CACHE = {}
        _TRAFFIC_AT = 0.0
        _TRAFFIC_LAST_ATTEMPT_AT = 0.0
        _LOCAL_PUSH_DELTA.clear()
        _PUSH_FAIL_STREAKS.clear()
        _PUSH_BREAKER_UNTIL.clear()
        _RR_IDX = 0


def _get_bool(key: str, default: bool = True) -> bool:
    raw = db.get_setting(SETTING_PREFIX + key, "1" if default else "0")
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


def _get_int(key: str, default: int) -> int:
    try:
        return int(db.get_setting(SETTING_PREFIX + key, str(default)) or default)
    except (TypeError, ValueError):
        return default


def get_config() -> dict[str, Any]:
    return {
        "enabled": _get_bool("enabled", True),
        "rebalance_interval_seconds": max(60, _get_int("rebalance_interval_seconds", 300)),
        "traffic_ttl_seconds": max(300, _get_int("traffic_ttl_seconds", 1800)),
        "pin_below_active": max(0, _get_int("pin_below_active", 900)),
        "surplus_active": max(0, _get_int("surplus_active", 1300)),
        "min_push_weight": max(1, _get_int("min_push_weight", 1)),
        "max_push_weight": max(1, min(100, _get_int("max_push_weight", 100))),
        "push_fail_breaker_threshold": max(1, _get_int("push_fail_breaker_threshold", 3)),
        "push_fail_breaker_seconds": max(30, _get_int("push_fail_breaker_seconds", 120)),
    }


def save_config(data: dict[str, Any]) -> dict[str, Any]:
    mapping = {
        "enabled": lambda v: "1" if v else "0",
        "rebalance_interval_seconds": lambda v: str(max(60, int(v))),
        "traffic_ttl_seconds": lambda v: str(max(300, int(v))),
        "pin_below_active": lambda v: str(max(0, int(v))),
        "surplus_active": lambda v: str(max(0, int(v))),
        "min_push_weight": lambda v: str(max(1, min(100, int(v)))),
        "max_push_weight": lambda v: str(max(1, min(100, int(v)))),
        "push_fail_breaker_threshold": lambda v: str(max(1, int(v))),
        "push_fail_breaker_seconds": lambda v: str(max(30, int(v))),
    }
    for key, coerce in mapping.items():
        if key not in data or data[key] is None:
            continue
        db.set_setting(SETTING_PREFIX + key, coerce(data[key]))
    return get_config()


def cache_probe_rows(rows: list[dict], *, at: Optional[float] = None) -> None:
    """缓存最新一次探活快照，并清空乐观推送增量（已以真实探活为准）。"""
    global _PROBE_CACHE, _PROBE_AT
    ts = float(at) if at is not None else time.time()
    with _LOCK:
        _PROBE_CACHE = [dict(r) for r in rows]
        _PROBE_AT = ts
        _LOCAL_PUSH_DELTA.clear()


def get_cached_probe() -> tuple[list[dict[str, Any]], float]:
    """只读内存探活缓存，返回 (rows, timestamp)。"""
    with _LOCK:
        return [dict(r) for r in _PROBE_CACHE], _PROBE_AT


def _normalize_shares(raw: dict[int, float]) -> dict[int, float]:
    cleaned: dict[int, float] = {}
    for k, v in raw.items():
        try:
            cid = int(k)
            val = float(v)
        except (TypeError, ValueError):
            continue
        if val > 0:
            cleaned[cid] = val
    if not cleaned:
        return dict(_DEFAULT_TRAFFIC)
    total = sum(cleaned.values()) or 1.0
    return {cid: round(val / total, 6) for cid, val in cleaned.items()}


def get_cached_traffic_shares() -> tuple[dict[int, float], float]:
    """纯缓存读取流量占比（先内存、再 DB、最后默认），绝不触发 SSH。"""
    global _TRAFFIC_CACHE, _TRAFFIC_AT
    with _LOCK:
        if _TRAFFIC_CACHE:
            return dict(_TRAFFIC_CACHE), _TRAFFIC_AT

    loaded: dict[int, float] = {}
    loaded_at = 0.0
    cached = db.get_setting(SETTING_PREFIX + "traffic_json", "")
    if cached:
        try:
            data = json.loads(cached)
            if isinstance(data, dict) and data:
                loaded = _normalize_shares({int(k): float(v) for k, v in data.items()})
        except (TypeError, ValueError, json.JSONDecodeError):
            loaded = {}
    try:
        loaded_at = float(db.get_setting(SETTING_PREFIX + "traffic_at", "0") or 0)
    except (TypeError, ValueError):
        loaded_at = 0.0

    if not loaded:
        loaded = dict(_DEFAULT_TRAFFIC)
    with _LOCK:
        if not _TRAFFIC_CACHE:
            _TRAFFIC_CACHE = dict(loaded)
            _TRAFFIC_AT = loaded_at
        return dict(_TRAFFIC_CACHE), _TRAFFIC_AT


def set_traffic_shares(shares: dict[int, float]) -> dict[int, float]:
    """手动/外部写入网关流量占比并刷新缓存。"""
    global _TRAFFIC_CACHE, _TRAFFIC_AT, _TRAFFIC_LAST_ATTEMPT_AT
    norm = _normalize_shares(shares)
    now = time.time()
    db.set_setting(SETTING_PREFIX + "traffic_json", json.dumps(norm))
    db.set_setting(SETTING_PREFIX + "traffic_at", str(now))
    with _LOCK:
        _TRAFFIC_CACHE = dict(norm)
        _TRAFFIC_AT = now
        _TRAFFIC_LAST_ATTEMPT_AT = now
    return norm


def refresh_traffic_shares_48h(
    *,
    force: bool = False,
    ttl_seconds: Optional[float] = None,
) -> dict[int, float]:
    """仅在后台 rebalance 或显式 fresh 刷新时调用：带 TTL 保护拉取 c2a-13 48h 流量占比。"""
    global _TRAFFIC_CACHE, _TRAFFIC_AT, _TRAFFIC_LAST_ATTEMPT_AT
    cfg = get_config()
    ttl = float(ttl_seconds) if ttl_seconds is not None else float(cfg["traffic_ttl_seconds"])
    cached, cached_at = get_cached_traffic_shares()
    now = time.time()
    with _LOCK:
        last_attempt = _TRAFFIC_LAST_ATTEMPT_AT
    if not force:
        if cached_at > 0 and (now - cached_at) < ttl:
            return cached
        if last_attempt > 0 and (now - last_attempt) < ttl:
            return cached

    with _LOCK:
        _TRAFFIC_LAST_ATTEMPT_AT = now

    try:
        proc = subprocess.run(
            [
                "ssh",
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                "c2a-13",
                "bash",
                "-s",
            ],
            input=(
                "set -a; . /root/123/new-api/env; set +a\n"
                "psql \"$SQL_DSN\" -tA -c \""
                "SELECT channel_id, count(*)::bigint FROM logs "
                "WHERE created_at >= extract(epoch from now() - interval '48 hours')::bigint "
                "AND channel_id IN (28,35,36,37,43) "
                "GROUP BY channel_id;\""
            ),
            capture_output=True,
            text=True,
            timeout=12,
        )
        if proc.returncode != 0:
            logger.debug("拉取 new-api 流量非零退出 rc=%s，沿用缓存", proc.returncode)
            return cached
        counts: dict[int, int] = {}
        for line in (proc.stdout or "").strip().splitlines():
            if "|" not in line:
                continue
            cid_s, cnt_s = line.split("|", 1)
            counts[int(cid_s)] = int(cnt_s)
        total = sum(counts.values())
        if total <= 0:
            return cached
        shares = _normalize_shares({cid: counts.get(cid, 0) / total for cid in TARGET_CHANNEL.values()})
        return set_traffic_shares(shares)
    except Exception as exc:
        logger.warning("拉取 new-api 流量失败，使用缓存/默认: %s", exc)
        return cached


def _fetch_traffic_shares_48h(force: bool = False) -> dict[int, float]:
    """兼容旧调用名；默认走 TTL 缓存保护。"""
    return refresh_traffic_shares_48h(force=force)


def record_push_outcome(target_id: int, ok: bool) -> None:
    """记录单次推池结果：失败回退乐观增量并累计连续失败触发短时熔断。"""
    if target_id <= 0:
        return
    cfg = get_config()
    now = time.time()
    with _LOCK:
        if ok:
            _PUSH_FAIL_STREAKS[target_id] = 0
            _PUSH_BREAKER_UNTIL.pop(target_id, None)
            return
        cur_delta = _LOCAL_PUSH_DELTA.get(target_id, 0)
        if cur_delta > 0:
            _LOCAL_PUSH_DELTA[target_id] = cur_delta - 1
        streak = _PUSH_FAIL_STREAKS.get(target_id, 0) + 1
        _PUSH_FAIL_STREAKS[target_id] = streak
        if streak >= cfg["push_fail_breaker_threshold"]:
            until = now + cfg["push_fail_breaker_seconds"]
            _PUSH_BREAKER_UNTIL[target_id] = until
            logger.warning(
                "pool_balance 目标 target_id=%s 连续推池失败 %s 次，熔断 %ss",
                target_id,
                streak,
                cfg["push_fail_breaker_seconds"],
            )


def get_breaker_status() -> dict[int, dict[str, Any]]:
    now = time.time()
    out: dict[int, dict[str, Any]] = {}
    with _LOCK:
        for tid, until in list(_PUSH_BREAKER_UNTIL.items()):
            if until > now:
                out[tid] = {
                    "fail_streak": _PUSH_FAIL_STREAKS.get(tid, 0),
                    "remaining_seconds": round(until - now, 1),
                }
            else:
                _PUSH_BREAKER_UNTIL.pop(tid, None)
    return out


def effective_service_ok(row: dict) -> bool:
    if not row.get("ok"):
        return False
    active = int(row.get("active") or 0)
    min_active = get_config()["pin_below_active"]
    return active >= min_active


def _get_guard_int(key: str, default: int = 0) -> int:
    raw = db.get_setting("quota_guard_" + key, "")
    if str(raw).strip() == "":
        return default
    try:
        return int(raw)
    except (TypeError, ValueError):
        return default


def compute_balance_plan(
    rows: list[dict],
    traffic_shares: dict[int, float],
    *,
    local_deltas: Optional[dict[int, int]] = None,
    min_active_floor: Optional[int] = None,
    per_target_min_quota: Optional[int] = None,
    quota_per_account: Optional[int] = None,
) -> list[dict[str, Any]]:
    """按健康池归一化流量份额 + 单池硬底线（active 与 quota）计算缺口与分层优先级。

    分层逻辑：
      - Tier 1（floor_breached=True）：任一单池跌破有效号底线或配额底线（与 quota_guard 触发口径完全一致），
        定向路由必须严格优先补齐这类池，杜绝「A 池触发补号、结果全推给 B/C 池」的空转。
      - Tier 2（is_needy=True, floor_breached=False）：已过硬底线，仅落后流量应占份额（deficit > 20）。
    """
    cfg = get_config()
    if min_active_floor is not None:
        floor_active = max(0, int(min_active_floor))
    else:
        floor_active = max(cfg["pin_below_active"], max(0, _get_guard_int("per_target_min_active", 0)))
    if per_target_min_quota is not None:
        floor_quota = max(0, int(per_target_min_quota))
    else:
        floor_quota = max(0, _get_guard_int("per_target_min_quota", 0))
    if quota_per_account is not None:
        qpa = max(1, int(quota_per_account))
    else:
        qpa = max(1, _get_guard_int("quota_per_account", 20))
    surplus_line = cfg["surplus_active"]
    deltas = local_deltas or {}

    healthy = [r for r in rows if r.get("ok") and r.get("target_id") is not None]
    if not healthy:
        return []

    raw_shares: dict[int, float] = {}
    for r in healthy:
        tid = int(r["target_id"])
        ch = TARGET_CHANNEL.get(tid)
        raw_shares[tid] = max(0.01, float(traffic_shares.get(ch or 0, 1.0 / len(healthy))))
    share_sum = sum(raw_shares.values()) or 1.0

    total_effective_active = sum(
        int(r.get("active") or 0) + int(deltas.get(int(r["target_id"]), 0))
        for r in healthy
    ) or 1

    plan: list[dict[str, Any]] = []
    for r in healthy:
        tid = int(r["target_id"])
        ch = TARGET_CHANNEL.get(tid)
        norm_share = raw_shares[tid] / share_sum
        probed_active = int(r.get("active") or 0)
        probed_quota = int(r.get("total_quota") or 0)
        delta = int(deltas.get(tid, 0))
        eff_active = probed_active + delta
        eff_quota = probed_quota + delta * qpa
        share_target = max(1, int(round(total_effective_active * norm_share)))
        target_active = max(floor_active, share_target) if floor_active > 0 else share_target
        active_deficit = target_active - eff_active
        share_deficit = share_target - eff_active

        active_floor_deficit = max(0, floor_active - eff_active) if floor_active > 0 else 0
        quota_deficit_accounts = (
            int(math.ceil((floor_quota - eff_quota) / qpa))
            if (floor_quota > 0 and eff_quota < floor_quota)
            else 0
        )
        # 失败/高频切号池优先补鲜号：即使账面 active 看起来不低，只要近期在报失败或大量切号，必须优先灌入新号
        fail_delta = int(r.get("recent_failed_delta") or 0)
        switch_delta = int(r.get("recent_switch_delta") or 0)
        fail_trig = max(1, _get_guard_int("fail_trigger_delta_calls", 3))
        switch_trig = max(1, _get_guard_int("switch_trigger_delta_calls", 25))
        fail_bonus_cfg = max(0, _get_guard_int("failure_bonus_accounts", 60))
        failure_urgent = (fail_delta >= fail_trig) or (switch_delta >= switch_trig)
        failure_bonus = max(0, fail_bonus_cfg - delta) if failure_urgent else 0

        floor_deficit = max(active_floor_deficit, quota_deficit_accounts, failure_bonus)
        floor_breached = floor_deficit > 0

        deficit = max(active_deficit, quota_deficit_accounts, failure_bonus)
        is_surplus = (not floor_breached) and (surplus_line > 0 and eff_active >= surplus_line and share_deficit <= 0)
        is_needy = floor_breached or ((not is_surplus) and active_deficit > 20)
        plan.append(
            {
                "target_id": tid,
                "name": r.get("name"),
                "channel_id": ch,
                "traffic_share": round(norm_share, 4),
                "active": probed_active,
                "local_delta": delta,
                "effective_active": eff_active,
                "limited": int(r.get("limited") or 0),
                "total_quota": probed_quota,
                "effective_quota": eff_quota,
                "recent_failed_delta": fail_delta,
                "recent_switch_delta": switch_delta,
                "failure_urgent": failure_urgent,
                "share_target_active": share_target,
                "target_active": target_active,
                "deficit": deficit,
                "share_deficit": share_deficit,
                "quota_deficit_accounts": quota_deficit_accounts,
                "floor_deficit": floor_deficit,
                "floor_breached": floor_breached,
                "is_needy": is_needy,
                "is_surplus": is_surplus,
            }
        )
    plan.sort(
        key=lambda x: (
            1 if x["floor_breached"] else 0,
            x["deficit"],
            x["floor_deficit"],
            -x["effective_active"],
            -x["traffic_share"],
        ),
        reverse=True,
    )
    return plan


def rebalance_push_weights(rows: list[dict], *, refresh_traffic: bool = True) -> dict[str, Any]:
    cfg = get_config()
    if not cfg["enabled"]:
        return {"ok": False, "reason": "disabled"}

    if refresh_traffic:
        traffic = refresh_traffic_shares_48h(force=False)
    else:
        traffic, _ = get_cached_traffic_shares()

    plan = compute_balance_plan(rows, traffic)
    if not plan:
        return {"ok": False, "reason": "no_probe"}

    w_min = cfg["min_push_weight"]
    w_max = cfg["max_push_weight"]
    any_floor = any(p["floor_breached"] for p in plan)
    any_needy = any(p["is_needy"] for p in plan)
    updated: list[dict[str, Any]] = []

    for p in plan:
        tid = p["target_id"]
        deficit = p["deficit"]
        if any_floor:
            if p["floor_breached"]:
                weight = min(w_max, max(65, int(round(65 + max(0, p["floor_deficit"]) * 0.25))))
            elif p["is_surplus"] or deficit <= 0:
                weight = w_min
            else:
                weight = max(w_min, min(25, int(round(10 + deficit * 0.15))))
        elif any_needy:
            if p["is_needy"]:
                weight = min(w_max, max(30, int(round(30 + max(0, deficit) * 0.2))))
            elif p["is_surplus"] or deficit <= 0:
                weight = w_min
            else:
                weight = max(w_min, min(20, int(w_min + deficit)))
        else:
            weight = max(w_min, min(w_max, int(round(p["traffic_share"] * 100))))
        db.update_push_target(tid, {"weight": weight})
        updated.append({**p, "new_weight": weight})

    # 探活失败的池压至最低权重，防止任何兜底逻辑误灌坏池
    for r in rows:
        if not r.get("ok") and r.get("target_id") is not None:
            try:
                db.update_push_target(int(r["target_id"]), {"weight": w_min})
            except Exception:
                pass

    db.set_setting(SETTING_PREFIX + "last_rebalance_at", str(time.time()))
    db.set_setting(SETTING_PREFIX + "last_plan_json", json.dumps(updated)[:8000])
    logger.info(
        "pool_balance 权重拉平完成 pin_below=%s surplus=%s items=%s",
        cfg["pin_below_active"],
        cfg["surplus_active"],
        [(u["name"], u["active"], u["deficit"], u["new_weight"]) for u in updated],
    )
    return {"ok": True, "plan": updated, "traffic_shares": traffic}


def _weighted_choice(targets: list[dict]) -> Optional[dict]:
    valid = [t for t in targets if int(t.get("weight") or 0) > 0]
    if not valid:
        return targets[0] if targets else None
    total = sum(int(t["weight"]) for t in valid)
    point = random.uniform(0, total)
    cursor = 0.0
    for target in valid:
        cursor += int(target["weight"])
        if point <= cursor:
            return target
    return valid[-1]


def pick_push_target(rows: Optional[list[dict]] = None) -> Optional[dict]:
    """热路径选推池目标：纯内存/DB 读取，绝不调 SSH；严格优先健康缺口池并避开坏池。"""
    global _RR_IDX
    cfg = get_config()
    enabled_targets = db.list_push_targets(include_disabled=False)
    if not enabled_targets:
        return None
    if not cfg["enabled"]:
        return _weighted_choice(enabled_targets)

    with _LOCK:
        probe_rows = [dict(r) for r in (rows if rows is not None else _PROBE_CACHE)]
        deltas = dict(_LOCAL_PUSH_DELTA)
    if not probe_rows:
        return _weighted_choice(enabled_targets)

    enabled_by_id = {int(t["id"]): t for t in enabled_targets}
    probed_status: dict[int, bool] = {}
    for r in probe_rows:
        if r.get("target_id") is not None:
            probed_status[int(r["target_id"])] = bool(r.get("ok"))

    now = time.time()
    with _LOCK:
        broken_ids = {tid for tid, until in _PUSH_BREAKER_UNTIL.items() if until > now}

    # 严格排除探活 ok=False 的池
    healthy_rows = [
        r
        for r in probe_rows
        if r.get("ok")
        and r.get("target_id") is not None
        and int(r["target_id"]) in enabled_by_id
    ]
    non_broken_rows = [r for r in healthy_rows if int(r["target_id"]) not in broken_ids]
    candidate_rows = non_broken_rows if non_broken_rows else healthy_rows

    if not candidate_rows:
        # 所有被探测到的 chatgpt2api 池均不可达；仅允许未在 probe 里的非 chatgpt2api 目标，绝不推向 ok=False 坏池
        non_probed = [t for t in enabled_targets if int(t["id"]) not in probed_status]
        return _weighted_choice(non_probed) if non_probed else None

    traffic, _ = get_cached_traffic_shares()
    plan = compute_balance_plan(candidate_rows, traffic, local_deltas=deltas)
    if not plan:
        return None

    floor_needy = [p for p in plan if p["floor_breached"]]
    needy = floor_needy if floor_needy else [p for p in plan if p["is_needy"]]
    picked_tid: Optional[int] = None
    picked_info: Optional[dict[str, Any]] = None

    if needy:
        # Tier 1（跌破 active/quota 硬底线）优先于 Tier 2（份额微调）；同层级内按流量综合缺口 deficit 分配并轮询打散
        score_key = "deficit"
        top_score = needy[0][score_key]
        tier = [p for p in needy if (top_score - p[score_key]) <= 5]
        with _LOCK:
            idx = _RR_IDX
            _RR_IDX = (idx + 1) % 100_000
            picked_info = tier[idx % len(tier)]
            picked_tid = int(picked_info["target_id"])
            _LOCAL_PUSH_DELTA[picked_tid] = _LOCAL_PUSH_DELTA.get(picked_tid, 0) + 1
        target = enabled_by_id.get(picked_tid)
        if target:
            logger.debug(
                "pool_balance 定向推送(%s) → %s active=%s(+%s) quota=%s deficit=%s tier=%s/%s",
                "floor" if floor_needy else "share",
                picked_info.get("name"),
                picked_info.get("active"),
                picked_info.get("local_delta"),
                picked_info.get("effective_quota"),
                picked_info.get(score_key),
                len(tier),
                len(needy),
            )
            return target

    # 无明显缺口：仅在健康候选池中按权重抽取（绝不落到 ok=False 坏池）
    candidate_ids = {int(r["target_id"]) for r in candidate_rows}
    healthy_targets = [enabled_by_id[tid] for tid in candidate_ids if tid in enabled_by_id]
    chosen = _weighted_choice(healthy_targets)
    if chosen:
        tid = int(chosen["id"])
        with _LOCK:
            _LOCAL_PUSH_DELTA[tid] = _LOCAL_PUSH_DELTA.get(tid, 0) + 1
    return chosen


def maybe_rebalance(rows: list[dict], *, force: bool = False) -> Optional[dict]:
    cfg = get_config()
    if not cfg["enabled"]:
        return None
    if not force:
        last = 0.0
        try:
            last = float(db.get_setting(SETTING_PREFIX + "last_rebalance_at", "0") or 0)
        except (TypeError, ValueError):
            pass
        if time.time() - last < cfg["rebalance_interval_seconds"]:
            return None
    return rebalance_push_weights(rows, refresh_traffic=True)
