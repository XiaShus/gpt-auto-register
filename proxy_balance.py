"""动态代理 (厂商 × 国家) 负载均衡：先验矩阵权重 + 在线 EWMA + 在途上限 + 失败冷却。

目标：c=12 并发下避免挤在同一 (zooproxy|ipwo, FR) 格子，预检/warmup 失败快速换格。
"""
from __future__ import annotations

import logging
import random
import re
import threading
import time
from typing import Any, Mapping

logger = logging.getLogger(__name__)

CellKey = tuple[str, str]  # (provider, country)

EXCLUDED_COUNTRIES = frozenset({"UK"})

# register-matrix 2026-11-30（18 格 × 25 样本 + 2,012 生产样本合并）实测先验权重 (0~1)
_PRIOR: dict[CellKey, float] = {
    ("zooproxy", "DE"): 0.95,
    ("zooproxy", "NL"): 0.88,
    ("zooproxy", "BR"): 0.84,
    ("zooproxy", "SE"): 0.84,
    ("zooproxy", "JP"): 0.84,
    ("zooproxy", "SG"): 0.82,
    ("zooproxy", "FR"): 0.80,
    ("zooproxy", "ES"): 0.78,
    ("zooproxy", "US"): 0.78,
    ("zooproxy", "AU"): 0.74,
    ("zooproxy", "GB"): 0.66,
    ("zooproxy", "CH"): 0.64,
    ("zooproxy", "CA"): 0.56,
    ("zooproxy", "KR"): 0.54,
    ("ipwo", "CA"): 0.48,
    ("ipwo", "DE"): 0.48,
    ("ipwo", "US"): 0.46,
    ("ipwo", "FR"): 0.46,
    ("ipwo", "BR"): 0.45,
    ("ipwo", "SE"): 0.44,
    ("ipwo", "PL"): 0.44,
    ("ipwo", "AU"): 0.42,
    ("ipwo", "NA"): 0.40,
    ("ipwo", "JP"): 0.36,
}

DEFAULT_ZOO_COUNTRIES = ("DE", "NL", "BR", "SE", "FR", "JP", "ES", "US", "SG")
DEFAULT_IPWO_COUNTRIES = ("DE", "FR", "BR", "CA", "SE", "NA", "PL", "AU", "US")

# 每格同时进行的 run 上限（整 run 生命周期占用，非仅建连）
_DEFAULT_MAX_IN_FLIGHT = 2
_EWMA_ALPHA = 0.08
_PENALTY_SEC_PRECHECK = 25.0
_PENALTY_SEC_WARMUP = 40.0
_PENALTY_SEC_407 = 120.0
_PENALTY_SEC_409 = 0.0  # 409 多为无 oai-did 会话；warmup 已扣分，勿长冷却整格

# 厂商级熔断（IP 封禁 / 欠费 / SOCKS5 认证拒接）：
# 连续命中 _VENDOR_FAIL_THRESHOLD 次即熔断整个厂商 15~30 分钟，零请求续打网关避免无限续期封禁，
# 冷却到期仅放行 1 个半开探针检测是否恢复，期间无缝切到备选代理商（如 IPWO）。
_VENDOR_FAIL_THRESHOLD = 2
_VENDOR_OPEN_BASE_SEC = 900.0
_VENDOR_OPEN_MAX_SEC = 1800.0
_VENDOR_HALF_OPEN_LEASE_SEC = 60.0

_VENDOR_FATAL_HINTS = (
    "user was rejected by the socks5",
    "received invalid version in initial socks5",
    "forbidden ip",
    "too many failed tests",
    "connect tunnel failed, response 403",
    "connect tunnel failed, response 407",
    "connect tunnel failed, response 402",
    "proxy authentication required",
    "response 407",
    "response 402",
    "not added to whitelist",
    "白名单未通过",
    "需要提取的ip数量为0",
    "需要提取的ip数量为 0",
)


def is_vendor_fatal_error(err: str) -> bool:
    """判断是否为代理网关层面的封 IP / 鉴权拒接 / 欠费错误（不含下游目标站 CF 403）。"""
    s = (err or "").lower()
    if not s:
        return False
    return any(h in s for h in _VENDOR_FATAL_HINTS)


def _prior(provider: str, country: str) -> float:
    return _PRIOR.get((provider, country.upper()), 0.35)


# 邮件层错误：收信/OTP 超时与代理质量无关，不能拿它扣代理格的分，
# 也不能让它进冷却 —— 否则邮件侧一抖动，代理矩阵会被自己的统计饿死。
_MAIL_LAYER_HINTS = (
    "otp timeout", "otp slot wait", "imap otp", "outlook otp", "outlook imap",
    "outlook graph", "graph 失败", "无可用 imap 凭据", "basic authentication is disabled",
)


def is_mail_layer_error(err: str) -> bool:
    s = (err or "").lower()
    return any(h in s for h in _MAIL_LAYER_HINTS)


class ProxyLoadBalancer:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._in_flight: dict[CellKey, int] = {}
        self._ewma_ok: dict[CellKey, float] = {}
        self._penalty_until: dict[CellKey, float] = {}
        # 厂商级熔断器：跨批次持久保留，防止新批次一开又放 45 个并发去刷新 IP 封禁
        self._vendor_fail_streak: dict[str, int] = {}
        self._vendor_open_until: dict[str, float] = {}
        self._vendor_trip_count: dict[str, int] = {}
        self._vendor_last_error: dict[str, str] = {}
        self._vendor_half_open_probe: dict[str, float] = {}
        self._rng = random.Random()
        self._seq = 0

    def reset_session(self, *, clear_vendor_circuit: bool = False) -> None:
        with self._lock:
            self._in_flight.clear()
            self._penalty_until.clear()
            self._seq = 0
            if clear_vendor_circuit:
                self._vendor_fail_streak.clear()
                self._vendor_open_until.clear()
                self._vendor_trip_count.clear()
                self._vendor_last_error.clear()
                self._vendor_half_open_probe.clear()

    @staticmethod
    def _parse_countries(text: str, default: tuple[str, ...]) -> list[str]:
        raw = (text or "").strip()
        if not raw:
            return [c for c in default if c not in EXCLUDED_COUNTRIES]
        out: list[str] = []
        for part in re.split(r"[,;\s]+", raw):
            cc = part.strip().upper()
            if cc and cc not in EXCLUDED_COUNTRIES and cc not in out:
                out.append(cc)
        return out if out else [c for c in default if c not in EXCLUDED_COUNTRIES]

    def _enabled_cells(self, options: Mapping[str, Any]) -> list[CellKey]:
        zoo = bool(options.get("zooproxy_enabled"))
        ipwo = bool(options.get("ipwo_enabled"))
        multi = bool(options.get("proxy_multi_country", True))
        cells: list[CellKey] = []

        if zoo:
            if multi:
                for cc in self._parse_countries(
                    str(options.get("proxy_countries_zoo") or ""),
                    DEFAULT_ZOO_COUNTRIES,
                ):
                    cells.append(("zooproxy", cc))
            else:
                cc = (options.get("zooproxy_gateway_region") or "US").strip().upper()
                if cc not in EXCLUDED_COUNTRIES:
                    cells.append(("zooproxy", cc))
        if ipwo:
            if multi:
                for cc in self._parse_countries(
                    str(options.get("proxy_countries_ipwo") or ""),
                    DEFAULT_IPWO_COUNTRIES,
                ):
                    cells.append(("ipwo", cc))
            else:
                cc = (options.get("ipwo_zone") or "NA").strip().upper()
                if cc not in EXCLUDED_COUNTRIES:
                    cells.append(("ipwo", cc))
        return cells

    def _max_in_flight(self, options: Mapping[str, Any], n_cells: int) -> int:
        try:
            c = max(1, int(options.get("concurrency") or 12))
        except (TypeError, ValueError):
            c = 12
        try:
            cap = int(options.get("proxy_max_in_flight_per_cell") or 0)
        except (TypeError, ValueError):
            cap = 0
        if cap > 0:
            return cap
        if n_cells <= 0:
            return _DEFAULT_MAX_IN_FLIGHT
        # 12 worker / ~11 格 → 至少 1，最多 2，避免单格挤爆
        return max(1, min(2, (c + n_cells - 1) // n_cells))

    def _ewma(self, cell: CellKey) -> float:
        if cell not in self._ewma_ok:
            return _prior(cell[0], cell[1])
        return self._ewma_ok[cell]

    def _score(
        self,
        cell: CellKey,
        *,
        max_in_flight: int,
        run_slot: int,
        jitter: float,
    ) -> float:
        provider, country = cell
        now = time.time()
        if self._penalty_until.get(cell, 0) > now:
            return 0.0
        inflight = self._in_flight.get(cell, 0)
        if inflight >= max_in_flight:
            return 0.0
        prior = _prior(provider, country)
        ewma = self._ewma(cell)
        load = 1.0 / (1.0 + inflight)
        # 轻微打散：同分格子用 run_slot 旋转，再加极小 jitter 破 ties
        tie = 1.0 + 0.02 * ((run_slot + hash(cell)) % 7)
        return prior * ewma * load * tie * (1.0 + jitter)

    def _vendor_state_locked(self, provider: str, now: float) -> str:
        """返回 'closed' / 'open' / 'half_open_claim' / 'half_open_busy'。"""
        until = self._vendor_open_until.get(provider, 0.0)
        if until <= 0.0:
            return "closed"
        if now < until:
            return "open"
        probe_at = self._vendor_half_open_probe.get(provider, 0.0)
        if probe_at > 0.0 and (now - probe_at) < _VENDOR_HALF_OPEN_LEASE_SEC:
            return "half_open_busy"
        return "half_open_claim"

    def _pick_from_pool_locked(
        self,
        pool: list[CellKey],
        *,
        max_in_flight: int,
        run_slot: int,
        worker_id: int,
        jitter: float,
        limit: int,
        allow_fallback: bool,
    ) -> list[CellKey]:
        if not pool or limit <= 0:
            return []
        scored: list[tuple[float, CellKey]] = []
        for cell in pool:
            s = self._score(
                cell,
                max_in_flight=max_in_flight,
                run_slot=run_slot + worker_id,
                jitter=jitter,
            )
            if s > 0:
                scored.append((s, cell))
        scored.sort(key=lambda x: (-x[0], x[1]))
        out = [c for _, c in scored[:limit]]
        if out or not allow_fallback:
            return out
        fallback = sorted(
            pool,
            key=lambda c: (
                self._penalty_until.get(c, 0),
                self._in_flight.get(c, 0),
                -_prior(c[0], c[1]),
            ),
        )
        return fallback[: max(1, min(limit, len(fallback)))]

    def rank_candidates(
        self,
        options: Mapping[str, Any],
        *,
        worker_id: int,
        run_slot: int,
        limit: int = 6,
    ) -> list[CellKey]:
        cells = self._enabled_cells(options)
        if not cells:
            return []
        dual_mode = str(options.get("proxy_dual_mode") or "failover").strip().lower()
        max_limit = max(1, int(limit or 6))
        now = time.time()
        with self._lock:
            self._seq += 1
            jitter = self._rng.uniform(-0.03, 0.03)

            # 按厂商级熔断过滤：已熔断厂商绝不放行请求；到期仅放 1 个半开探针
            closed_cells: list[CellKey] = []
            half_open_probe_cells: list[CellKey] = []
            seen_vendors: set[str] = set()
            vendor_states: dict[str, str] = {}
            for prov, _cc in cells:
                if prov not in seen_vendors:
                    seen_vendors.add(prov)
                    vendor_states[prov] = self._vendor_state_locked(prov, now)

            claimed_half_open: set[str] = set()
            for cell in cells:
                st = vendor_states.get(cell[0], "closed")
                if st == "closed":
                    closed_cells.append(cell)
                elif st == "half_open_claim" and cell[0] not in claimed_half_open:
                    # 选该厂商先验最高的国家做单次半开探针
                    vendor_pool = [c for c in cells if c[0] == cell[0]]
                    vendor_pool.sort(key=lambda c: (-_prior(c[0], c[1]), c[1]))
                    probe_cell = vendor_pool[0]
                    self._vendor_half_open_probe[cell[0]] = now
                    claimed_half_open.add(cell[0])
                    half_open_probe_cells.append(probe_cell)

            if not closed_cells and not half_open_probe_cells:
                return []

            max_if = self._max_in_flight(options, len(closed_cells) or len(cells))

            # failover 模式：ZooProxy 健康时 100% 优先走 ZooProxy，附带 2 个 IPWO 作为当次兜底；
            # 一旦 ZooProxy 熔断或全冷却，无缝 100% 切至 IPWO。
            if dual_mode == "failover":
                zoo_closed = [c for c in closed_cells if c[0] == "zooproxy"]
                other_closed = [c for c in closed_cells if c[0] != "zooproxy"]
                out: list[CellKey] = []
                # 若触发半开单探针，放首位试探 1 次，后面紧跟健康备选商兜底，确保当次任务不失败
                for pc in half_open_probe_cells:
                    if len(out) < max_limit:
                        out.append(pc)
                if zoo_closed:
                    rem = max_limit - len(out)
                    reserve_backup = min(2, len(other_closed)) if rem > 2 else 0
                    zoo_picks = self._pick_from_pool_locked(
                        zoo_closed,
                        max_in_flight=max_if,
                        run_slot=run_slot,
                        worker_id=worker_id,
                        jitter=jitter,
                        limit=max(1, rem - reserve_backup),
                        allow_fallback=(not other_closed),
                    )
                    out.extend(zoo_picks)
                    if other_closed and len(out) < max_limit:
                        b_picks = self._pick_from_pool_locked(
                            other_closed,
                            max_in_flight=max_if,
                            run_slot=run_slot,
                            worker_id=worker_id,
                            jitter=jitter,
                            limit=max_limit - len(out),
                            allow_fallback=(not out),
                        )
                        out.extend(b_picks)
                elif other_closed:
                    rem = max_limit - len(out)
                    b_picks = self._pick_from_pool_locked(
                        other_closed,
                        max_in_flight=max_if,
                        run_slot=run_slot,
                        worker_id=worker_id,
                        jitter=jitter,
                        limit=rem,
                        allow_fallback=True,
                    )
                    out.extend(b_picks)
                return out[:max_limit]

            # 兼容其他 dual_mode：全部未熔断格混排
            out = list(half_open_probe_cells[:max_limit])
            rem = max_limit - len(out)
            if rem > 0 and closed_cells:
                out.extend(
                    self._pick_from_pool_locked(
                        closed_cells,
                        max_in_flight=max_if,
                        run_slot=run_slot,
                        worker_id=worker_id,
                        jitter=jitter,
                        limit=rem,
                        allow_fallback=(not out),
                    )
                )
            return out[:max_limit]

    def acquire_run(self, cell: CellKey) -> None:
        with self._lock:
            self._in_flight[cell] = self._in_flight.get(cell, 0) + 1

    def release_run(self, cell: CellKey) -> None:
        with self._lock:
            n = self._in_flight.get(cell, 0) - 1
            if n <= 0:
                self._in_flight.pop(cell, None)
            else:
                self._in_flight[cell] = n

    def record_outcome(self, cell: CellKey, *, ok: bool, err: str = "") -> None:
        s = (err or "").lower()
        mail_layer = is_mail_layer_error(s)
        vendor_fatal = (not ok) and (not mail_layer) and is_vendor_fatal_error(s)
        provider = cell[0]
        now = time.time()
        with self._lock:
            # 邮件层失败不反映代理质量：即不动 EWMA，也不进冷却。
            if not mail_layer:
                prev = self._ewma(cell)
                target = 1.0 if ok else 0.0
                self._ewma_ok[cell] = prev + _EWMA_ALPHA * (target - prev)
            if ok:
                # 只要成功一次，立即关闭厂商熔断并清零计数
                if provider in self._vendor_open_until or provider in self._vendor_half_open_probe:
                    logger.info("代理厂商 %s 半开探针成功，已恢复正常调度", provider)
                self._vendor_fail_streak[provider] = 0
                self._vendor_open_until.pop(provider, None)
                self._vendor_trip_count.pop(provider, None)
                self._vendor_last_error.pop(provider, None)
                self._vendor_half_open_probe.pop(provider, None)
                return
            if mail_layer:
                return

            if vendor_fatal:
                was_half_open = provider in self._vendor_half_open_probe
                streak = self._vendor_fail_streak.get(provider, 0) + 1
                self._vendor_fail_streak[provider] = streak
                self._vendor_last_error[provider] = (err or "")[:180]
                if was_half_open or streak >= _VENDOR_FAIL_THRESHOLD:
                    trips = self._vendor_trip_count.get(provider, 0) + 1
                    self._vendor_trip_count[provider] = trips
                    cooldown = min(
                        _VENDOR_OPEN_MAX_SEC,
                        _VENDOR_OPEN_BASE_SEC * (2 ** min(trips - 1, 1)),
                    )
                    self._vendor_open_until[provider] = now + cooldown
                    self._vendor_half_open_probe.pop(provider, None)
                    self._vendor_fail_streak[provider] = 0
                    logger.warning(
                        "代理厂商 %s 触发厂商级熔断 %.0fs（第 %d 次，%s），停止请求该网关并自动切换备选代理商",
                        provider,
                        cooldown,
                        trips,
                        (err or "")[:120],
                    )
            else:
                # 非网关鉴权/封禁错误（如目标站 CF 403/超时）说明网关本身可用，清零厂商连续致命失败
                if provider in self._vendor_half_open_probe:
                    self._vendor_half_open_probe.pop(provider, None)
                    self._vendor_open_until.pop(provider, None)
                    self._vendor_trip_count.pop(provider, None)
                    self._vendor_last_error.pop(provider, None)
                self._vendor_fail_streak[provider] = 0

            penalty = _PENALTY_SEC_WARMUP
            if "407" in s or vendor_fatal:
                penalty = _PENALTY_SEC_407
            elif "预检" in err or "precheck" in s or "proxy_build" in s:
                penalty = _PENALTY_SEC_PRECHECK
            elif "409" in s or "invalid_state" in s:
                penalty = _PENALTY_SEC_409
            elif "warmup" in s or "oai-did" in s:
                penalty = _PENALTY_SEC_WARMUP
            if penalty <= 0:
                return
            until = now + penalty
            old = self._penalty_until.get(cell, 0)
            if until > old:
                self._penalty_until[cell] = until
                logger.info(
                    "代理格 %s/%s 冷却 %.0fs（%s）",
                    cell[0],
                    cell[1],
                    penalty,
                    (err or "")[:80],
                )

    def vendor_circuit_snapshot(self) -> dict[str, dict[str, Any]]:
        now = time.time()
        with self._lock:
            out: dict[str, dict[str, Any]] = {}
            for prov, until in self._vendor_open_until.items():
                rem = round(max(0.0, until - now), 1)
                out[prov] = {
                    "open": rem > 0,
                    "half_open": rem <= 0 and prov in self._vendor_half_open_probe,
                    "remaining_s": rem,
                    "trip_count": int(self._vendor_trip_count.get(prov, 0)),
                    "last_error": self._vendor_last_error.get(prov, ""),
                }
            return out

    def snapshot_stats(self) -> dict[str, Any]:
        with self._lock:
            now = time.time()
            return {
                "in_flight": {
                    f"{a}/{b}": n for (a, b), n in self._in_flight.items()
                },
                "ewma_ok": {f"{a}/{b}": round(v, 3) for (a, b), v in self._ewma_ok.items()},
                "penalty_until": {
                    f"{a}/{b}": round(t - now, 1)
                    for (a, b), t in self._penalty_until.items()
                    if t > now
                },
                "vendor_circuit": self.vendor_circuit_snapshot(),
            }


_BALANCER = ProxyLoadBalancer()


def get_balancer() -> ProxyLoadBalancer:
    return _BALANCER


def parse_proxy_label(label: str) -> CellKey | None:
    p = (label or "").strip()
    if "/" not in p:
        return None
    prov, cc = p.split("/", 1)
    prov = prov.strip().lower()
    cc = cc.strip().upper()
    if prov in ("zooproxy", "ipwo") and cc and cc not in EXCLUDED_COUNTRIES:
        return (prov, cc)
    return None


def report_proxy_run_outcome(proxy_label: str, *, ok: bool, err: str = "") -> None:
    cell = parse_proxy_label(proxy_label)
    if cell:
        get_balancer().record_outcome(cell, ok=ok, err=err)
