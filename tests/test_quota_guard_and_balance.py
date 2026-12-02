"""quota_guard + pool_balance + API 缓存/防死锁/定向拉平单元测试。"""
from __future__ import annotations

import os
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# 本机无第三方依赖时仅对未安装的 HTTP 库做最小导入占位；线上/完整环境走真实包。
def _ensure_optional_import(name: str, attrs: dict | None = None, *, is_pkg: bool = False) -> None:
    try:
        __import__(name)
    except ImportError:
        mod = types.ModuleType(name)
        if is_pkg:
            mod.__path__ = []  # type: ignore[attr-defined]
        for k, v in (attrs or {}).items():
            setattr(mod, k, v)
        sys.modules[name] = mod


_ensure_optional_import(
    "requests",
    {
        "Session": object,
        "Response": object,
        "RequestException": Exception,
        "exceptions": types.SimpleNamespace(RequestException=Exception),
    },
    is_pkg=True,
)
_ensure_optional_import("requests.adapters", {"HTTPAdapter": object})
_ensure_optional_import("urllib3", is_pkg=True)
_ensure_optional_import("urllib3.util", is_pkg=True)
_ensure_optional_import("urllib3.util.retry", {"Retry": object})
_ensure_optional_import("curl_cffi", {"CurlMime": object}, is_pkg=True)
_ensure_optional_import("curl_cffi.requests", {"Session": object})
if "curl_cffi" in sys.modules and not hasattr(sys.modules["curl_cffi"], "requests"):
    sys.modules["curl_cffi"].requests = sys.modules["curl_cffi.requests"]  # type: ignore[attr-defined]
_ensure_optional_import("quickjs")

from webui import db, exporter, pool_balance, quota_guard  # noqa: E402
from webui.auto_loop import AutoLoopState  # noqa: E402


def _seed_five_targets() -> dict[str, int]:
    """在临时 DB 中写入 5 个模拟 chatgpt2api 号池，ID 对齐生产 TARGET_CHANNEL。"""
    con = db._conn()
    try:
        con.execute("DELETE FROM push_targets")
        now = time.time()
        specs = [
            (9, "号池-161.57", "http://45.58.161.57:3006", 100),
            (10, "号池-161.71", "http://45.58.161.71:3006", 100),
            (11, "号池-165.98", "http://45.58.165.98:3006", 100),
            (12, "号池-pool-2", "http://64.32.27.92:3006", 100),
            (13, "号池-152", "http://152.53.241.193:3006", 100),
        ]
        for tid, name, url, weight in specs:
            con.execute(
                "INSERT INTO push_targets"
                "(id, name, type, url, credential, group_id, weight, enabled, timeout, fail_count, created_at, updated_at) "
                "VALUES (?, ?, 'chatgpt2api', ?, 'dummy-key', '', ?, 1, 120, 0, ?, ?)",
                (tid, name, url, weight, now, now),
            )
        con.commit()
    finally:
        con.close()
    return {
        "161.57": 9,
        "161.71": 10,
        "165.98": 11,
        "pool-2": 12,
        "152": 13,
    }


def _sample_imbalanced_rows() -> list[dict]:
    """模拟当前线上 5 池严重失衡状态：161.71/pool-2/161.57 偏低，165.98/152 富余。"""
    return [
        {"target_id": 9, "name": "号池-161.57", "ok": True, "active": 356, "total_quota": 5636, "limited": 1500},
        {"target_id": 10, "name": "号池-161.71", "ok": True, "active": 328, "total_quota": 4273, "limited": 1400},
        {"target_id": 11, "name": "号池-165.98", "ok": True, "active": 824, "total_quota": 12879, "limited": 1400},
        {"target_id": 12, "name": "号池-pool-2", "ok": True, "active": 319, "total_quota": 4263, "limited": 1380},
        {"target_id": 13, "name": "号池-152", "ok": True, "active": 814, "total_quota": 10837, "limited": 1200},
    ]


class QuotaGuardAndBalanceTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self._orig_db_path = db.DB_PATH
        db.DB_PATH = Path(self._tmpdir.name) / "test_webui.db"
        db.init_db()
        pool_balance.reset_runtime_state()
        quota_guard.reset_probe_cache()
        self.tids = _seed_five_targets()

    def tearDown(self) -> None:
        db.DB_PATH = self._orig_db_path
        pool_balance.reset_runtime_state()
        quota_guard.reset_probe_cache()
        self._tmpdir.cleanup()

    def test_default_auto_options_optimal_realtime_push(self) -> None:
        opts = quota_guard._default_auto_options({"concurrency": 42})
        self.assertEqual(opts["registration_driver"], "chatgpt")
        self.assertTrue(opts["want_access_token"])
        self.assertTrue(opts["want_session_token"])
        self.assertFalse(opts["want_refresh_token"])
        self.assertFalse(opts["want_2fa"])
        self.assertFalse(opts["defer_panel_export"])
        self.assertTrue(opts["chatgpt2api_sync_after_import"])
        self.assertTrue(opts["zooproxy_enabled"])
        self.assertTrue(opts["ipwo_enabled"])
        self.assertEqual(opts["proxy_dual_mode"], "failover")
        self.assertEqual(opts["proxy_countries_zoo"], "DE,NL,BR,SE,FR,JP,ES,US,SG")
        self.assertEqual(opts["proxy_countries_ipwo"], "DE,FR,BR,CA,SE,NA,PL,AU,US")
        self.assertEqual(opts["proxy_max_in_flight_per_cell"], 10)
        self.assertEqual(opts["concurrency"], 42)
        self.assertEqual(opts["cool_down_seconds"], 1.5)
        self.assertTrue(opts["auto_resume_on_network"])
        self.assertTrue(opts["stop_on_empty_pool"])

    def test_concurrent_probe_and_cache(self) -> None:
        """5 池各耗时 0.25s，并发探活总耗时应远小于串行 1.25s，且保留顺序并写入缓存。"""
        seen_timeouts: list[float] = []

        def fake_fetch(target: dict, *, timeout: float = 8.0) -> dict:
            seen_timeouts.append(timeout)
            time.sleep(0.25)
            if target["id"] == 10:
                return {"ok": False, "error": "connection refused", "latency_ms": 250}
            return {
                "ok": True,
                "active": 400 + int(target["id"]),
                "total_quota": 6000,
                "limited": 100,
                "total_accounts": 500,
                "latency_ms": 250,
            }

        with mock.patch.object(exporter, "fetch_chatgpt2api_quota", side_effect=fake_fetch):
            t0 = time.perf_counter()
            rows, summary = quota_guard.probe_push_targets(timeout=8.0)
            elapsed = time.perf_counter() - t0

        self.assertLess(elapsed, 0.85, f"并发探活不应串行阻塞: elapsed={elapsed:.2f}s")
        self.assertEqual([r["target_id"] for r in rows], [9, 10, 11, 12, 13])
        self.assertEqual(summary["target_count"], 5)
        self.assertEqual(summary["ok_count"], 4)
        self.assertEqual(summary["failed_count"], 1)
        self.assertTrue(all(t <= 8.0 for t in seen_timeouts))

        cached_rows, cached_summary, age = quota_guard.get_cached_probe()
        self.assertEqual(len(cached_rows), 5)
        self.assertEqual(cached_summary["ok_count"], 4)
        self.assertIsNotNone(age)
        self.assertLess(age, 5.0)

    def test_pick_push_target_no_ssh_and_strict_deficit_routing(self) -> None:
        """热路径 pick_push_target 绝不调用 SSH，严格灌入 3 个缺口池，富余池 0 误灌，且避开坏池。"""
        pool_balance.save_config({"pin_below_active": 450, "surplus_active": 750})
        rows = _sample_imbalanced_rows()
        pool_balance.cache_probe_rows(rows)

        with mock.patch.object(pool_balance.subprocess, "run") as m_ssh:
            counts: dict[int, int] = {}
            for _ in range(90):
                t = pool_balance.pick_push_target()
                self.assertIsNotNone(t)
                tid = int(t["id"])
                counts[tid] = counts.get(tid, 0) + 1
            m_ssh.assert_not_called()

        # 富余池 165.98(#11) 和 152(#13) 必须为 0
        self.assertEqual(counts.get(11, 0), 0)
        self.assertEqual(counts.get(13, 0), 0)
        # 3 个缺口池 161.57(#9)、161.71(#10)、pool-2(#12) 都应均匀吃到新号
        self.assertGreater(counts.get(9, 0), 20)
        self.assertGreater(counts.get(10, 0), 15)
        self.assertGreater(counts.get(12, 0), 20)

    def test_pick_push_target_skips_degraded_and_circuit_broken_targets(self) -> None:
        pool_balance.save_config({"pin_below_active": 450, "surplus_active": 750})
        rows = _sample_imbalanced_rows()
        # 标记 161.71(#10) 探活失败
        rows[1]["ok"] = False
        pool_balance.cache_probe_rows(rows)

        with mock.patch.object(pool_balance.subprocess, "run") as m_ssh:
            picked_ids = {int(pool_balance.pick_push_target()["id"]) for _ in range(30)}
            m_ssh.assert_not_called()
        self.assertNotIn(10, picked_ids)
        self.assertNotIn(11, picked_ids)
        self.assertNotIn(13, picked_ids)
        self.assertEqual(picked_ids, {9, 12})

        # 连续 3 次推送 pool-2(#12) 失败 → 熔断跳过 #12，只推 #9
        for _ in range(3):
            pool_balance.record_push_outcome(12, ok=False)
        picked_after_break = {int(pool_balance.pick_push_target()["id"]) for _ in range(10)}
        self.assertEqual(picked_after_break, {9})

    def test_rebalance_weights_crushes_surplus_and_degraded(self) -> None:
        pool_balance.save_config({"pin_below_active": 450, "surplus_active": 750})
        rows = _sample_imbalanced_rows()
        rows[4]["ok"] = False  # 152(#13) 探活失败
        with mock.patch.object(pool_balance.subprocess, "run") as m_ssh:
            res = pool_balance.rebalance_push_weights(rows, refresh_traffic=False)
            m_ssh.assert_not_called()
        self.assertTrue(res["ok"])
        by_id = {t["id"]: t["weight"] for t in db.list_push_targets()}
        # 缺口池高权重
        self.assertGreaterEqual(by_id[9], 80)
        self.assertGreaterEqual(by_id[10], 80)
        self.assertGreaterEqual(by_id[12], 80)
        # 富余池 165.98(#11) 和坏池 152(#13) 压到最低权重 1
        self.assertEqual(by_id[11], 1)
        self.assertEqual(by_id[13], 1)

    def test_evaluate_deficit_multidim_and_degraded_compensation(self) -> None:
        cfg = quota_guard.save_config({
            "min_total_quota": 38000,
            "target_total_quota": 50000,
            "min_total_active": 2500,
            "target_total_active": 3200,
            "per_target_min_active": 500,
            "per_target_critical_active": 380,
            "per_target_min_quota": 7000,
            "per_target_critical_quota": 5000,
        })
        # 1) 全池充裕 → 不触发
        healthy_rows = [
            {"target_id": tid, "name": f"p-{tid}", "ok": True, "active": 620, "total_quota": 9500}
            for tid in (9, 10, 11, 12, 13)
        ]
        summary = {"target_count": 5, "ok_count": 5, "total_active": 3100, "total_quota": 47500}
        dec = quota_guard.evaluate_deficit(healthy_rows, summary, cfg)
        self.assertFalse(dec["low"])
        self.assertEqual(dec["needed_accounts"], 0)

        # 2) 单池危急（即便其余 4 池很充裕、总配额/总 active 都很高）→ 必须触发且 critical=True
        one_low = [dict(r) for r in healthy_rows]
        one_low[1]["active"] = 340
        one_low[1]["total_quota"] = 4500
        summary2 = {"target_count": 5, "ok_count": 5, "total_active": 2820, "total_quota": 42500}
        dec2 = quota_guard.evaluate_deficit(one_low, summary2, cfg)
        self.assertTrue(dec2["low"])
        self.assertTrue(dec2["critical"])
        self.assertGreaterEqual(dec2["needed_accounts"], 160)

        # 3) 单池探活失败 → 剩余 4 个健康池保底水位抬高至 1.25x (625)，触发补号保底
        one_down = [dict(r) for r in healthy_rows]
        one_down[1]["ok"] = False
        summary3 = {"target_count": 5, "ok_count": 4, "total_active": 2480, "total_quota": 38000}
        degraded = [{"target_id": 10, "name": "p-10", "consecutive_failures": 2, "error": "timeout"}]
        dec3 = quota_guard.evaluate_deficit(one_down, summary3, cfg, degraded)
        self.assertTrue(dec3["low"])
        self.assertTrue(dec3["critical"])
        self.assertGreater(dec3["effective_per_target_min_active"], cfg["per_target_min_active"])

    def test_state_machine_stall_and_paused_self_heal(self) -> None:
        """auto_loop 长期 paused 或无进展时，_wait_auto_finish 必须止损停止并释放 _guard_batch_active。"""
        ctrl = quota_guard.QuotaGuardController()
        stopped_flag = {"stopped": False}

        def fake_status() -> dict:
            if stopped_flag["stopped"]:
                return {
                    "state": AutoLoopState.STOPPED,
                    "registered_ok": 0,
                    "registered_fail": 2,
                    "workers": [],
                    "pool_stats": {"available": 1000},
                }
            return {
                "state": AutoLoopState.PAUSED,
                "registered_ok": 0,
                "registered_fail": 2,
                "workers": [],
                "last_break_reason": "连续 20 次代理鉴权/欠费错误，已暂停且不自动恢复",
                "pool_stats": {"available": 1000},
            }

        def fake_stop() -> dict:
            stopped_flag["stopped"] = True
            return {"ok": True}

        cfg = quota_guard.get_config()
        cfg["push_after_batch"] = False
        cfg["paused_timeout_seconds"] = 60
        ctrl._guard_batch_active = True

        # 模拟时间快速推进（覆盖 fatal paused 30s 止损）
        fake_now = {"t": 1000.0}

        def advance_time() -> float:
            fake_now["t"] += 20.0
            return fake_now["t"]

        with (
            mock.patch.object(quota_guard.AUTO_LOOP, "status", side_effect=fake_status),
            mock.patch.object(quota_guard.AUTO_LOOP, "stop", side_effect=fake_stop) as m_stop,
            mock.patch.object(quota_guard, "probe_push_targets", return_value=([], {"ok_count": 0, "target_count": 0})),
            mock.patch.object(quota_guard.time, "time", side_effect=advance_time),
            mock.patch.object(ctrl._stop, "wait", return_value=False),
        ):
            res = ctrl._wait_auto_finish(cfg, {}, 30, 990.0)

        m_stop.assert_called()
        self.assertFalse(ctrl._guard_batch_active)
        self.assertIn("fatal_paused", res["auto_result"]["stall_reason"])
        self.assertEqual(ctrl._consecutive_zero_ok_batches, 1)

    def test_release_stale_in_use_zero_and_pending_push_filter(self) -> None:
        con = db._conn()
        now = time.time()
        try:
            con.execute(
                "INSERT INTO outlook_accounts(email, status, claimed_at, imported_at) VALUES ('a@test.com', 'in_use', ?, ?)",
                (now - 5, now - 10),
            )
            # 1) 半成品无 token 行（应被过滤）
            con.execute(
                "INSERT INTO registered(email, password, access_token, extra_json, created_at) "
                "VALUES ('half@test.com', 'pw', '', '{\"pending\": true}', ?)",
                (now - 10,),
            )
            # 2) 古老未推送行（超过 min_created_at 应被过滤）
            con.execute(
                "INSERT INTO registered(email, password, access_token, session_token, extra_json, created_at) "
                "VALUES ('old@test.com', 'pw', 'at_old', 'st_old', NULL, ?)",
                (now - 200000,),
            )
            # 3) 近期有效未推成功行（应被捞出）
            con.execute(
                "INSERT INTO registered(email, password, access_token, session_token, extra_json, created_at) "
                "VALUES ('recent@test.com', 'pw', 'at_new', 'st_new', '{\"push\":{\"ok\":false}}', ?)",
                (now - 60,),
            )
            con.commit()
        finally:
            con.close()

        released = db.release_stale_in_use(stale_seconds=0)
        self.assertEqual(released, 1)
        self.assertEqual(db.stats()["in_use"], 0)
        self.assertEqual(db.stats()["available"], 1)

        pending = db.list_registered_push_pending(limit=20, min_created_at=now - 3600, require_access_token=True)
        self.assertEqual([p["email"] for p in pending], ["recent@test.com"])

    def test_config_bounds_and_alerts(self) -> None:
        saved = quota_guard.save_config({
            "interval_seconds": 30,
            "batch_cooldown_seconds": 15,
            "critical_batch_cooldown_seconds": 30,
            "per_target_min_active": 500,
            "per_target_critical_active": 380,
            "concurrency": 40,
        })
        self.assertEqual(saved["interval_seconds"], 30)
        self.assertEqual(saved["batch_cooldown_seconds"], 15)
        self.assertEqual(saved["critical_batch_cooldown_seconds"], 30)
        self.assertEqual(saved["per_target_min_active"], 500)
        self.assertEqual(saved["per_target_critical_active"], 380)
        self.assertEqual(saved["concurrency"], 40)

        # 低邮箱告警
        ctrl = quota_guard.QuotaGuardController()
        st = ctrl.status()
        codes = {a["code"] for a in st["alerts"]}
        self.assertIn("mail_pool_exhausted", codes)

    def test_state_machine_no_progress_stall_self_heal(self) -> None:
        """auto_loop 长期 RUNNING 但 registered_ok 无增长时，自动止损释放。"""
        ctrl = quota_guard.QuotaGuardController()
        stopped_flag = {"stopped": False}

        def fake_status() -> dict:
            if stopped_flag["stopped"]:
                return {
                    "state": AutoLoopState.STOPPED,
                    "registered_ok": 3,
                    "registered_fail": 25,
                    "workers": [],
                    "pool_stats": {"available": 2000},
                }
            return {
                "state": AutoLoopState.RUNNING,
                "registered_ok": 3,
                "registered_fail": 25,
                "workers": [{"id": 0}],
                "pool_stats": {"available": 2000},
            }

        def fake_stop() -> dict:
            stopped_flag["stopped"] = True
            return {"ok": True}

        cfg = quota_guard.get_config()
        cfg["push_after_batch"] = False
        cfg["stall_timeout_seconds"] = 120
        ctrl._guard_batch_active = True
        fake_now = {"t": 2000.0}

        def advance_time() -> float:
            fake_now["t"] += 45.0
            return fake_now["t"]

        with (
            mock.patch.object(quota_guard.AUTO_LOOP, "status", side_effect=fake_status),
            mock.patch.object(quota_guard.AUTO_LOOP, "stop", side_effect=fake_stop) as m_stop,
            mock.patch.object(quota_guard, "probe_push_targets", return_value=([], {"ok_count": 0, "target_count": 0})),
            mock.patch.object(quota_guard.time, "time", side_effect=advance_time),
            mock.patch.object(ctrl._stop, "wait", return_value=False),
        ):
            res = ctrl._wait_auto_finish(cfg, {}, 40, 1995.0)

        m_stop.assert_called()
        self.assertFalse(ctrl._guard_batch_active)
        self.assertIn("no_progress_timeout", res["auto_result"]["stall_reason"])

    def test_background_loop_survives_tick_exception_and_ticks_immediately(self) -> None:
        """后台线程启动后立即首检，且 _tick 抛异常不会导致线程崩溃退出。"""
        ctrl = quota_guard.QuotaGuardController()
        calls = {"n": 0}
        done_ev = threading.Event()

        def flaky_tick(*, manual: bool = False) -> dict:
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("boom transient")
            done_ev.set()
            ctrl.shutdown()
            return {"ok": True}

        with (
            mock.patch.object(ctrl, "_tick", side_effect=flaky_tick),
            mock.patch.object(ctrl, "_wait_interruptible", return_value=False),
        ):
            ctrl.ensure_thread()
            self.assertTrue(done_ev.wait(timeout=3.0), "线程应在异常后继续存活并执行下一次 tick")
            ctrl._thread.join(timeout=2.0)

        self.assertGreaterEqual(calls["n"], 2)
        self.assertIn("boom transient", ctrl._last_error)

    def test_status_endpoints_use_cache_without_blocking_or_ssh(self) -> None:
        """GET /api/quota-guard/status 与 /api/pool-balance/status 默认只读缓存，不现探也不跑 SSH。"""
        try:
            with mock.patch.object(quota_guard.CONTROLLER, "ensure_thread"):
                from webui import app as webui_app
        except ImportError:
            self.skipTest("fastapi 未安装，跳过路由层测试")
        # 若此前已启动全局巡检线程，先停掉避免污染后续用例的临时库缓存
        quota_guard.CONTROLLER.shutdown()
        if quota_guard.CONTROLLER._thread and quota_guard.CONTROLLER._thread.is_alive():
            quota_guard.CONTROLLER._thread.join(timeout=2.0)

        rows = _sample_imbalanced_rows()
        summary = {"target_count": 5, "ok_count": 5, "total_quota": 37888, "total_active": 2641, "at": time.time()}
        with quota_guard._PROBE_CACHE_LOCK:
            quota_guard._CACHED_PROBE_ROWS = list(rows)
            quota_guard._CACHED_PROBE_SUMMARY = dict(summary)
            quota_guard._CACHED_PROBE_AT = time.time() - 5.0
        pool_balance.cache_probe_rows(rows)

        with (
            mock.patch.object(quota_guard, "probe_push_targets", side_effect=AssertionError("不应触发同步探活")),
            mock.patch.object(pool_balance.subprocess, "run", side_effect=AssertionError("不应触发 SSH")),
        ):
            r1 = webui_app.api_quota_guard_status(fresh=False)
            r2 = webui_app.api_pool_balance_status(fresh=False)

        self.assertTrue(r1["ok"])
        self.assertIsNotNone(r1["cache_age_seconds"])
        self.assertFalse(r1["probe"]["fresh"])
        self.assertEqual(len(r1["probe"]["targets"]), 5)

        self.assertTrue(r2["ok"])
        self.assertIsNotNone(r2["cache_age_seconds"])
        self.assertFalse(r2["fresh"])
        self.assertEqual(len(r2["plan"]), 5)

        # 校验 QuotaGuardConfigReq 允许 interval_seconds=30 与 batch_cooldown_seconds=15
        req = webui_app.QuotaGuardConfigReq(
            interval_seconds=30,
            batch_cooldown_seconds=15,
            critical_batch_cooldown_seconds=45,
            per_target_min_active=500,
            per_target_critical_active=380,
            concurrency=40,
        )
        res_cfg = webui_app.api_quota_guard_config(req)
        self.assertEqual(res_cfg["config"]["interval_seconds"], 30)
        self.assertEqual(res_cfg["config"]["batch_cooldown_seconds"], 15)

    def test_tier1_quota_deficit_routes_to_triggering_pool(self) -> None:
        """复现 09:50 场景：152 active=519 达标但 quota=6817<7000，Tier1 必须优先把新号灌入 152。"""
        pool_balance.save_config({"pin_below_active": 450, "surplus_active": 750})
        quota_guard.save_config({
            "per_target_min_active": 500,
            "per_target_min_quota": 7000,
            "quota_per_account": 20,
        })
        rows = [
            {"target_id": 9, "name": "号池-161.57", "ok": True, "active": 575, "total_quota": 9500, "limited": 1600},
            {"target_id": 10, "name": "号池-161.71", "ok": True, "active": 521, "total_quota": 8100, "limited": 1500},
            {"target_id": 11, "name": "号池-165.98", "ok": True, "active": 648, "total_quota": 10600, "limited": 1500},
            {"target_id": 12, "name": "号池-pool-2", "ok": True, "active": 543, "total_quota": 8400, "limited": 1500},
            {"target_id": 13, "name": "号池-152", "ok": True, "active": 519, "total_quota": 6817, "limited": 1400},
        ]
        pool_balance.cache_probe_rows(rows)

        # 权重拉平：152 跌破 quota 底线应获得高权重（不再被压成 1）
        reb = pool_balance.rebalance_push_weights(rows, refresh_traffic=False)
        self.assertTrue(reb["ok"])
        by_id = {t["id"]: t["weight"] for t in db.list_push_targets()}
        self.assertGreaterEqual(by_id[13], 65)

        # 连续选 15 个目标：前 10 个（ceil((7000-6817)/20)=10）必须全部落入 152(#13)
        picks = [int(pool_balance.pick_push_target()["id"]) for _ in range(15)]
        self.assertEqual(picks[:10], [13] * 10)
        # 152 补齐 7000 后，剩余 5 个转向 Tier 2 份额缺口池（不进富余池 165.98）
        self.assertNotIn(11, picks)

    def test_transient_single_probe_blip_no_panic_and_no_double_count(self) -> None:
        """复现 10:03/09:55 场景：单次 8s 抖动不误发 batch=100；同秒探活去重不误计 streak=2；第 2 轮确认才触发补偿。"""
        cfg = quota_guard.save_config({
            "min_total_quota": 38000,
            "target_total_quota": 50000,
            "min_total_active": 2500,
            "target_total_active": 3200,
            "per_target_min_active": 500,
            "per_target_critical_active": 380,
            "per_target_min_quota": 7000,
            "per_target_critical_quota": 5000,
        })
        ctrl = quota_guard.QuotaGuardController()
        base_t = 10_000.0
        healthy_rows = [
            {"target_id": 9, "name": "号池-161.57", "ok": True, "active": 580, "total_quota": 9500},
            {"target_id": 10, "name": "号池-161.71", "ok": True, "active": 550, "total_quota": 8500},
            {"target_id": 11, "name": "号池-165.98", "ok": True, "active": 650, "total_quota": 10500},
            {"target_id": 12, "name": "号池-pool-2", "ok": True, "active": 560, "total_quota": 8800},
            {"target_id": 13, "name": "号池-152", "ok": True, "active": 520, "total_quota": 7500},
        ]
        # 1) 先记录一轮全健康快照
        ctrl._update_degraded_targets(healthy_rows, probe_at=base_t)

        # 2) 60s 后 152 单次超时 → streak=1 (confirmed=False)
        blip_rows = [dict(r) for r in healthy_rows]
        blip_rows[4] = {"target_id": 13, "name": "号池-152", "ok": False, "error": "timeout 8002ms"}
        deg1 = ctrl._update_degraded_targets(blip_rows, probe_at=base_t + 60.0)
        self.assertEqual(len(deg1), 1)
        self.assertEqual(deg1[0]["consecutive_failures"], 1)
        self.assertFalse(deg1[0]["confirmed"])

        # 同秒（+2s）再次调用 _update_degraded_targets，不得误计为 streak=2
        deg_same = ctrl._update_degraded_targets(blip_rows, probe_at=base_t + 62.0)
        self.assertEqual(deg_same[0]["consecutive_failures"], 1)

        # 单次抖动评估：沿用 60s 前健康快照计总水位，不开启 scale=1.25x，不误触发 batch=100
        summary_blip = {
            "target_count": 5,
            "ok_count": 4,
            "total_active": 2340,
            "total_quota": 37300,
            "at": base_t + 60.0,
        }
        dec1 = quota_guard.evaluate_deficit(
            blip_rows,
            summary_blip,
            cfg,
            deg1,
            last_healthy_rows=ctrl._last_healthy_rows,
        )
        self.assertFalse(dec1["low"])
        self.assertEqual(dec1["degraded_scale"], 1.0)
        self.assertEqual(dec1["transient_blip_count"], 1)
        self.assertEqual(dec1["confirmed_degraded_count"], 0)

        # 3) 再过 60s（+120s）依然失败 → streak=2 确认故障，扣除容量并触发 1.25x 补偿 + critical=True
        deg2 = ctrl._update_degraded_targets(blip_rows, probe_at=base_t + 120.0)
        self.assertEqual(deg2[0]["consecutive_failures"], 2)
        self.assertTrue(deg2[0]["confirmed"])
        summary_blip["at"] = base_t + 120.0
        dec2 = quota_guard.evaluate_deficit(
            blip_rows,
            summary_blip,
            cfg,
            deg2,
            last_healthy_rows=ctrl._last_healthy_rows,
        )
        self.assertTrue(dec2["low"])
        self.assertTrue(dec2["critical"])
        self.assertEqual(dec2["confirmed_degraded_count"], 1)
        self.assertGreater(dec2["degraded_scale"], 1.0)

        # 4) 5s 去重窗口：非 force 连续调用 probe_push_targets 只发一次真实探活
        call_cnt = {"n": 0}

        def fake_fetch(_t: dict, *, timeout: float = 8.0) -> dict:
            call_cnt["n"] += 1
            return {"ok": True, "active": 550, "total_quota": 8000, "limited": 100, "latency_ms": 10}

        quota_guard.reset_probe_cache()
        with mock.patch.object(exporter, "fetch_chatgpt2api_quota", side_effect=fake_fetch):
            quota_guard.probe_push_targets(force=False, dedup_seconds=5.0)
            self.assertEqual(call_cnt["n"], 5)
            quota_guard.probe_push_targets(force=False, dedup_seconds=5.0)
            self.assertEqual(call_cnt["n"], 5)  # 命中 5s 去重，未重复请求
            quota_guard.probe_push_targets(force=True, dedup_seconds=5.0)
            self.assertEqual(call_cnt["n"], 10)  # force=True 绕过去重

    def test_registrar_run_queue_pruning_and_stale_runs_cleanup(self) -> None:
        """无人订阅 SSE 时已结束队列按 TTL/上限自动回收；启动时僵尸 running 记录自动收口。"""
        import queue
        from webui import registrar

        with registrar._lock:
            registrar._run_queues.clear()
            registrar._run_queue_finished_at.clear()
            now = 5000.0
            # 1 个在跑队列（未结束，不得回收）
            registrar._run_queues["active_1"] = queue.Queue(maxsize=10)
            # 2 个超时已结束队列（应回收）
            registrar._run_queues["old_1"] = queue.Queue(maxsize=10)
            registrar._run_queue_finished_at["old_1"] = now - 120.0
            registrar._run_queues["old_2"] = queue.Queue(maxsize=10)
            registrar._run_queue_finished_at["old_2"] = now - 65.0
            # 1 个刚结束队列（未满 TTL，保留供 SSE 读完）
            registrar._run_queues["fresh_1"] = queue.Queue(maxsize=10)
            registrar._run_queue_finished_at["fresh_1"] = now - 10.0

        removed = registrar._prune_finished_run_queues(now=now)
        self.assertEqual(removed, 2)
        self.assertIn("active_1", registrar._run_queues)
        self.assertIn("fresh_1", registrar._run_queues)
        self.assertNotIn("old_1", registrar._run_queues)
        self.assertNotIn("old_2", registrar._run_queues)

        # 有界队列满时不阻塞、丢旧保新
        bq = queue.Queue(maxsize=2)
        registrar._safe_queue_put(bq, "m1")
        registrar._safe_queue_put(bq, "m2")
        registrar._safe_queue_put(bq, "m3")
        self.assertEqual([bq.get_nowait(), bq.get_nowait()], ["m2", "m3"])

        # 启动收口僵尸 running 记录
        db.create_run("r_zombie", "u@test.com", "/tmp/r.log")
        db.create_run("r_done", "u2@test.com", "/tmp/r2.log")
        db.finish_run("r_done", "done")
        cleaned = db.fail_stale_running_runs("进程重启中断")
        self.assertEqual(cleaned, 1)
        by_id = {r["run_id"]: r for r in db.list_runs(limit=10)}
        self.assertEqual(by_id["r_zombie"]["status"], "failed")
        self.assertEqual(by_id["r_done"]["status"], "done")

    def test_failure_driven_refill_and_priority_routing(self) -> None:
        """即便五池账面 active/quota 全部达标，只要任意单池出现近 5 分钟新增失败，必须立即触发危急补号并优先灌入该池。"""
        cfg = quota_guard.get_config()
        rows = [
            {
                "target_id": tid,
                "name": f"pool-{tid}",
                "ok": True,
                "active": 1100,
                "total_quota": 20000,
                "curr_hour_total_calls": 400,
                "curr_hour_failed_calls": 0,
                "curr_hour_success_rate": 100.0,
                "recent_failed_delta": 0,
                "recent_switch_delta": 2,
            }
            for tid in (9, 10, 11, 12, 13)
        ]
        summary = {"target_count": 5, "ok_count": 5, "total_active": 5500, "total_quota": 100000}
        # 全健康 0 失败 → 不触发
        dec_ok = quota_guard.evaluate_deficit(rows, summary, cfg)
        self.assertFalse(dec_ok["low"])

        # 模拟 165.98(#11) 账面 active=1100 很高，但近 5 分钟新增 8 次失败、成功率跌到 92%
        rows[2]["recent_failed_delta"] = 8
        rows[2]["curr_hour_failed_calls"] = 32
        rows[2]["curr_hour_success_rate"] = 92.0
        dec_fail = quota_guard.evaluate_deficit(rows, summary, cfg)
        self.assertTrue(dec_fail["low"])
        self.assertTrue(dec_fail["critical"])
        self.assertGreaterEqual(dec_fail["needed_accounts"], 60)
        self.assertTrue(any("per_target_recent_failures" in r for r in dec_fail["trigger_reasons"]))

        # pool_balance 必须无视「1100 active 看起来很充裕」，立刻把前 60 个新号灌入 #11
        pool_balance.cache_probe_rows(rows)
        picks = [int(pool_balance.pick_push_target()["id"]) for _ in range(30)]
        self.assertEqual(picks, [11] * 30)

    def test_annotate_recent_deltas_across_hour_rollover(self) -> None:
        """校验 5 分钟窗口失败/切号增量统计，跨整点归零不丢计数。"""
        quota_guard.reset_probe_cache()
        r1 = [{"target_id": 11, "ok": True, "curr_hour_label": "18:00", "curr_hour_failed_calls": 10, "curr_hour_switch_count": 50}]
        quota_guard._annotate_recent_deltas(r1, at=1000.0)
        self.assertEqual(r1[0]["recent_failed_delta"], 0)

        r2 = [{"target_id": 11, "ok": True, "curr_hour_label": "18:00", "curr_hour_failed_calls": 14, "curr_hour_switch_count": 62}]
        quota_guard._annotate_recent_deltas(r2, at=1060.0)
        self.assertEqual(r2[0]["recent_failed_delta"], 4)
        self.assertEqual(r2[0]["recent_switch_delta"], 12)

        # 跨到 19:00，新小时累计 3 次失败 → 5 分钟内总增量 = 4 + 3 = 7
        r3 = [{"target_id": 11, "ok": True, "curr_hour_label": "19:00", "curr_hour_failed_calls": 3, "curr_hour_switch_count": 10}]
        quota_guard._annotate_recent_deltas(r3, at=1120.0)
        self.assertEqual(r3[0]["recent_failed_delta"], 7)
        self.assertEqual(r3[0]["recent_switch_delta"], 22)

    def test_exporter_prefers_selectable_active_over_zombie_raw_active(self) -> None:
        """若 /api/dashboard 返回 selectable_active/selectable_quota，必须按真实可调度水位统计，不被僵尸正常号蒙蔽。"""
        fake_payload = {
            "accounts": {
                "active": 706,
                "total_quota": 11925,
                "selectable_active": 59,
                "selectable_quota": 1250,
                "zombie_active": 647,
                "limited": 1528,
                "abnormal": 4802,
                "total": 7036,
            },
            "operations": {"active_requests": 12},
            "runtime": {"memory_percent": 42.5, "process_memory_percent": 18.0},
            "ranges": {"24h": {"buckets": [{"label": "20:00", "total_calls": 100, "success_calls": 99, "failed_calls": 1, "switch_count": 2, "success_rate": 99.0}]}},
        }

        class _FakeResp:
            status_code = 200
            text = "ok"

            def json(self):
                return fake_payload

        fake_cffi = mock.MagicMock()
        fake_cffi.get.return_value = _FakeResp()
        with mock.patch.object(exporter, "_import_cffi", return_value=fake_cffi):
            snap = exporter.fetch_chatgpt2api_quota(
                {"url": "http://127.0.0.1:3006", "credential": "dummy", "timeout": 5}
            )
        self.assertTrue(snap["ok"])
        self.assertEqual(snap["active"], 59)
        self.assertEqual(snap["total_quota"], 1250)
        self.assertEqual(snap["raw_active"], 706)
        self.assertEqual(snap["raw_total_quota"], 11925)
        self.assertEqual(snap["zombie_active"], 647)
        self.assertTrue(snap["selectable_reported"])

    def test_chatgpt2api_target_group_round_robin_and_compat(self) -> None:
        """校验单值向后兼容、direct,us-isp-split 按目标池独立 1:1 轮询及加权语法。"""
        exporter.reset_chatgpt2api_group_rr()
        self.assertEqual(exporter._parse_chatgpt2api_target_groups(""), [""])
        self.assertEqual(exporter._parse_chatgpt2api_target_groups("direct"), [""])
        self.assertEqual(exporter._parse_chatgpt2api_target_groups("us-isp-split"), ["us-isp-split"])
        self.assertEqual(
            exporter._parse_chatgpt2api_target_groups("direct,us-isp-split"),
            ["", "us-isp-split"],
        )

        # 两个不同号池独立计数，严格 1:1 交替
        seq_a = [
            exporter._pick_chatgpt2api_target_group("http://pool-a:3006", "direct,us-isp-split")
            for _ in range(4)
        ]
        seq_b = [
            exporter._pick_chatgpt2api_target_group("http://pool-b:3006", "direct,us-isp-split")
            for _ in range(4)
        ]
        self.assertEqual(seq_a, ["", "us-isp-split", "", "us-isp-split"])
        self.assertEqual(seq_b, ["", "us-isp-split", "", "us-isp-split"])

        # 加权语法 1:2
        seq_w = [
            exporter._pick_chatgpt2api_target_group("http://pool-c:3006", "direct,us-isp-split,us-isp-split")
            for _ in range(6)
        ]
        self.assertEqual(
            seq_w,
            ["", "us-isp-split", "us-isp-split", "", "us-isp-split", "us-isp-split"],
        )

    def test_export_to_chatgpt2api_splits_direct_and_proxy_group_with_fallback(self) -> None:
        """校验实际导入 POST body 按 1:1 交替携带 target_group_id，且分组不存在时自动回退直连。"""
        exporter.reset_chatgpt2api_group_rr()
        seen_bodies: list[dict] = []

        class _OkResp:
            status_code = 200
            text = '{"added":1,"skipped":0,"synced":1}'

            def json(self):
                return {"added": 1, "skipped": 0, "synced": 1}

        def fake_post(_url, *, json=None, **_kwargs):
            seen_bodies.append(dict(json or {}))
            return _OkResp()

        fake_cffi = mock.MagicMock()
        fake_cffi.post.side_effect = fake_post
        cfg = {
            "chatgpt2api_url": "http://127.0.0.1:3006",
            "chatgpt2api_admin_key": "dummy-key",
            "chatgpt2api_target_group_id": "direct,us-isp-split",
            "chatgpt2api_sync_after_import": True,
        }
        cred = {
            "email": "u@example.com",
            "access_token": "tok_" + "a" * 120,
            "session_token": "sess_" + "b" * 40,
        }
        with mock.patch.object(exporter, "_import_cffi", return_value=fake_cffi):
            r1 = exporter.export_to_chatgpt2api(cred, cfg)
            r2 = exporter.export_to_chatgpt2api(cred, cfg)
            r3 = exporter.export_to_chatgpt2api(cred, cfg)
            r4 = exporter.export_to_chatgpt2api(cred, cfg)

        self.assertEqual([r["target_group_id"] for r in (r1, r2, r3, r4)], ["", "us-isp-split", "", "us-isp-split"])
        self.assertNotIn("target_group_id", seen_bodies[0])
        self.assertEqual(seen_bodies[1].get("target_group_id"), "us-isp-split")
        self.assertNotIn("target_group_id", seen_bodies[2])
        self.assertEqual(seen_bodies[3].get("target_group_id"), "us-isp-split")

        # 场景 2：目标分组不存在（HTTP 400 account group not found）时，必须自动去掉 target_group_id 回退直连并成功
        fb_bodies: list[dict] = []

        class _MissingGroupResp:
            status_code = 400
            text = '{"detail":{"error":"account group not found"}}'

            def json(self):
                return {"detail": {"error": "account group not found"}}

        def fake_post_fb(_url, *, json=None, **_kwargs):
            fb_bodies.append(dict(json or {}))
            return _MissingGroupResp() if len(fb_bodies) == 1 else _OkResp()

        fake_cffi_fb = mock.MagicMock()
        fake_cffi_fb.post.side_effect = fake_post_fb
        cfg_single = {**cfg, "chatgpt2api_target_group_id": "missing-group"}
        with mock.patch.object(exporter, "_import_cffi", return_value=fake_cffi_fb):
            rf = exporter.export_to_chatgpt2api(cred, cfg_single)
        self.assertTrue(rf["ok"])
        self.assertEqual(rf["target_group_id"], "")
        self.assertEqual(fb_bodies[0].get("target_group_id"), "missing-group")
        self.assertNotIn("target_group_id", fb_bodies[1])

    def test_proxy_vendor_circuit_breaker_failover_and_half_open_recovery(self) -> None:
        """ZooProxy 返回 SOCKS5 97/403 封 IP 时必须 2 次内整商熔断并 100% 切 IPWO，到期仅放单探针。"""
        import proxy_balance as pbal
        import proxy_pool as ppool

        bal = pbal.get_balancer()
        bal.reset_session(clear_vendor_circuit=True)
        opts = {
            "zooproxy_enabled": True,
            "ipwo_enabled": True,
            "proxy_dual_mode": "failover",
            "proxy_multi_country": True,
            "proxy_countries_zoo": "DE,NL,BR",
            "proxy_countries_ipwo": "DE,FR,BR",
            "proxy_max_in_flight_per_cell": 10,
            "concurrency": 45,
        }
        try:
            # 1. 平时 ZooProxy 健康时，failover 模式首位必选 zooproxy（不浪费 IPWO 流量）
            cands0 = bal.rank_candidates(opts, worker_id=0, run_slot=0, limit=6)
            self.assertEqual(cands0[0][0], "zooproxy")
            self.assertTrue(any(c[0] == "ipwo" for c in cands0))

            # 2. 模拟 ZooProxy 返回 curl(97) Received invalid version（即 HTTP 403 forbidden ip）
            err_ban = "ProxyError: Failed to perform, curl: (97) Received invalid version in initial SOCKS5 response."
            self.assertTrue(pbal.is_vendor_fatal_error(err_ban))
            # 下游 Cloudflare 403 无 oai-did 不能误判为厂商封禁
            self.assertFalse(pbal.is_vendor_fatal_error("HTTP 403 无 oai-did"))

            bal.record_outcome(("zooproxy", "DE"), ok=False, err=err_ban)
            bal.record_outcome(("zooproxy", "NL"), ok=False, err=err_ban)
            vc = bal.vendor_circuit_snapshot()
            self.assertTrue(vc["zooproxy"]["open"])
            self.assertGreater(vc["zooproxy"]["remaining_s"], 800.0)

            # 3. reset_session 默认不清空厂商熔断，且后续候选格 100% 全切 IPWO，零请求再打 ZooProxy
            bal.reset_session()
            for wid in range(10):
                cands = bal.rank_candidates(opts, worker_id=wid, run_slot=wid, limit=6)
                self.assertTrue(cands)
                self.assertTrue(all(c[0] == "ipwo" for c in cands), f"应全切 ipwo: {cands}")

            # 4. 若在 resolve_for_run 单次调用途中熔断，立即跳过剩余 zooproxy 格并成功落到 ipwo
            bal.reset_session(clear_vendor_circuit=True)
            calls: list[tuple[str, str]] = []

            def fake_resolve(_opts, cell):
                calls.append(cell)
                if cell[0] == "zooproxy":
                    raise ppool.DynamicProxyError(err_ban)
                return "http://ipwo-ok", f"{cell[0]}/{cell[1]}"

            with mock.patch.object(ppool, "_resolve_cell", side_effect=fake_resolve):
                url, label, cell = ppool.resolve_for_run(opts, worker_id=1, run_slot=1)
            self.assertEqual(url, "http://ipwo-ok")
            self.assertEqual(cell[0], "ipwo")
            # 最多试 2 次 zooproxy 即熔断，立刻跳去 ipwo，不把 3 个 zoo 格都打一遍
            zoo_calls = [c for c in calls if c[0] == "zooproxy"]
            self.assertEqual(len(zoo_calls), 2)

            # 5. 到期半开阶段：只放行 1 个 worker 探针，其余并发 worker 仍全走 IPWO
            bal._vendor_open_until["zooproxy"] = time.time() - 1.0
            c_probe = bal.rank_candidates(opts, worker_id=1, run_slot=1, limit=4)
            c_other = bal.rank_candidates(opts, worker_id=2, run_slot=2, limit=4)
            self.assertEqual(c_probe[0][0], "zooproxy")
            self.assertTrue(all(c[0] == "ipwo" for c in c_other))

            # 半开探针成功 → 立即恢复 ZooProxy
            bal.record_outcome(c_probe[0], ok=True)
            self.assertNotIn("zooproxy", bal.vendor_circuit_snapshot())
            c_back = bal.rank_candidates(opts, worker_id=3, run_slot=3, limit=4)
            self.assertEqual(c_back[0][0], "zooproxy")
        finally:
            bal.reset_session(clear_vendor_circuit=True)


if __name__ == "__main__":
    unittest.main()
