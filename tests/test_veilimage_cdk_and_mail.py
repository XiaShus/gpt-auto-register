"""VeilImage CDK 自动提号、队列切卡、互斥锁、脱敏与 iCloud 中转 JSON 接码单元测试。"""
from __future__ import annotations

import json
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

from mail_providers import MailProviderError, create_mail_provider, parse_import_line  # noqa: E402
from mail_providers.icloud_relay import ICloudRelayProvider, parse_relay_html  # noqa: E402
from webui import auto_loop, db, veilimage_cdk  # noqa: E402


class VeilImageMailProviderTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self._orig_db_path = db.DB_PATH
        db.DB_PATH = Path(self._tmpdir.name) / "test_veil_mail.db"
        db.init_db()

    def tearDown(self) -> None:
        db.DB_PATH = self._orig_db_path
        self._tmpdir.cleanup()

    def test_import_and_parse_veilimage_code_url_uses_icloud_relay_kind(self) -> None:
        line = "orig1@icloud.com----https://mail.veilimage.com/api/v1/code?key=alias_secret_1"
        parsed = parse_import_line(line)
        self.assertEqual(parsed["kind"], "icloud_relay")
        self.assertEqual(parsed["email"], "orig1@icloud.com")
        self.assertEqual(parsed["relay_url"], "https://mail.veilimage.com/api/v1/code?key=alias_secret_1")

        res = db.import_accounts(line, kind="icloud_relay")
        self.assertEqual(res["inserted"], 1)
        acct = db.get_account("orig1@icloud.com")
        self.assertIsNotNone(acct)
        self.assertEqual(acct["kind"], "icloud_relay")
        prov = create_mail_provider("icloud_relay", {}, acct)
        self.assertIsInstance(prov, ICloudRelayProvider)

        # 校验 key 中包含 @ 时不会被 _extract_credentials 误判为 email 或打日志泄露
        key_with_at = "https://mail.veilimage.com/api/v1/code?key=mail_orig1@icloud.com_deadbeef"
        with self.assertNoLogs("mail_providers.icloud_relay", level="WARNING"):
            prov_at = ICloudRelayProvider("orig1@icloud.com", key_with_at)
        self.assertEqual(prov_at._cred.get("key"), "mail_orig1@icloud.com_deadbeef")
        self.assertNotIn("email", prov_at._cred)

    def test_code_api_json_polling_time_window_peek_and_error_redaction(self) -> None:
        relay_url = "https://mail.veilimage.com/api/v1/code?key=alias_super_secret_token"
        prov = ICloudRelayProvider("test@icloud.com", relay_url)
        now = time.time()
        old_iso = time.strftime("%Y-%m-%dT%H:%M:%S.000+00:00", time.gmtime(now - 600))
        fresh_iso = time.strftime("%Y-%m-%dT%H:%M:%S.000+00:00", time.gmtime(now + 1))

        seen_urls: list[str] = []
        responses = iter([
            # 1) 起始快照里有一条旧验证码（不应被当成新码）
            json.dumps({
                "success": True,
                "email": "test@icloud.com",
                "code": "111222",
                "subject": "Your verification code",
                "time": old_iso,
            }),
            # 2) 首轮暂无新码（结构化空响应，不得走 fallback）
            json.dumps({
                "success": False,
                "email": "test@icloud.com",
                "code": "",
                "subject": "",
                "time": "",
            }),
            # 3) peek_otp 命中新码（不写 _seen）
            json.dumps({
                "success": True,
                "email": "test@icloud.com",
                "code": "784207",
                "subject": "Your verification code",
                "time": fresh_iso,
            }),
            # 4) wait_for_otp 紧接着仍能拿到同一新码
            json.dumps({
                "success": True,
                "email": "test@icloud.com",
                "code": "784207",
                "subject": "Your verification code",
                "time": fresh_iso,
            }),
        ])

        class _FakeResp:
            def __init__(self, txt: str):
                self._b = txt.encode("utf-8")

            def read(self):
                return self._b

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        def fake_urlopen(req, timeout=20):
            seen_urls.append(req.full_url)
            return _FakeResp(next(responses))

        with (
            mock.patch("mail_providers.icloud_relay.urllib.request.urlopen", side_effect=fake_urlopen),
            mock.patch("mail_providers.icloud_relay.time.sleep"),
        ):
            # 确保不会走 _parse_fallback
            empty_msgs = parse_relay_html(json.dumps({"success": False, "code": ""}))
            self.assertEqual(empty_msgs, [])

            otp = prov.wait_for_otp("test@icloud.com", timeout=60, issued_after=now)
            # 先验证 wait_for_otp 前两轮命中（快照跳过旧码，空响应继续轮询），然后再测 peek
            self.assertEqual(otp, "784207")
            # /api/ 路径不得附加 all=1&n=20 污染参数
            self.assertTrue(all(u == relay_url for u in seen_urls), f"URL 不应被改写: {seen_urls}")

            # 再测一次：如果验证码在 wait_for_otp 之前刚到（issued_after 之后），peek 和 wait 都能拿到且不被起始快照吞掉
            prov2 = ICloudRelayProvider("test2@icloud.com", relay_url)
            with mock.patch("mail_providers.icloud_relay.urllib.request.urlopen", side_effect=lambda req, timeout=20: _FakeResp(
                json.dumps({
                    "success": True,
                    "email": "test2@icloud.com",
                    "code": "654321",
                    "subject": "Your verification code",
                    "time": fresh_iso,
                })
            )):
                self.assertEqual(prov2.peek_otp("test2@icloud.com", issued_after=now), "654321")
                self.assertEqual(prov2.wait_for_otp("test2@icloud.com", timeout=60, issued_after=now), "654321")

        # HTTP 403 抛出致命错误且不泄露 key
        import urllib.error

        http_403 = urllib.error.HTTPError(relay_url, 403, "Forbidden", {}, None)
        with mock.patch("mail_providers.icloud_relay.urllib.request.urlopen", side_effect=http_403):
            with self.assertRaises(MailProviderError) as ctx:
                prov._fetch()
            self.assertTrue(ctx.exception.fatal)
            self.assertNotIn("alias_super_secret_token", str(ctx.exception))

    def test_messages_api_json_parses_correctly(self) -> None:
        raw = json.dumps({
            "success": True,
            "email": "m@icloud.com",
            "count": 1,
            "messages": [{
                "id": "msg_99",
                "from": "noreply@tm.openai.com",
                "subject": "ChatGPT code 908172",
                "preview": "Your verification code is 908172",
                "date": "2026-12-08T15:00:00+08:00",
            }],
        })
        msgs = parse_relay_html(raw)
        self.assertEqual(len(msgs), 1)
        self.assertEqual(msgs[0]["otp"], "908172")
        self.assertEqual(msgs[0]["uid"], "msg_99")
        self.assertIsNotNone(msgs[0]["ts"])


class VeilImageCDKTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self._orig_db_path = db.DB_PATH
        db.DB_PATH = Path(self._tmpdir.name) / "test_veil_cdk.db"
        db.init_db()
        self._orig_env_id = os.environ.pop("VEILIMAGE_API_IDENTITY", None)

    def tearDown(self) -> None:
        if self._orig_env_id is not None:
            os.environ["VEILIMAGE_API_IDENTITY"] = self._orig_env_id
        else:
            os.environ.pop("VEILIMAGE_API_IDENTITY", None)
        db.DB_PATH = self._orig_db_path
        self._tmpdir.cleanup()

    def test_claim_both_and_original_only_and_zero_secret_leakage(self) -> None:
        os.environ["VEILIMAGE_API_IDENTITY"] = "id_secret_env_9999"
        add_res = db.add_veilimage_cdks("cdk-alpha-secret-1111\n# comment\ncdk-alpha-secret-1111\n", note="主卡")
        self.assertEqual(add_res["added"], 1)
        self.assertEqual(add_res["skipped"], 1)

        calls: list[dict] = []

        def fake_post(url, *, headers, json_body, timeout):
            calls.append({"url": url, "headers": dict(headers), "body": dict(json_body)})
            if "claim-original" in url:
                return 200, {}, json.dumps({
                    "success": True,
                    "data": {
                        "requested": 2,
                        "allocated": 1,
                        "current_balance": 800,
                        "charged": 1,
                        "remaining_balance": 799,
                        "items": [{
                            "email": "orig_only@icloud.com",
                            "api": "https://mail.veilimage.com/api/v1/code?key=alias_orig_only_secret",
                        }],
                    },
                })
            return 200, {}, json.dumps({
                "success": True,
                "data": {
                    "requested": 2,
                    "allocated": 2,
                    "current_balance": 802,
                    "charged": 2,
                    "remaining_balance": 800,
                    "items": [
                        {
                            "email": "orig_a@icloud.com",
                            "api": "https://mail.veilimage.com/api/v1/code?key=alias_a_secret",
                            "split_email": "split_a@icloud.com",
                            "split_api": "https://mail.veilimage.com/api/v1/code?key=alias_sa_secret",
                        },
                        {
                            "email": "orig_b@icloud.com",
                            "api": "https://mail.veilimage.com/api/v1/code?key=alias_b_secret",
                            "split_email": "orig_a@icloud.com",  # 批内去重验证
                            "split_api": "https://mail.veilimage.com/api/v1/code?key=alias_dup",
                        },
                    ],
                },
            })

        mgr = veilimage_cdk.VeilImageAutoClaimManager(
            client_factory=lambda: veilimage_cdk.VeilImageCDKClient(http_post=fake_post)
        )
        res = mgr.claim_now(quantity=2, mode="both", trigger="manual")
        self.assertTrue(res["ok"])
        self.assertEqual(res["allocated"], 2)
        self.assertEqual(res["inserted"], 3)  # orig_a, split_a, orig_b
        self.assertEqual(res["remaining_balance"], 800)
        self.assertEqual(calls[0]["url"], veilimage_cdk.VEILIMAGE_CLAIM_URL)
        self.assertEqual(calls[0]["headers"]["X-CDK-Key"], "cdk-alpha-secret-1111")
        self.assertEqual(calls[0]["headers"]["X-API-Identity"], "id_secret_env_9999")
        self.assertNotIn("cdk-alpha-secret-1111", calls[0]["url"])
        self.assertNotIn("id_secret_env_9999", calls[0]["url"])

        # 确认全部导入为 icloud_relay，且原始与分裂分块排序（避免同邮箱并发 OTP 互串）
        self.assertEqual(db.count_accounts(status="available", kind="icloud_relay"), 3)
        ordered_rows, _ = veilimage_cdk._items_to_account_rows([
            {"email": "a@icloud.com", "api": "https://mail.veilimage.com/api/v1/code?key=k1",
             "split_email": "a+1@icloud.com", "split_api": "https://mail.veilimage.com/api/v1/code?key=k1"},
            {"email": "b@icloud.com", "api": "https://mail.veilimage.com/api/v1/code?key=k2",
             "split_email": "b+1@icloud.com", "split_api": "https://mail.veilimage.com/api/v1/code?key=k2"},
        ], mode="both")
        self.assertEqual(
            [r["email"] for r in ordered_rows],
            ["a@icloud.com", "b@icloud.com", "a+1@icloud.com", "b+1@icloud.com"],
        )

        # original_only 模式
        res2 = mgr.claim_now(quantity=2, mode="original_only", trigger="manual")
        self.assertTrue(res2["ok"])
        self.assertEqual(calls[1]["url"], veilimage_cdk.VEILIMAGE_CLAIM_ORIGINAL_URL)
        self.assertEqual(db.count_accounts(status="available", kind="icloud_relay"), 4)

        # 脱敏校验：配置/状态/返回中绝不含完整 CDK、身份密钥或接码 key
        snap_blob = json.dumps({"status": mgr.status(), "res": res, "res2": res2}, ensure_ascii=False)
        for secret in (
            "cdk-alpha-secret-1111",
            "id_secret_env_9999",
            "alias_a_secret",
            "alias_sa_secret",
            "alias_orig_only_secret",
        ):
            self.assertNotIn(secret, snap_blob)
        self.assertEqual(mgr.status()["cdks"][0]["key_masked"], "cdk-****1111")

    def test_409_auto_switches_to_next_cdk_and_exhausts_gracefully(self) -> None:
        db.add_veilimage_cdks("cdk-first-11111111\ncdk-second-22222222")
        tried_keys: list[str] = []

        def fake_post(url, *, headers, json_body, timeout):
            k = headers["X-CDK-Key"]
            tried_keys.append(k)
            if k == "cdk-first-11111111":
                return 409, {}, json.dumps({"success": False, "message": "余额不足"})
            return 200, {}, json.dumps({
                "success": True,
                "data": {
                    "requested": 10,
                    "allocated": 1,
                    "remaining_balance": 0,
                    "charged": 1,
                    "items": [{
                        "email": "next_card@icloud.com",
                        "api": "https://mail.veilimage.com/api/v1/code?key=alias_next",
                    }],
                },
            })

        mgr = veilimage_cdk.VeilImageAutoClaimManager(
            client_factory=lambda: veilimage_cdk.VeilImageCDKClient(http_post=fake_post)
        )
        res = mgr.claim_now(quantity=10, mode="original_only", trigger="manual")
        self.assertTrue(res["ok"])
        self.assertEqual(tried_keys, ["cdk-first-11111111", "cdk-second-22222222"])
        self.assertEqual(len(res["switched_exhausted"]), 1)

        cdks = db.list_veilimage_cdks()
        self.assertEqual(cdks[0]["status"], "exhausted")
        # 第二张 remaining_balance == 0 也应立即标为 exhausted
        self.assertEqual(cdks[1]["status"], "exhausted")

        # 全部耗尽后再提取应直接返回 no_active_cdk 且不再打上游
        res_empty = mgr.claim_now(quantity=10, mode="original_only", trigger="manual")
        self.assertFalse(res_empty["ok"])
        self.assertEqual(res_empty["reason"], "no_active_cdk")
        self.assertEqual(len(tried_keys), 2)

    def test_401_pauses_and_423_429_backoffs_respect_retry_after(self) -> None:
        db.add_veilimage_cdks("cdk-status-test-9999")
        db.save_veilimage_config({"enabled": True, "low_watermark": 100, "claim_quantity": 50})
        os.environ["VEILIMAGE_API_IDENTITY"] = "secret-identity-token-xyz"

        # 1) 423 -> 冷却 600s
        mgr_423 = veilimage_cdk.VeilImageAutoClaimManager(
            client_factory=lambda: veilimage_cdk.VeilImageCDKClient(
                http_post=lambda *a, **kw: (423, {}, json.dumps({"message": "兑换暂时关闭"}))
            )
        )
        r423 = mgr_423.maybe_auto_claim(reason="test")
        self.assertFalse(r423["ok"])
        self.assertEqual(r423["reason"], "paused_423")
        self.assertGreater(mgr_423.status()["cooldown_remaining_s"], 500)

        # 冷却期间 auto_claim 跳过不发请求
        r_skip = mgr_423.maybe_auto_claim(reason="test")
        self.assertTrue(r_skip["skipped"])
        self.assertEqual(r_skip["reason"], "cooldown")

        # 2) 429 -> 严格遵循 Retry-After
        db.set_veilimage_runtime_state(cooldown_until=0.0)
        mgr_429 = veilimage_cdk.VeilImageAutoClaimManager(
            client_factory=lambda: veilimage_cdk.VeilImageCDKClient(
                http_post=lambda *a, **kw: (429, {"Retry-After": "123"}, json.dumps({"message": "too fast"}))
            )
        )
        r429 = mgr_429.maybe_auto_claim(reason="test")
        self.assertEqual(r429["reason"], "rate_limited")
        self.assertEqual(r429["cooldown_seconds"], 123)

        # 3) 401 -> auth_paused=True，脱敏告警且绝不泄露密钥
        db.set_veilimage_runtime_state(cooldown_until=0.0)
        mgr_401 = veilimage_cdk.VeilImageAutoClaimManager(
            client_factory=lambda: veilimage_cdk.VeilImageCDKClient(
                http_post=lambda *a, **kw: (401, {}, json.dumps({"message": "bad id secret-identity-token-xyz"}))
            )
        )
        r401 = mgr_401.maybe_auto_claim(reason="test")
        self.assertEqual(r401["reason"], "auth_or_config")
        self.assertTrue(db.get_veilimage_config()["auth_paused"])
        self.assertNotIn("secret-identity-token-xyz", r401["error"])
        self.assertTrue(mgr_401.maybe_auto_claim(reason="test")["skipped"])

    def test_mutex_prevents_concurrent_double_charge(self) -> None:
        db.add_veilimage_cdks("cdk-mutex-12345678")
        db.save_veilimage_config({"enabled": True, "low_watermark": 100, "claim_quantity": 10})
        entered = threading.Event()
        release = threading.Event()
        call_count = {"n": 0}

        def slow_post(url, *, headers, json_body, timeout):
            call_count["n"] += 1
            entered.set()
            release.wait(timeout=3.0)
            return 200, {}, json.dumps({
                "success": True,
                "data": {
                    "requested": 10,
                    "allocated": 1,
                    "remaining_balance": 99,
                    "charged": 1,
                    "items": [{
                        "email": "mutex_ok@icloud.com",
                        "api": "https://mail.veilimage.com/api/v1/code?key=alias_mutex",
                    }],
                },
            })

        mgr = veilimage_cdk.VeilImageAutoClaimManager(
            client_factory=lambda: veilimage_cdk.VeilImageCDKClient(http_post=slow_post)
        )
        results: list[dict] = []

        def t1():
            results.append(mgr.maybe_auto_claim(reason="w1"))

        th = threading.Thread(target=t1)
        th.start()
        self.assertTrue(entered.wait(timeout=2.0))
        # 并发第二个请求不得阻塞也不得重复扣费
        r2 = mgr.maybe_auto_claim(reason="w2")
        self.assertEqual(r2["reason"], "in_flight")
        release.set()
        th.join(timeout=3.0)
        self.assertEqual(call_count["n"], 1)
        self.assertTrue(results[0]["ok"])

    def test_auto_loop_and_active_mail_count_integration(self) -> None:
        # 号池里先塞 200 个 outlook（模拟历史预留），但当前 mail_source 是 icloud_relay（0 个可用）
        con = db._conn()
        try:
            for i in range(5):
                con.execute(
                    "INSERT INTO outlook_accounts(email, kind, status, imported_at) VALUES (?, 'outlook', 'available', ?)",
                    (f"o{i}@hotmail.com", time.time()),
                )
            con.commit()
        finally:
            con.close()
        db.set_setting("mail_source", "icloud_relay")
        # 必须只数 icloud_relay (0)，不被 outlook (5) 遮蔽
        self.assertEqual(db.count_active_mail_available(), 0)

        # AutoLoop._maybe_replenish_veilimage 触发自动补号
        db.add_veilimage_cdks("cdk-autoloop-8888")
        db.save_veilimage_config({"enabled": True, "low_watermark": 100, "claim_quantity": 5})

        def fake_post(url, *, headers, json_body, timeout):
            return 200, {}, json.dumps({
                "success": True,
                "data": {
                    "requested": 5,
                    "allocated": 1,
                    "remaining_balance": 99,
                    "charged": 1,
                    "items": [{
                        "email": "loop1@icloud.com",
                        "api": "https://mail.veilimage.com/api/v1/code?key=alias_l1",
                        "split_email": "loop1_s@icloud.com",
                        "split_api": "https://mail.veilimage.com/api/v1/code?key=alias_l1s",
                    }],
                },
            })

        fake_mgr = veilimage_cdk.VeilImageAutoClaimManager(
            client_factory=lambda: veilimage_cdk.VeilImageCDKClient(http_post=fake_post)
        )
        ctrl = auto_loop.AutoLoopController()
        with mock.patch.object(auto_loop.veilimage_cdk, "CONTROLLER", fake_mgr):
            rep = ctrl._maybe_replenish_veilimage("auto_loop_low_watermark")
        self.assertTrue(rep["ok"])
        self.assertEqual(rep["inserted"], 2)
        self.assertEqual(db.count_active_mail_available(), 2)


        # 再验证 remaining_balance < claim_quantity 时自动截断请求量避免浪费残余余额
        db.add_veilimage_cdks("cdk-small-rem-555555")
        cdks_all = db.list_veilimage_cdks()
        small_id = cdks_all[-1]["id"]
        db.update_veilimage_cdk(cdks_all[0]["id"], status="exhausted")
        db.update_veilimage_cdk(small_id, remaining_balance=15)
        small_calls: list[int] = []

        def fake_post_small(url, *, headers, json_body, timeout):
            small_calls.append(json_body["quantity"])
            return 200, {}, json.dumps({
                "success": True,
                "data": {
                    "requested": json_body["quantity"],
                    "allocated": 1,
                    "remaining_balance": 0,
                    "charged": 1,
                    "items": [{
                        "email": "small_rem@icloud.com",
                        "api": "https://mail.veilimage.com/api/v1/code?key=alias_small",
                    }],
                },
            })

        mgr_small = veilimage_cdk.VeilImageAutoClaimManager(
            client_factory=lambda: veilimage_cdk.VeilImageCDKClient(http_post=fake_post_small)
        )
        res_small = mgr_small.claim_now(quantity=200, mode="original_only", trigger="manual")
        self.assertTrue(res_small["ok"])
        self.assertEqual(small_calls, [15])
        self.assertEqual(db.list_veilimage_cdks()[-1]["status"], "exhausted")


if __name__ == "__main__":
    unittest.main()
