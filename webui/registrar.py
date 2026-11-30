"""注册 worker：调 auth_flow.run_register，并把日志/状态实时推到队列。

每个注册任务跑在独立线程；通过 `RunLogger` 把 `logging` 记录 + tail 状态推
到队列，前端用 SSE 实时收日志。
"""
from __future__ import annotations

import logging
import os
import queue
import sys
import threading
import time
import traceback
import uuid
from pathlib import Path
from typing import Any, Optional

ROOT = Path(__file__).resolve().parents[1]  # gpt-outlook-register/
sys.path.insert(0, str(ROOT))

from config import Config  # noqa: E402
from auth_flow import AuthFlow  # noqa: E402
from mail_providers import (  # noqa: E402
    MailProviderError,
    create_mail_provider,
    get_provider_class,
)
from sms_provider import PhoneCallbackController  # noqa: E402

from . import db  # noqa: E402

# run_id -> queue of log strings; sentinel = None 表示流结束
_run_queues: dict[str, queue.Queue] = {}
_run_queue_finished_at: dict[str, float] = {}
_lock = threading.Lock()
_RUN_QUEUE_MAX_ITEMS = 2000
_RUN_QUEUE_TTL_SECONDS = 60.0
_RUN_QUEUE_MAX_FINISHED = 100


def _safe_queue_put(q: queue.Queue, item: Any) -> None:
    """有界队列写入：满时丢弃最旧日志，防止无人订阅 SSE 时单 run 内存膨胀。"""
    try:
        q.put_nowait(item)
        return
    except queue.Full:
        pass
    try:
        q.get_nowait()
    except queue.Empty:
        pass
    try:
        q.put_nowait(item)
    except queue.Full:
        pass


def _prune_finished_run_queues(now: Optional[float] = None) -> int:
    """回收已结束且超过 TTL 或超出数量上限的日志队列，杜绝无人值守模式内存泄漏。"""
    ts = time.time() if now is None else float(now)
    removed = 0
    with _lock:
        expired = [
            rid
            for rid, fin_at in _run_queue_finished_at.items()
            if (ts - fin_at) >= _RUN_QUEUE_TTL_SECONDS
        ]
        for rid in expired:
            _run_queue_finished_at.pop(rid, None)
            if _run_queues.pop(rid, None) is not None:
                removed += 1
        if len(_run_queue_finished_at) > _RUN_QUEUE_MAX_FINISHED:
            overflow = sorted(_run_queue_finished_at.items(), key=lambda kv: kv[1])
            drop_n = len(_run_queue_finished_at) - _RUN_QUEUE_MAX_FINISHED
            for rid, _ in overflow[:drop_n]:
                _run_queue_finished_at.pop(rid, None)
                if _run_queues.pop(rid, None) is not None:
                    removed += 1
    return removed

# 当前线程正在跑哪个 run。
# ⚠️ 为什么需要这个：QueueLogHandler 是挂在 **root logger** 上的，而 root logger
#    是进程全局的。auto_loop 并发时 N 个 run 各挂一个 handler，每条日志会被
#    广播进**所有** run 的文件和 SSE 流 —— 实测 2026-08-04 三 worker 并发，
#    一个号的记录同时出现在 3 个 .log 里，WebUI 上三个号的日志搅在一起，
#    而 "[4/10] 获取 Sentinel Token..." 这类行不带邮箱，根本分不清是谁的。
#
#    注册链路（auth_flow / mail_providers / sentinel）内部不开任何线程，
#    一个 run 的日志全在自己那条线程上产生，所以线程绑定就能干净切开。
_current_run = threading.local()

LOG_DIR = Path(__file__).resolve().parent / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)


class QueueLogHandler(logging.Handler):
    """把 logging 记录扔进 run queue + 写 log 文件。

    只收**本 run 线程**产生的日志，见 emit 里的过滤。
    """

    def __init__(self, run_id: str, log_file: Path):
        super().__init__()
        self.run_id = run_id
        self._fh = open(log_file, "a", encoding="utf-8")
        self.setFormatter(logging.Formatter(
            "%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        ))

    def emit(self, record: logging.LogRecord):
        try:
            # emit 是在**打日志的那条线程**里同步跑的，所以这里读到的就是
            # 日志产生者的 run_id。严格只收本 run 线程产生的日志，避免把
            # auto_loop / 代理预检（zooproxy/ipwo）/ proxy_balance / uvicorn 等
            # rid=None 的全局线程日志广播到所有并发 run 的 .log 和 SSE 流中。
            rid = getattr(_current_run, "run_id", None)
            if rid != self.run_id:
                return
            msg = self.format(record)
            self._fh.write(msg + "\n")
            self._fh.flush()
            q = _run_queues.get(self.run_id)
            if q is not None:
                _safe_queue_put(q, msg)
        except Exception:
            pass

    def close(self):
        try:
            self._fh.close()
        except Exception:
            pass
        super().close()


def _emit_status(run_id: str, kind: str, payload: dict | str = ""):
    """前端约定：以 `__EVENT__:` 开头的行被解析成 JSON 状态事件。"""
    import json as _json
    q = _run_queues.get(run_id)
    if q is None:
        return
    body = payload if isinstance(payload, dict) else {"message": str(payload)}
    body["kind"] = kind
    _safe_queue_put(q, "__EVENT__:" + _json.dumps(body, ensure_ascii=False))


# 网络/环境层错误特征：命中任一就把号放回 available（号本身没问题，是环境炸了）
_NETWORK_ERROR_PATTERNS = [
    "tls", "ssl", "sslerror", "connection", "connect error", "timeout", "timed out",
    "proxy", "socks", "dns", "name resolution", "name or service",
    "cloudflare", "just a moment", "403 forbidden",
    "csrf token 获取失败", "csrf token 失败",
    "/sentinel/req", "sentinel /req", "sentinel quickjs",
    "check_proxy 失败", "网络预检查",
    "curl: (35)", "curl: (28)", "curl: (6)", "curl: (7)",
    "remote disconnected", "connection reset", "connection aborted",
    "max retries exceeded",
]

# 会话/风控层错误：不算号的错（号还能用），但重试收益会迅速衰减，
# 且**不能无限重试**。单独归类是为了让 registrar 走 attempts 熔断，
# 而不是像网络错误那样无条件 release 回池（那正是毒邮箱被跑 33 次的成因）。
_FLAGGED_ERROR_PATTERNS = [
    "invalid_state",
    "http 409",
    "status=409",
    "session is no longer valid",
]

# 同一邮箱最多尝试几次。实测重试确实有收益（第 4 次仍有 ~69% 成功），
# 所以不能一刀切禁重试；但长尾（有号被跑 27/33 次）是纯浪费，必须封顶。
# 可用 AUTO_MAX_EMAIL_ATTEMPTS 覆盖。
def _max_email_attempts() -> int:
    raw = (os.getenv("AUTO_MAX_EMAIL_ATTEMPTS") or "").strip()
    try:
        return max(1, int(raw)) if raw else 5
    except ValueError:
        return 5


def classify_error(err: str, mail_source: str = "") -> str:
    """分类错误：'network'（环境/代理问题，号无辜）/ 'account'（号本身有问题）/ 'flagged'（会话/风控）/ 'unknown'。

    mail_source 用来问 provider 要不要豁免某些模式 —— 比如 iCloud 中转号
    本来就是买的老号，"已有账号"是正常流程不是失败（见
    MailProvider.accepts_existing_account）。留空则按最严格的规则判。
    """
    s = (err or "").lower()

    account_patterns = [
        "wrong_email_otp_code", "invalid_grant", "imap xoauth2",
        "outlook imap account unusable", "user is authenticated but not connected",
        "outlook refresh failed", "authentication failed", "authenticate failed",
        "outlook otp timeout", "registration_disallowed",
        "已有账号", "账号被", "refresh_token 失效",
    ]
    if mail_source:
        try:
            exempt = get_provider_class(mail_source).accepts_existing_account
        except MailProviderError:
            exempt = False  # 未知来源 —— 按默认最严格规则走
        # ⚠️ 用 if-in 而不是裸 remove()：上面的模式表将来被人改动/重排后，
        #    remove 抛的 ValueError 会跟 get_provider_class 的错混在同一个
        #    except 里被一起吞掉，豁免静默失效且没人看得出来。
        if exempt and "已有账号" in account_patterns:
            account_patterns.remove("已有账号")

    # 先匹配 account 特征（更具体），避免子串误命中（如 "outlook OTP timeout" 含 "timeout"）
    if any(p in s for p in account_patterns):
        return "account"
    # 再匹配 flagged（409/invalid_state 常同时含 "timeout"/"connection" 等泛化词）
    if any(p in s for p in _FLAGGED_ERROR_PATTERNS):
        return "flagged"
    if any(p in s for p in _NETWORK_ERROR_PATTERNS):
        return "network"
    return "unknown"


def _do_register(
    run_id: str,
    account: dict,
    options: dict,
    log_file: Path,
):
    """实际注册任务。

    options:
        want_access_token: bool
        want_session_token: bool
        want_refresh_token: bool
        proxy: Optional[str]
        otp_timeout: int
        allow_existing_login: bool
    """
    # 先认领本线程，再挂 handler —— 顺序不能反：中间要是有日志产生，
    # 没打标记的话会被广播到其他并发 run 的日志里去。
    _current_run.run_id = run_id

    handler = QueueLogHandler(run_id, log_file)
    handler.setLevel(logging.INFO)
    root_logger = logging.getLogger()
    root_logger.addHandler(handler)
    # 第一次需要的话提到 INFO 级别
    if root_logger.level > logging.INFO or root_logger.level == 0:
        root_logger.setLevel(logging.INFO)

    email = account["email"]
    # 提前读取，避免在 try 块前异常时 except 引用未定义
    mail_source = db.get_setting("mail_source", "outlook")
    # 要不要操作号池（mark_done / mark_failed / release）由 provider 声明的
    # pooled 决定。未知 kind 时保守当池化处理 —— 号池里真有这行的话
    # 至少不会漏掉状态回写，把号永远卡在 in_use。
    try:
        is_pooled = get_provider_class(mail_source).pooled
    except MailProviderError:
        is_pooled = True

    proxy_cell = None
    proxy_label = ""
    proxy_run_ok = False
    proxy_run_err = ""

    try:
        # 本次注册专属的配置覆盖。
        # ⚠️ 以前是写 os.environ + finally 还原，但 auto_loop 并发跑多个 worker，
        #    os.environ 是**进程全局**的：A 设的 OTP_TIMEOUT/WEBUI_ALLOW_LOGIN 会被
        #    B 读到，B 跑完还原成 A 之前的值，A 后半程就用上别人的配置了。
        #    现在整个 dict 直接传给 AuthFlow，只挂在实例上，谁都污染不到谁。
        env_overrides = {}
        # outlook 接码邮箱常被 OpenAI 走 passwordless_signup 流程（新号收码而非设密码），
        # auth_flow 会误判为"已有账号"分支 → 不设 WEBUI_ALLOW_LOGIN 会 fast-fail。
        # 单号 WebUI 场景下 fast-fail 没意义（批量跑才需要"跳过被识别的号"），故强制 ON。
        env_overrides["WEBUI_ALLOW_LOGIN"] = "1"
        try:
            otp_sec = int(options.get("otp_timeout") or 0)
        except (TypeError, ValueError):
            otp_sec = 0
        env_overrides["OTP_TIMEOUT"] = str(max(90, otp_sec or 90))
        env_overrides.setdefault("OTP_GRAPH_TIMEOUT", "70")
        env_overrides.setdefault("OTP_IMAP_TIMEOUT", "25")
        env_overrides.setdefault("OTP_POLL_INTERVAL", "1.5")
        # 用户不要 refresh_token → 直接跳过 Codex OAuth（每次都失败浪费 ~10s + 一堆告警）
        if not options.get("want_refresh_token", False):
            env_overrides["SKIP_OAUTH_TOKEN_EXCHANGE"] = "1"
            env_overrides["OAUTH_CODEX_RT_EXCHANGE"] = "0"
            env_overrides["OAUTH_CODEX_RT_BEFORE_CALLBACK"] = "0"
        else:
            env_overrides["OAUTH_CODEX_RT_EXCHANGE"] = "1"
            env_overrides["OAUTH_CODEX_RT_ALLOW_RETRY"] = "1"
            env_overrides["OAUTH_CODEX_RT_MAX_ATTEMPTS"] = "3"
            env_overrides["OAUTH_CODEX_ADD_PHONE_REFRESH_RETRY"] = "1"
        # PROXY 走 cfg.proxy，无需 env

        cfg = Config()
        cfg.proxy = (options.get("proxy") or "").strip() or None
        # 换出口 IP 回调：AutoLoop 注入时用它；单次注册在下面自行解析格子后补上。
        rotate_cb = options.get("proxy_rotate")
        if callable(rotate_cb):
            cfg.proxy_rotate = rotate_cb
        if not cfg.proxy:
            try:
                from proxy_pool import (
                    DynamicProxyError,
                    dynamic_proxy_enabled,
                    resolve_for_run,
                    rotate_cell_proxy,
                )
            except ImportError:
                dynamic_proxy_enabled = lambda _o: bool(_o.get("zooproxy_enabled"))  # noqa: E731
                resolve_for_run = None
                rotate_cell_proxy = None
                DynamicProxyError = RuntimeError  # type: ignore

            if dynamic_proxy_enabled(options) and resolve_for_run is not None:
                slot = int(time.time()) // 5
                try:
                    cfg.proxy, proxy_label, proxy_cell = resolve_for_run(
                        options, worker_id=0, run_slot=slot
                    )
                    if rotate_cell_proxy is not None and proxy_cell is not None:
                        cfg.proxy_rotate = (
                            lambda cell=proxy_cell: rotate_cell_proxy(options, cell)
                        )
                    logging.getLogger("registrar").info(
                        "[register] 动态代理 %s: %s",
                        proxy_label,
                        cfg.proxy.split("@")[-1],
                    )
                except DynamicProxyError as e:
                    raise RuntimeError(str(e)) from e

        # ─ 邮箱来源路由 ─
        # 原来是 if cf_temp / else outlook 的写死分支，加一种邮箱就得回来改。
        # 现在交给注册表工厂：provider 自己从 settings + account 里取需要的字段。
        mail = create_mail_provider(mail_source, db.get_mail_settings(), account)
        logging.getLogger("registrar").info(
            f"[register] 邮箱来源: {mail_source} ({mail.display_name})"
        )

        # ─ 2FA 绑定钩子：插在「拿到 session」和「Codex 授权」之间 ─
        #   主人指定的顺序：注册完 → 绑 2FA → Codex 授权 → 接码。
        #   2FA 必须有 access_token 才能打 mfa/enroll，而 at 只能从 get_auth_session 拿，
        #   所以这是唯一「已有 at 且 Codex 还没跑」的位置（见 auth_flow.py 那处注释）。
        #   钩子里绑成了就把结果存进 _tfa_box，run_register 返回后直接取，不再重绑。
        _tfa_box: dict = {}

        def _bind_2fa_hook(_flow, at: str) -> None:
            # ⚠️ 这里**不查密码**。快路径 bind_totp_2fa_inline 只拿 access_token 打
            #    mfa_info / enroll / activate，全程不碰密码（two_factor.py:153）。
            #    以前拿 flow.result.password 当门禁，把**重跑的老号全挡在门外**：
            #    老号被 OpenAI 认成已有账号 → 本轮不走 register_password →
            #    内存里密码是空的（真密码在库里，靠下面那段回读补），于是 at 明明齐活
            #    也绑不上（实测一个重跑的老号：at 长度 1762 齐活，却被跳过）。
            from .two_factor import bind_totp_2fa_inline
            info = bind_totp_2fa_inline(_flow, at)
            if info and info.get("secret"):
                _tfa_box.update(info)
                # ★ 一拿到 secret 立刻落盘，别等后面 Codex 授权 + 接码那几分钟。
                #   接码太久用户一关进程，_tfa_box 内存里的 secret 就永久没了，
                #   而 secret 一次性下发、服务端取不回（跟 _save_password_early 同理）。
                #   ⚠️ 必须用【真正的注册邮箱】flow.result.email，绝不能用外层 email：
                #      非池化 provider（CF 等）外层 email 是占位符
                #      xxx_placeholder_N@placeholder.local，用它落盘会跟后面 save_registered
                #      的真实邮箱对不上 —— 库里凭空多出一条占位垃圾行（两行）。
                #      run_register 一开头就设了 result.email（auth_flow.py:3102），
                #      走到这个钩子时它必然已是真实邮箱；取不到再退回外层 email 兜底。
                #   这里绝不能拖垮注册，包一层 try：落盘失败也还有 _tfa_box 兜着。
                try:
                    real_email = getattr(getattr(_flow, "result", None), "email", "") or email
                    db.save_totp_early(real_email, info["secret"], info.get("factor_id", ""))
                    logging.getLogger("registrar").info(
                        f"[register] 2FA secret 已早落盘 email={real_email}"
                    )
                except Exception as e:
                    logging.getLogger("registrar").warning(
                        f"[register] 2FA secret 早落盘失败（内存仍保留）: {e}"
                    )

        def _account_callback_for_flow(email: str) -> dict:
            """从数据库加载账号凭证（密码和 totp_secret）供 AuthFlow 登录时使用。

            用于既有账号登录场景：当服务端返回 mfa-challenge 时，AuthFlow 需要
            totp_secret 来计算 6 位动态码完成 2FA 验证。
            """
            try:
                data = db.get_registered(email)
                if data:
                    return {
                        "password": data.get("password", ""),
                        "totp_secret": data.get("totp_secret", ""),
                    }
            except Exception as e:
                logging.getLogger("registrar").warning(f"[register] account_callback 异常: {e}")
            return {}

        registration_driver = (
            str(options.get("registration_driver") or "chatgpt").strip().lower()
        )
        flow = None
        _emit_status(run_id, "phase", {"phase": "starting", "email": email})
        logging.getLogger("registrar").info(
            f"[register] 开始: {email} driver={registration_driver}"
        )

        partial = False
        d: dict
        if registration_driver == "platform":
            from .platform_register_flow import run_platform_registration

            def _platform_phase(phase: str, payload: dict) -> None:
                _emit_status(run_id, "phase", {"phase": phase, **payload})

            d = run_platform_registration(
                email=email,
                proxy=cfg.proxy,
                mail_provider=mail,
                otp_timeout=otp_sec or 180,
                emit_phase=_platform_phase,
            )
        else:
            flow = AuthFlow(
                cfg,
                sms_callback=_build_sms_callback(run_id),
                env_overrides=env_overrides,
                on_password=_save_password_early,
                on_session_ready=_bind_2fa_hook if options.get("want_2fa") else None,
                account_callback=_account_callback_for_flow,
            )
        try:
            if flow is not None:
                result = flow.run_register(mail)
                d = result.to_dict()
        except RuntimeError as e:
            if flow is None:
                raise
            # 部分凭证也算成功（OTP 验证通过 + create_account 成功 → flow.result 有 token）
            d = flow.result.to_dict()
            need_access = options.get("want_access_token", True)
            need_session = options.get("want_session_token", True)
            need_refresh = options.get("want_refresh_token", False)
            # 用户勾选的凭证全拿到 → 算正常完成（不视为 partial）
            wanted_ok = (
                (not need_access or d.get("access_token"))
                and (not need_session or d.get("session_token"))
                and (not need_refresh or d.get("refresh_token"))
            )
            has_any = bool(
                d.get("access_token") or d.get("refresh_token") or d.get("session_token")
            )
            if wanted_ok and has_any:
                logging.getLogger("registrar").warning(
                    f"[register] 流程末段异常但用户勾选的凭证已齐: {e}"
                )
            elif has_any:
                partial = True
                logging.getLogger("registrar").warning(
                    f"[register] 部分凭证 (缺用户勾选的某项): {e}"
                )
            else:
                raise

        # ─ 用户选项过滤：未勾选的字段从结果里抹掉，DB 只存用户想要的
        full = d
        d = {
            "email": full.get("email", ""),
            "password": full.get("password", ""),
        }
        if options.get("want_access_token", True):
            d["access_token"] = full.get("access_token", "")
        if options.get("want_session_token", True):
            d["session_token"] = full.get("session_token", "")
            d["cookie_header"] = full.get("cookie_header", "")  # 同样是浏览器注入用
        if options.get("want_refresh_token", False):
            d["refresh_token"] = full.get("refresh_token", "")
            d["id_token"] = full.get("id_token", "")

        # ─ 密码回读：必须在 2FA 之前 ─
        # ⚠️ d 是**本轮内存里**的结果，它不一定知道这个号有密码：
        #    重跑一个之前设过密码的邮箱时，OpenAI 会认成已有账号 → passwordless_login
        #    → register_password 根本不执行 → d["password"] 是空的，
        #    但上一轮 save_password_early 存的密码还在库里。
        #    两个下游都要它：① 2FA 慢路径要用密码重走 login 链；
        #    ② 前端 done 事件 `v-if="lastRunResult.password"` 判空会把密码行
        #       连同两个复制按钮一起藏掉，主人会以为密码丢了。
        #    以前这段在 2FA **之后**，于是老号在 2FA 眼里永远"无密码"→ 被跳过。
        #    只在 d 里密码为空时查一次，正常路径零额外开销。
        if not (d.get("password") or "").strip():
            try:
                _saved = db.get_registered(d.get("email") or "")
                _pw = ((_saved or {}).get("password") or "").strip()
                if _pw:
                    d["password"] = _pw
                    logging.getLogger("registrar").info(
                        "[register] 本轮未设密码，沿用库中已存密码（上一轮 register_password 留下的）"
                    )
            except Exception as e:
                logging.getLogger("registrar").warning(f"[register] 回读已存密码失败: {e}")

        # ─ 可选：绑定 TOTP 2FA（仅用户勾选 want_2fa 时才跑） ─
        #   正常情况上面的 on_session_ready 钩子已经在【Codex 授权之前】绑完了，
        #   这里只是兜底：钩子没跑到（run_register 中途抛异常走 partial 分支、
        #   或那时 access_token 还是空）时再补一次。
        #   兜底本身也是先快后慢两条路（见 two_factor.py 模块头）：
        #     快 bind_totp_2fa_inline —— 直接复用刚跑完注册的 flow + access_token，
        #        6.2s 搞定，零 PoW 零邮件（实测 2026-08-08 <测试号>@<自建域>
        #        四个请求全 200，mfa_enabled=true）。
        #     慢 bind_totp_2fa —— 新起 AuthFlow 重走 login 正式链，约 40s + 一次 PoW
        #        + 一封验证码邮件。只在快路径没成时兜底。
        #   失败仅告警、绝不废掉已注册成功的号；secret 一次性下发，成功即随 d 落库+推前端。
        #   ⚠️ 入口条件**不查密码**：快路径只要 access_token。密码只是慢路径
        #      （重走 login 链）的前提，所以判断挪到回落那一步再做。
        if options.get("want_2fa") and registration_driver != "platform":
            _emit_status(run_id, "phase", {"phase": "binding_2fa", "email": d.get("email")})
            try:
                from .two_factor import bind_totp_2fa, bind_totp_2fa_inline
                # 钩子（Codex 授权之前那次）已经绑好就直接用，别再打一遍 enroll
                tinfo = dict(_tfa_box) if _tfa_box.get("secret") else None
                if not tinfo:
                    tinfo = bind_totp_2fa_inline(flow, full.get("access_token", ""))
                if not (tinfo and tinfo.get("secret")):
                    # 慢路径要拿密码重登一次（~40s + PoW + 再收一封码）。
                    # 批量全链路默认跳过：号已经注册成功，为绑 2FA 再卡 40s
                    # 会把吞吐打回「合并直注册之前」那种体感。单号 WebUI 仍可
                    # 显式 allow_2fa_slow_fallback=true。
                    allow_slow = bool(options.get("allow_2fa_slow_fallback"))
                    if allow_slow and (d.get("password") or "").strip():
                        logging.getLogger("registrar").info(
                            "[register] 2FA 快路径未成，回落重走登录链..."
                        )
                        tinfo = bind_totp_2fa(
                            cfg, d.get("email", ""), d.get("password", ""),
                            mail_provider=mail, env_overrides=env_overrides,
                        )
                    elif not allow_slow:
                        logging.getLogger("registrar").warning(
                            "[register] 2FA 快路径未成，批量跳过慢路径（~40s）"
                        )
                    else:
                        logging.getLogger("registrar").warning(
                            "[register] 2FA 快路径未成，且该号无密码（库里也没有），"
                            "慢路径走不了，跳过绑定"
                        )
                if tinfo and tinfo.get("secret"):
                    d["totp_secret"] = tinfo["secret"]
                    d["totp_factor_id"] = tinfo.get("factor_id", "")
                    logging.getLogger("registrar").info(
                        f"[register] 2FA 绑定成功 email={d.get('email')}"
                    )
                    _emit_status(run_id, "phase", {"phase": "2fa_bound", "email": d.get("email")})
                else:
                    logging.getLogger("registrar").warning(
                        "[register] 2FA 绑定未成功（账号仍有效，仅未绑 2FA）"
                    )
            except Exception as e:
                logging.getLogger("registrar").warning(
                    f"[register] 2FA 绑定异常（账号仍有效）: {e}"
                )
        # 落库（密码已在 2FA 之前回读补齐，这里 d 里该有的都有了）
        db.save_registered(d)
        # 非池化 provider 的 email 是虚拟占位（xxx_placeholder_N@placeholder.local），
        # 号池里根本没这行，不能去 mark。判据用 provider 的 pooled，不写死 kind。
        if is_pooled:
            db.mark_done(email)

        # ─ 可选：导出到 CPA / SUB2API 面板（仅勾选启用时才执行） ─
        if not options.get("defer_panel_export"):
            _try_export_to_panels(run_id, d, options)

        result_summary = {
            "email": d.get("email"),
            # 密码走明文推给前端：token 只给长度是因为太长且必须点按钮复制，
            # 但密码是随机 16 位、用户注册完第一件事就是拿去登录，
            # 藏在「查看凭证」弹窗里等于每次都要多点两下。
            # 这是本机自用工具，SSE 只发给本地浏览器，不外传。
            "password": d.get("password") or "",
            "access_token_len": len(d.get("access_token") or ""),
            "session_token_len": len(d.get("session_token") or ""),
            "refresh_token_len": len(d.get("refresh_token") or ""),
            # 2FA secret 一次性下发、服务端取不回，明文推前端让用户当场导入验证器
            # （理由同密码；本机自用工具，SSE 只发本地浏览器）。未绑则为空串。
            "totp_secret": d.get("totp_secret") or "",
            "partial": partial,
        }
        _emit_status(run_id, "done", result_summary)
        logging.getLogger("registrar").info(
            f"[register] 完成 email={d.get('email')} "
            f"pw={d.get('password') or '(无)'} "
            f"at={result_summary['access_token_len']} "
            f"st={result_summary['session_token_len']} "
            f"rt={result_summary['refresh_token_len']}"
        )
        db.finish_run(run_id, "done")
        proxy_run_ok = True

    except Exception as e:
        err = str(e)
        proxy_run_err = err
        category = classify_error(err, mail_source)
        logging.getLogger("registrar").error(f"[register] 失败 (category={category}): {err}")
        # ⚠️ 密码是在 register_password 里现生成的，只活在内存里。
        #    走到这里说明 save_registered 没执行过 —— 但 POST user/register 可能**已经成功**，
        #    OpenAI 那边账号连同这个密码已经建好了，只是后续步骤（发码/验证/建账户）挂了。
        #    不打出来的话这个号就成了谁也登不进去的孤儿。这里只写日志不落库，
        #    避免把没有任何 token 的半成品塞进「注册结果」表里。
        try:
            if flow is not None:
                _pw = (flow.result.password or "").strip()
                if _pw:
                    logging.getLogger("registrar").error(
                        f"[register] 该号已生成密码，请自行留存: {flow.result.email or email} / {_pw}"
                    )
        except Exception:
            pass  # flow 还没建出来（异常发生在 AuthFlow 之前），没密码可救
        if category != "account":
            logging.getLogger("registrar").error(traceback.format_exc())
        # 非池化 provider 没有号池记录，不操作
        if is_pooled:
            if category == "account":
                db.mark_failed(email, f"[{category}] {err}")
            else:
                # 网络/会话层失败：计一次尝试，到上限才熔断。
                # 以前对 network 一律 release，等于给死号无限续命。
                attempts = db.bump_attempts(email)
                limit = _max_email_attempts()
                if attempts >= limit:
                    db.mark_failed(
                        email,
                        f"[{category}] 累计尝试 {attempts} 次仍未成功，已熔断: {err}",
                    )
                    logging.getLogger("registrar").warning(
                        f"[register] {email} 已达尝试上限 {limit}（category={category}），"
                        "标记 failed 停止重试"
                    )
                else:
                    db.release_unused(email)
                    logging.getLogger("registrar").warning(
                        f"[register] {email} 判定为{category}类错误"
                        f"（第 {attempts}/{limit} 次），号已 release 回 available"
                    )
        db.finish_run(run_id, "failed", err, category=category)
        _emit_status(run_id, "error", {"message": err, "category": category})

    finally:
        # 显式关闭 curl_cffi / requests HTTP 会话，避免 libcurl 底层句柄与缓冲区在多线程下滞留
        try:
            if flow is not None and getattr(flow, "session", None) is not None:
                flow.session.close()
        except Exception:
            pass
        if proxy_cell is not None:
            try:
                from proxy_pool import finish_proxy_run

                finish_proxy_run(
                    proxy_cell,
                    proxy_label=proxy_label,
                    ok=proxy_run_ok,
                    err=proxy_run_err,
                )
            except ImportError:
                pass
        # env 覆盖现在只挂在 AuthFlow 实例上，随实例一起回收，无需还原。
        # 关闭 handler
        try:
            root_logger.removeHandler(handler)
            handler.close()
        except Exception:
            pass
        with _lock:
            q = _run_queues.get(run_id)
            if q is not None:
                _safe_queue_put(q, None)  # sentinel: 流结束
                _run_queue_finished_at[run_id] = time.time()
        _prune_finished_run_queues()
        # 线程标记清掉。理论上线程跑完就回收了，但 threading.local 是绑在
        # 线程对象上的，万一以后换成线程池复用线程，残留的 run_id 会让下一个
        # 任务的日志全被投递到上一个 run 的（已关闭的）文件里去。
        _current_run.run_id = None


def _try_export_to_panels(run_id: str, cred: dict, options: dict | None = None) -> None:
    """注册完成后把凭证推送到「推送目标」里的一个渠道。

    策略（见计划决策 42）：按 weight 随机选一个 enabled 目标，默认全为 1 即 1:1。
    推送失败不丢号：结果写进 registered.extra_json.push，账号可由前端批量重推。
    任何异常都不抛，只 emit 日志/状态（不影响注册主流程）。
    """
    explog = logging.getLogger("registrar")

    def _log(msg: str, level: str = "info") -> None:
        if level == "error":
            explog.error(f"[export] {msg}")
        elif level == "warn":
            explog.warning(f"[export] {msg}")
        else:
            explog.info(f"[export] {msg}")
        try:
            _emit_status(run_id, "phase", {"phase": "export", "message": msg, "level": level})
        except Exception:
            pass

    try:
        from . import pool_balance

        target = pool_balance.pick_push_target()
    except Exception as e:
        explog.warning(f"[export] 读取推送目标失败: {e}")
        return
    if not target:
        return  # 没有启用的目标 → 完全不执行

    from . import exporter  # 懒 import,避免未推送时强依赖

    email = str(cred.get("email") or "").strip()
    _log(f"选中推送目标: {target.get('name')} ({target.get('type')}) 权重={target.get('weight')}")

    opt = options or {}
    if opt.get("chatgpt2api_sync_after_import") is False:
        target = {**target, "sync_after_import": False}
    elif opt.get("chatgpt2api_sync_after_import") is True:
        target = {**target, "sync_after_import": True}

    try:
        result = exporter.run_exports_to_target(cred, target, log_fn=_log)
    except Exception as e:
        result = {"ok": False, "error": str(e)}
        _log(f"推送整体异常: {e}", "error")

    ok = bool(result.get("ok"))
    message = str(result.get("message") or result.get("error") or "")
    push_record = {
        "target_id": target.get("id"),
        "target_name": target.get("name"),
        "type": target.get("type"),
        "ok": ok,
        "message": message[:500],
        "at": time.time(),
    }
    try:
        db.mark_registered_push(email, push_record)
    except Exception as e:
        explog.warning(f"[export] 写入推送结果失败: {e}")
    try:
        db.record_push_result(int(target.get("id") or 0), ok, message)
    except Exception:
        pass
    try:
        from . import pool_balance

        pool_balance.record_push_outcome(int(target.get("id") or 0), ok)
    except Exception:
        pass

    try:
        _emit_status(run_id, "phase", {
            "phase": "export_done",
            "summary": {str(target.get("type")): {"ok": ok, "message": message}},
        })
    except Exception:
        pass


def _save_password_early(email: str, password: str) -> None:
    """AuthFlow 的 on_password 回调：密码在 OpenAI 侧一生效就落盘。

    以前密码只在流程**全部**跑通后才随 save_registered 一起入库，
    中间任何一步失败（实测最常见的是 OTP 超时）密码就只剩一行 ERROR 日志兜底 ——
    换台机器、日志轮转、或者干脆没人去翻，号就废了。

    这里存的是"有密码、无凭证"的半成品行，跑通后 save_registered 会用
    同一个 email 主键覆盖补全，不会多出一行对不上的记录。
    """
    log = logging.getLogger("registrar")
    try:
        db.save_password_early(email, password)
        log.info(f"[register] 密码已落盘: {email}（凭证待补）")
    except Exception as e:
        # 落盘失败不能影响注册；下面 except 里那行 ERROR 日志仍然是兜底
        log.warning(f"[register] 密码落盘失败，仅剩日志兜底: {e}")


def _build_sms_callback(run_id: str) -> Optional[PhoneCallbackController]:
    """根据 webui 配置创建 SMS 接码 controller。

    未启用接码或未配置 API key 时返回 None，flow 会回退到环境变量路径。
    log_fn 把租号/等码的状态推到 SSE 流，前端可见。
    """
    cfg = db.get_sms_internal_config()
    if not cfg.get("sms_enabled"):
        return None
    api_key = (cfg.get("sms_api_key") or "").strip()
    if not api_key:
        logging.getLogger("registrar").warning("[sms] 已启用接码但未配置 sms_api_key，跳过")
        return None

    smslog = logging.getLogger("registrar")

    def _log(msg: str) -> None:
        # 既写日志、又通过 _emit_status 推 phase 事件给前端
        smslog.info(f"[sms] {msg}")
        try:
            _emit_status(run_id, "phase", {"phase": "sms", "message": msg})
        except Exception:
            pass

    try:
        return PhoneCallbackController(
            provider_key=cfg["sms_provider"],
            config=cfg,
            service=cfg.get("sms_service") or "openai",
            country=cfg.get("sms_country") or "52",
            log_fn=_log,
            auto_select_country=bool(cfg.get("sms_auto_country")),
        )
    except Exception as e:
        smslog.warning(f"[sms] 创建接码 controller 失败: {e}")
        return None


def start_registration(account: dict, options: dict) -> str:
    """启动一次注册任务，返回 run_id。"""
    run_id = uuid.uuid4().hex[:12]
    log_file = LOG_DIR / f"{run_id}.log"
    db.create_run(run_id, account["email"], str(log_file))

    q: queue.Queue = queue.Queue(maxsize=_RUN_QUEUE_MAX_ITEMS)
    with _lock:
        _run_queues[run_id] = q
    _prune_finished_run_queues()

    th = threading.Thread(
        target=_do_register,
        args=(run_id, account, options, log_file),
        daemon=True,
        name=f"register-{run_id}",
    )
    th.start()
    return run_id


def get_run_queue(run_id: str) -> Optional[queue.Queue]:
    return _run_queues.get(run_id)


def remove_run_queue(run_id: str) -> None:
    with _lock:
        _run_queues.pop(run_id, None)
        _run_queue_finished_at.pop(run_id, None)
