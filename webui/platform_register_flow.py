"""cfreal WebUI → cf2 Platform 直注册桥接。"""
from __future__ import annotations

import logging
import os
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator, Optional

logger = logging.getLogger(__name__)

_CF2_ROOT: Optional[Path] = None

# cfreal 根目录含 config.py，会盖住 cf2 的 config 包；导入 cf2 时必须隔离。
_CFREAL_ROOT = Path(__file__).resolve().parents[1]


def _cf2_root() -> Path:
    global _CF2_ROOT
    if _CF2_ROOT is not None:
        return _CF2_ROOT
    env = (os.environ.get("CF2_ROOT") or "").strip()
    if env:
        p = Path(env).expanduser().resolve()
        if p.is_dir() and (p / "platform_register_core.py").is_file():
            _CF2_ROOT = p
            return _CF2_ROOT
    stack_root = Path(__file__).resolve().parents[2]
    for c in (stack_root / "cf2", stack_root.parent / "cf2", Path("/opt/cf2")):
        p = c.resolve()
        if p.is_dir() and (p / "platform_register_core.py").is_file():
            _CF2_ROOT = p
            break
    if _CF2_ROOT is None:
        raise RuntimeError(
            "未找到 cf2 目录（Platform 注册依赖 cf2/core）。"
            "请设置环境变量 CF2_ROOT 或将 cf2 部署到 /opt/cf2"
        )
    return _CF2_ROOT


@contextmanager
def _cf2_import_context(cf2_root: Path) -> Iterator[None]:
    """临时 chdir + 调整 sys.path，避免 cfreal 的 config.py 劫持 cf2。"""
    cf2_s = str(cf2_root.resolve())
    cfreal_s = str(_CFREAL_ROOT.resolve())
    saved_cwd = os.getcwd()
    saved_path = list(sys.path)
    saved_modules = {
        k: v
        for k, v in sys.modules.items()
        if k == "config"
        or k.startswith("config.")
        or k.startswith("core.")
        or k in ("platform_register_core",)
    }
    try:
        os.chdir(cf2_s)
        filtered: list[str] = []
        for p in sys.path:
            if not p:
                continue
            try:
                ap = os.path.abspath(p)
            except Exception:
                filtered.append(p)
                continue
            if ap == cfreal_s:
                continue
            filtered.append(p)
        sys.path[:] = [cf2_s] + [p for p in filtered if os.path.abspath(p) != cf2_s]
        for k in saved_modules:
            sys.modules.pop(k, None)
        yield
    finally:
        os.chdir(saved_cwd)
        sys.path[:] = saved_path
        for k, v in saved_modules.items():
            sys.modules.setdefault(k, v)


def run_platform_registration(
    *,
    email: str,
    proxy: Optional[str],
    mail_provider: Any,
    otp_timeout: int,
    emit_phase: Optional[Callable[[str, dict], None]] = None,
) -> dict:
    """执行一条 Platform 注册，返回与 AuthFlow.to_dict 相近的字段集。"""
    cf2 = _cf2_root()
    otp_timeout = max(60, int(otp_timeout or 180))
    # 批量 Platform：Graph 快轮询 + 缩短双通道总等待，避免 Graph 180s + IMAP 180s 串行拖死 worker。
    g_budget = min(70, otp_timeout)
    i_budget = min(25, max(15, otp_timeout // 4))
    poll_s = 1.5

    def wait_otp_fn(addr: str, issued_after: float) -> str:
        fn = mail_provider.wait_for_otp
        try:
            return fn(
                addr,
                timeout=otp_timeout,
                issued_after=issued_after,
                graph_timeout=g_budget,
                imap_timeout=i_budget,
                poll_interval=poll_s,
            )
        except TypeError:
            return fn(addr, timeout=otp_timeout, issued_after=issued_after)

    if emit_phase:
        emit_phase("platform_oauth", {"email": email, "phase": "authorize"})
    t0 = time.time()
    with _cf2_import_context(cf2):
        from platform_register_core import platform_register_one  # type: ignore

        raw = platform_register_one(
            email, (proxy or "").strip(), wait_otp_fn=wait_otp_fn
        )
    logger.info(
        "[platform] email=%s 耗时 %.1fs bytes=%s",
        email,
        time.time() - t0,
        raw.get("bytes"),
    )
    return {
        "email": raw.get("email") or email,
        "password": str(raw.get("password") or ""),
        "access_token": str(raw.get("access_token") or ""),
        "refresh_token": str(raw.get("refresh_token") or ""),
        "id_token": str(raw.get("id_token") or ""),
        "session_token": "",
        "cookie_header": "",
        "name": raw.get("name") or "",
        "birthday": raw.get("birthday") or "",
    }