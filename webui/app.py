"""FastAPI 主程序：路由 + SSE 流式日志。

启动:
    python -m webui.app
或者:
    python start_webui.py
"""
from __future__ import annotations

import asyncio
import base64
import json
import logging
import sys
import time
import uuid
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from . import db, export_formats, registrar, veilimage_cdk  # noqa: E402
from .auto_loop import CONTROLLER as AUTO_LOOP  # noqa: E402
from .quota_guard import CONTROLLER as QUOTA_GUARD  # noqa: E402
from proxy_secrets import (  # noqa: E402
    SECRETS_PATH,
    apply_for_auto_loop,
    apply_optimal_proxy_options,
    preset_for_frontend,
)
from .exporter import _decode_jwt_payload, _get_auth  # noqa: E402
from mail_providers import (  # noqa: E402
    ImportValidationError,
    MailProviderError,
    create_mail_provider,
    get_provider_class,
    list_pooled_providers,
    list_providers,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("webui")

# 启动时立即释放上次崩溃/重启遗留的全部 in_use 号与僵尸 running 记录（进程刚起，内存中无任何在跑 worker）
_APP_STARTED_AT = time.time()
try:
    _released = db.release_stale_in_use(stale_seconds=0)
    if _released > 0:
        logger.info(f"[startup] 启动自动清理 {_released} 个遗留 in_use 号")
except Exception as _e:
    logger.warning(f"[startup] release_stale 失败: {_e}")

try:
    _stale_runs = db.fail_stale_running_runs("进程重启中断")
    if _stale_runs > 0:
        logger.info(f"[startup] 启动自动收口 {_stale_runs} 条遗留 running 记录")
except Exception as _e:
    logger.warning(f"[startup] fail_stale_running_runs 失败: {_e}")

try:
    QUOTA_GUARD.ensure_thread()
except Exception as _e:
    logger.warning(f"[startup] quota_guard 启动失败: {_e}")

STATIC_DIR = Path(__file__).resolve().parent / "static"

app = FastAPI(title="GPT Outlook Register WebUI", docs_url=None, redoc_url=None)


# ──────────────────────── Pydantic 模型 ────────────────────────


class ImportReq(BaseModel):
    text: str = Field(..., description="每行一个号，格式由 kind 决定")
    kind: str = Field(
        "",
        description="邮箱来源（outlook / ...）。留空则按段数猜，"
                    "但 Outlook 和 Gmail 都是 4 段，猜不出来，建议前端必填",
    )


class RegisterReq(BaseModel):
    email: Optional[str] = Field(None, description="留空 = 自动 claim 下一个 available")
    registration_driver: str = Field(
        "chatgpt",
        description="chatgpt=ChatGPT 全链路；platform=Platform OAuth 直注册（需 cf2）",
    )
    want_access_token: bool = True
    want_session_token: bool = True
    want_refresh_token: bool = False
    proxy: str = ""
    otp_timeout: int = 120
    allow_existing_login: bool = True
    zooproxy_enabled: bool = False
    zooproxy_mode: str = "gateway"
    zooproxy_api_url: str = ""
    zooproxy_scheme: str = "http"
    zooproxy_gateway_host: str = "us-eu.zooproxy.com:5000"
    zooproxy_gateway_account: str = ""
    zooproxy_gateway_password: str = ""
    zooproxy_gateway_region: str = "US"
    zooproxy_gateway_session_minutes: int = 10
    ipwo_enabled: bool = False
    ipwo_host: str = "us.ipwo.net:7878"
    ipwo_username: str = ""
    ipwo_password: str = ""
    ipwo_zone: str = "NA"
    ipwo_scheme: str = "http"
    ipwo_session_minutes: int = 10
    proxy_multi_country: bool = True
    proxy_countries_zoo: str = ""
    proxy_countries_ipwo: str = ""
    proxy_dual_mode: str = "split_workers"
    # 注册成功后自动绑定 TOTP 2FA。前端两个页面都**默认开**（主人要求每个号都绑）。
    # 这里的 default 保持 False —— 它只在「调用方没传这个字段」时生效，是给旧前端
    # 缓存 / 直接打 API 的保守兜底：漏传时宁可不绑，也不替调用方做一个不可逆的决定。
    # 真实默认值由前端 form store 的 want2fa / autoWant2fa 决定。
    want_2fa: bool = False
    # 批量跑号提速：先入库，跑完再批量推池；关闭 sync_after_import 避免每号卡远程同步。
    defer_panel_export: bool = False
    chatgpt2api_sync_after_import: bool = True


# ──────────────────────── API ────────────────────────


@app.get("/api/health")
def health():
    return {
        "ok": True,
        "stats": db.stats(),
        "uptime_seconds": round(max(0.0, time.time() - _APP_STARTED_AT), 2),
        "quota_guard_thread_alive": bool(QUOTA_GUARD.status().get("thread_alive")),
    }


@app.post("/api/import")
def api_import(req: ImportReq):
    """批量导入号池。**有一行不合法就整批拒绝**，一个都不写库。

    非法时返回 422，body 里带每一行的行号和原因，前端直接展示即可：

        {"ok": false, "message": "...", "errors": [{"line": 3, "error": "..."}]}
    """
    try:
        result = db.import_accounts(req.text, kind=req.kind)
    except ImportValidationError as e:
        return JSONResponse(
            status_code=422,
            content={"ok": False, "message": str(e), "errors": e.errors},
        )
    except MailProviderError as e:
        raise HTTPException(400, str(e))
    return {"ok": True, **result, "stats": db.stats()}


@app.get("/api/accounts")
def api_accounts(status: str = "", limit: int = 50, offset: int = 0, kind: str = ""):
    items = db.list_accounts(status=status, limit=limit, offset=offset, kind=kind)
    total = db.count_accounts(status=status, kind=kind)
    return {
        "ok": True,
        "items": items,
        "total": total,
        "by_kind": db.stats_by_kind(),
    }


@app.delete("/api/accounts/{email}")
def api_delete_account(email: str):
    ok = db.delete_account(email)
    if not ok:
        raise HTTPException(404, "not found")
    return {"ok": True}


class BulkDeleteReq(BaseModel):
    status: Optional[str] = Field(None, description="available/in_use/done/failed/all")
    emails: Optional[list[str]] = Field(None, description="按 email 列表删")


@app.post("/api/accounts/bulk_delete")
def api_bulk_delete(req: BulkDeleteReq):
    """按状态或 email 列表批量删除号池。两个参数二选一（status 优先）。"""
    if req.status:
        n = db.delete_accounts_by_status(req.status)
        return {"ok": True, "deleted": n, "by": "status", "stats": db.stats()}
    if req.emails:
        n = db.delete_accounts_by_emails(req.emails)
        return {"ok": True, "deleted": n, "by": "emails", "stats": db.stats()}
    raise HTTPException(400, "需要 status 或 emails")


@app.post("/api/accounts/reset_failed")
def api_reset_failed():
    n = db.reset_failed_to_available()
    return {"ok": True, "reset": n, "stats": db.stats()}


@app.post("/api/accounts/reset/{email}")
def api_reset_account(email: str):
    """重置单个号：done / failed → available。"""
    ok = db.reset_to_available(email)
    if not ok:
        raise HTTPException(404, f"邮箱 {email} 不存在")
    return {"ok": True, "email": email}


class BulkResetReq(BaseModel):
    emails: list[str]


@app.post("/api/accounts/bulk_reset")
def api_bulk_reset(req: BulkResetReq):
    """批量重置：done / failed → available。"""
    if not req.emails:
        raise HTTPException(400, "emails 不能为空")
    n = db.bulk_reset_to_available(req.emails)
    return {"ok": True, "reset": n, "stats": db.stats()}


@app.post("/api/accounts/release_stale")
def api_release_stale(stale_seconds: int = 1800):
    n = db.release_stale_in_use(stale_seconds=stale_seconds)
    return {"ok": True, "released": n, "stats": db.stats()}


@app.get("/api/stats")
def api_stats():
    return {"ok": True, "stats": db.stats()}


# ──────────────────────── 代理连通性测试 ────────────────────────


class ProxyTestReq(BaseModel):
    proxies: list[str] = Field(..., description="要测试的代理列表")
    timeout: int = Field(8, description="每个代理超时秒数")
    test_url: str = Field("https://api.ipify.org?format=json",
                          description="测试目标 URL（默认返回出口 IP）")


@app.post("/api/proxy/test")
def api_proxy_test(req: ProxyTestReq):
    """并发测试代理连通性。复用真实注册流程的 create_http_session（含 socks5->socks5h
    标准化、trust_env=False），保证「测试正常」== 「跑号能用」。返回 ok / 延迟 / 出口 IP。

    协议说明：不写协议的 `ip:port` 被 curl 按 HTTP 代理处理；SOCKS5 需显式写 socks5://。
    """
    import sys as _sys
    ROOT_DIR = Path(__file__).resolve().parents[1]
    if str(ROOT_DIR) not in _sys.path:
        _sys.path.insert(0, str(ROOT_DIR))
    try:
        from http_client import create_http_session
    except Exception as e:  # noqa: BLE001
        raise HTTPException(500, f"加载 http_client 失败: {e}")

    import time as _t
    from concurrent.futures import ThreadPoolExecutor

    timeout = max(1, min(int(req.timeout or 8), 60))
    test_url = (req.test_url or "https://api.ipify.org?format=json").strip()

    proxies = [p.strip() for p in (req.proxies or []) if p and p.strip()]
    if not proxies:
        raise HTTPException(400, "proxies 不能为空")

    def _test_one(proxy: str):
        t0 = _t.perf_counter()
        try:
            sess = create_http_session(proxy=proxy)
            resp = sess.get(test_url, timeout=timeout)
            latency = int((_t.perf_counter() - t0) * 1000)
            if resp.status_code != 200:
                return {"ok": False, "latency_ms": latency, "error": f"HTTP {resp.status_code}"}
            ip = ""
            try:
                ip = resp.json().get("ip", "")
            except Exception:
                ip = (resp.text or "").strip()[:64]
            return {"ok": True, "latency_ms": latency, "ip": ip}
        except Exception as e:  # noqa: BLE001
            latency = int((_t.perf_counter() - t0) * 1000)
            return {"ok": False, "latency_ms": latency, "error": str(e)[:140]}

    results = {}
    with ThreadPoolExecutor(max_workers=min(20, len(proxies))) as ex:
        for proxy, res in zip(proxies, ex.map(_test_one, proxies)):
            results[proxy] = res
    return {"ok": True, "results": results}


class ZooProxyTestReq(BaseModel):
    mode: str = Field("gateway", description="gateway | api")
    api_url: str = ""
    scheme: str = Field("http", description="api 模式：http / socks5")
    gateway_host: str = "us-eu.zooproxy.com:5000"
    gateway_account: str = ""
    gateway_password: str = ""
    gateway_region: str = "US"
    gateway_session_minutes: int = 10


@app.post("/api/proxy/zooproxy/fetch")
def api_zooproxy_fetch(req: ZooProxyTestReq):
    """试拉一条 ZooProxy 代理（网关 SOCKS5 或白名单 API）。"""
    import sys as _sys

    ROOT_DIR = Path(__file__).resolve().parents[1]
    if str(ROOT_DIR) not in _sys.path:
        _sys.path.insert(0, str(ROOT_DIR))
    try:
        from zooproxy import ZooProxyError, resolve_zooproxy_proxy
    except Exception as e:  # noqa: BLE001
        raise HTTPException(500, f"加载 zooproxy 失败: {e}") from e
    opts = {
        "zooproxy_mode": req.mode,
        "zooproxy_api_url": req.api_url,
        "zooproxy_scheme": req.scheme,
        "zooproxy_gateway_host": req.gateway_host,
        "zooproxy_gateway_account": req.gateway_account,
        "zooproxy_gateway_password": req.gateway_password,
        "zooproxy_gateway_region": req.gateway_region,
        "zooproxy_gateway_session_minutes": req.gateway_session_minutes,
    }
    try:
        proxy = resolve_zooproxy_proxy(opts)
    except ZooProxyError as e:
        return {"ok": False, "error": str(e)}
    return {"ok": True, "proxy": proxy.split("@")[-1]}


@app.post("/api/register")
def api_register(req: RegisterReq):
    """启动注册任务，返回 run_id。前端拿 run_id 去 /api/runs/{run_id}/stream 订阅 SSE。"""
    mail_source = db.get_setting("mail_source", "outlook")
    try:
        provider_cls = get_provider_class(mail_source)
    except MailProviderError as e:
        raise HTTPException(400, str(e))

    # 要不要 claim 号池，由 provider 自己声明的 pooled 决定 ——
    # 原来写死 `mail_source == "cf_temp"`，加一种非池化邮箱就得改这里。
    if not provider_cls.pooled:
        # 非池化：地址由 provider 现造，用占位 account 走完后面的流程
        import time as _t
        account = {
            "email": f"{mail_source}_placeholder_{int(_t.time())}@placeholder.local",
            "password": "",
            "client_id": "",
            "refresh_token": "",
            "relay_url": "",
            "kind": mail_source,
        }
    elif req.email:
        account = db.claim_account(req.email)
        if not account:
            raise HTTPException(400, f"邮箱 {req.email} 不可用 (不存在 / 已 in_use / 已完成)")
        if (account.get("kind") or "outlook") != mail_source:
            # 号池里混放多种邮箱，点名的号必须和当前来源一致，
            # 否则会拿 Outlook 的凭证去初始化 Gmail provider
            db.release_unused(account["email"])
            raise HTTPException(
                400,
                f"{req.email} 是 {account.get('kind')} 的号，"
                f"当前邮箱来源是 {mail_source}，请先切换来源",
            )
    else:
        account = db.claim_next(kind=mail_source)
        if not account:
            raise HTTPException(
                400,
                f"号池里没有 available 的 {provider_cls.display_name} 账号；请先批量导入",
            )

    options = apply_optimal_proxy_options({
        "registration_driver": (req.registration_driver or "chatgpt").strip().lower(),
        "want_access_token": req.want_access_token,
        "want_session_token": req.want_session_token,
        "want_refresh_token": req.want_refresh_token,
        "proxy": req.proxy,
        "otp_timeout": int(req.otp_timeout),
        "allow_existing_login": req.allow_existing_login,
        "want_2fa": req.want_2fa,
        "zooproxy_enabled": req.zooproxy_enabled,
        "zooproxy_mode": req.zooproxy_mode,
        "zooproxy_api_url": req.zooproxy_api_url,
        "zooproxy_scheme": req.zooproxy_scheme,
        "zooproxy_gateway_host": req.zooproxy_gateway_host,
        "zooproxy_gateway_account": req.zooproxy_gateway_account,
        "zooproxy_gateway_password": req.zooproxy_gateway_password,
        "zooproxy_gateway_region": req.zooproxy_gateway_region,
        "zooproxy_gateway_session_minutes": req.zooproxy_gateway_session_minutes,
        "ipwo_enabled": req.ipwo_enabled,
        "ipwo_host": req.ipwo_host,
        "ipwo_username": req.ipwo_username,
        "ipwo_password": req.ipwo_password,
        "ipwo_zone": req.ipwo_zone,
        "ipwo_scheme": req.ipwo_scheme,
        "ipwo_session_minutes": req.ipwo_session_minutes,
        "proxy_multi_country": req.proxy_multi_country,
        "proxy_countries_zoo": req.proxy_countries_zoo,
        "proxy_countries_ipwo": req.proxy_countries_ipwo,
        "proxy_dual_mode": req.proxy_dual_mode,
        "defer_panel_export": req.defer_panel_export,
        "chatgpt2api_sync_after_import": req.chatgpt2api_sync_after_import,
    })
    run_id = registrar.start_registration(account, options)
    logger.info(f"[run] {run_id} -> {account['email']} (mail_source={mail_source})")
    return {"ok": True, "run_id": run_id, "email": account["email"]}


@app.get("/api/runs/{run_id}/stream")
async def api_stream(run_id: str, request: Request):
    """SSE 实时推送日志 + 事件。"""
    q = registrar.get_run_queue(run_id)
    if q is None:
        raise HTTPException(404, "run_id not found or finished")

    async def event_gen():
        loop = asyncio.get_event_loop()
        try:
            while True:
                if await request.is_disconnected():
                    break
                # 从队列取消息（用 run_in_executor 避免阻塞 event loop）
                msg = await loop.run_in_executor(None, _safe_get, q)
                if msg is None:
                    # sentinel: 任务结束
                    yield "event: end\ndata: {}\n\n"
                    break
                if msg.startswith("__EVENT__:"):
                    yield f"event: status\ndata: {msg[len('__EVENT__:'):]}\n\n"
                else:
                    yield f"event: log\ndata: {json.dumps({'line': msg}, ensure_ascii=False)}\n\n"
        finally:
            registrar.remove_run_queue(run_id)

    return StreamingResponse(
        event_gen(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",  # 避免 nginx 缓冲
            "Connection": "keep-alive",
        },
    )


def _safe_get(q):
    try:
        return q.get(timeout=60)
    except Exception:
        return ""  # 心跳：返空串让 SSE 检查 disconnect


@app.get("/api/runs")
def api_runs(limit: int = 50):
    return {"ok": True, "items": db.list_runs(limit=limit)}


@app.get("/api/registered")
def api_registered(limit: int = 20, offset: int = 0, filter: str = "all"):
    items = db.list_registered(limit=limit, offset=offset, filter_rt=filter)
    total = db.count_registered(filter_rt=filter)
    return {"ok": True, "items": items, "total": total}


@app.get("/api/registered/{email}")
def api_registered_one(email: str):
    row = db.get_registered(email)
    if not row:
        raise HTTPException(404, "not found")
    return {"ok": True, "data": row}


@app.delete("/api/registered/{email}")
def api_delete_registered(email: str):
    ok = db.delete_registered(email)
    if not ok:
        raise HTTPException(404, "not found")
    return {"ok": True}


class BulkDeleteRegisteredReq(BaseModel):
    emails: Optional[list[str]] = Field(None, description="按 email 列表删；留空 + all=true 则删全部")
    all: bool = False


@app.post("/api/registered/bulk_delete")
def api_bulk_delete_registered(req: BulkDeleteRegisteredReq):
    if req.all:
        n = db.delete_all_registered()
        return {"ok": True, "deleted": n, "by": "all"}
    if req.emails:
        n = db.delete_registered_by_emails(req.emails)
        return {"ok": True, "deleted": n, "by": "emails"}
    raise HTTPException(400, "需要 emails 或 all=true")


# ──────────────────────── 批量导出（文本） ────────────────────────
# ⚠️ 路由顺序：
#   - formats 是 4 段路径，不会被 3 段的 GET /api/registered/{email} 吃掉；
#   - export 是 POST，而 {email} 那两条是 GET / DELETE，也不冲突。
# 要加新格式只改 webui/export_formats.py，这里和前端都不用动。


@app.get("/api/registered/export/formats")
def api_export_formats():
    """导出格式清单，前端下拉菜单据此渲染。"""
    return {"ok": True, "formats": export_formats.list_formats()}


class ExportRegisteredReq(BaseModel):
    format: str = Field(..., description="格式 id，见 GET /api/registered/export/formats")
    emails: Optional[list[str]] = Field(None, description="要导出的 email 列表")
    all: bool = Field(False, description="true = 导出全部（跨页），忽略 emails")


@app.post("/api/registered/export")
def api_export_registered(req: ExportRegisteredReq):
    fmt = export_formats.get_format(req.format)
    if fmt is None:
        raise HTTPException(400, f"未知导出格式: {req.format}")

    if req.all:
        rows = db.list_registered_full(limit=100000)
    elif req.emails:
        rows = db.list_registered_by_emails(req.emails)
    else:
        raise HTTPException(400, "需要 emails 或 all=true")

    # 不跳行：勾了几个号就几行 / 几个文件，字段为空也照样出。
    # 手动导出**不做 refresh_token 刷新、不因为缺 rt 拦截**，这是和自动推送的区别。
    base = {
        "ok": True,
        "count": len(rows),
        "filename": fmt.filename,
        "label": fmt.label,
        "mode": fmt.mode,
        "mime": fmt.mime,
        # 这一批导出的 email 原样带回去 —— 前端「下载并删除」照着它删，删得准。
        # ⚠️ 必须由后端给：`all=true` 时前端手里只有当前页那 20 行，
        #    自己凑列表会漏删；而用 all/status 那种"全清"接口去删号池，
        #    会把**还没跑过的号**一起清掉。所以这里回传精确列表。
        "emails": [(r.get("email") or "") for r in rows],
    }

    if fmt.mode == "download":
        # 二进制（zip / json 文件）走 base64，前端解出来直接存盘，不弹预览
        blob = export_formats.render_bytes(rows, fmt)
        return {**base, "b64": base64.b64encode(blob).decode("ascii"), "size": len(blob)}

    return {**base, "text": export_formats.render_text(rows, fmt)}


# ──────────────────────── 邮箱来源配置 ────────────────────────


@app.get("/api/mail/providers")
def api_mail_providers(pooled_only: bool = False):
    """列出所有已注册的邮箱 provider 及其能力 / 配置项声明。

    前端据此渲染「邮箱来源」单选和对应的动态表单 ——
    以后加邮箱，前端一行都不用改。

        pooled_only=true  只返回能导入号池的（导入页用）
    """
    return {
        "ok": True,
        "providers": list_pooled_providers() if pooled_only else list_providers(),
        "current": db.get_setting("mail_source", "outlook"),
    }


@app.get("/api/settings/mail")
def api_get_mail_config():
    return {"ok": True, "config": db.get_mail_config()}


class SaveMailConfigReq(BaseModel):
    """字段不再写死。

    mail_source 之外的配置项由各 provider 的 config_fields 声明，
    前端原样回传，db.save_mail_config 按声明逐项存 ——
    加 provider 时这个模型不用动。
    """

    model_config = {"extra": "allow"}

    mail_source: Optional[str] = None


def _validate_http_url_fields(payload: dict) -> None:
    """拒绝 file:// 等非 http(s) URL 写入配置，防止 SSRF 探测污染 settings/push_targets。"""
    for k, v in payload.items():
        if not (k == "url" or k.endswith("_url")):
            continue
        s = str(v or "").strip()
        if not s:
            continue
        low = s.lower()
        if not (low.startswith("http://") or low.startswith("https://")):
            raise HTTPException(400, f"字段 {k} 仅允许 http:// 或 https:// 地址")


@app.post("/api/settings/mail")
def api_save_mail_config(req: SaveMailConfigReq):
    payload = req.model_dump(exclude_none=True)
    _validate_http_url_fields(payload)
    try:
        db.save_mail_config(payload)
    except MailProviderError as e:
        raise HTTPException(400, str(e))
    return {"ok": True, "config": db.get_mail_config()}


@app.post("/api/settings/mail/test")
def api_test_mail():
    """测试当前邮箱来源的连通性，具体怎么测由 provider 的 self_test() 决定。

    原来这里写死了 CF 的 api_url/domain/token 三个字段，
    换成让 provider 自检 —— 加邮箱不用回来改这个路由。
    """
    mail_source = db.get_setting("mail_source", "outlook")
    try:
        provider_cls = get_provider_class(mail_source)
    except MailProviderError as e:
        raise HTTPException(400, str(e))

    # 池化 provider 的连通性绑定在具体某个号上，没号可测 ——
    # 它的"测试"就是导入时的格式校验 + 跑一次注册。
    if provider_cls.pooled:
        raise HTTPException(
            400,
            f"{provider_cls.display_name} 是号池类型，不需要单独测试；"
            f"导入时会校验格式",
        )

    try:
        provider = create_mail_provider(mail_source, db.get_mail_settings())
    except MailProviderError as e:
        raise HTTPException(400, str(e))
    except Exception as e:
        raise HTTPException(400, f"构造 {provider_cls.display_name} 失败: {e}")

    try:
        result = provider.self_test()
    except Exception as e:
        raise HTTPException(500, f"连接失败: {e}")
    if not result.get("ok"):
        raise HTTPException(500, result.get("message") or "连接失败")
    return {"ok": True, "message": result.get("message", "连接成功")}


# ──────────────────────── SMS 接码配置 ────────────────────────


@app.get("/api/settings/sms")
def api_get_sms_config():
    return {"ok": True, "config": db.get_sms_config()}


class SaveSmsConfigReq(BaseModel):
    sms_enabled: Optional[str] = None              # "0" / "1"
    sms_provider: Optional[str] = None             # smsbower / herosms
    sms_api_key: Optional[str] = None              # 传 '***' 表示不修改
    sms_country: Optional[str] = None              # ID 或国家代码（'52' / 'th'）
    sms_service: Optional[str] = None              # OpenAI = 'dr'
    sms_max_price: Optional[str] = None
    sms_fixed_price: Optional[str] = None
    sms_reuse_phone: Optional[str] = None
    sms_phone_success_max: Optional[str] = None
    sms_auto_country: Optional[str] = None
    sms_strict_whitelist: Optional[str] = None
    sms_allowed_countries: Optional[str] = None    # 逗号分隔的 ID 列表，自动选号时只从这里挑
    sms_auto_min_stock: Optional[str] = None
    sms_auto_max_price: Optional[str] = None
    sms_max_phone_attempts: Optional[str] = None   # 空 = 用 provider 默认；>0 = 自定义
    sms_per_phone_timeout: Optional[str] = None    # 单号等待秒数（默认 80）


@app.post("/api/settings/sms")
def api_save_sms_config(req: SaveSmsConfigReq):
    db.save_sms_config(req.model_dump(exclude_none=True))
    return {"ok": True, "config": db.get_sms_config()}


@app.post("/api/settings/sms/test")
def api_test_sms():
    """测试 SMS provider 连通性：查询余额。"""
    cfg = db.get_sms_internal_config()
    if not cfg.get("sms_api_key"):
        raise HTTPException(400, "未配置 sms_api_key")

    import sys as _sys
    ROOT_DIR = Path(__file__).resolve().parents[1]
    if str(ROOT_DIR) not in _sys.path:
        _sys.path.insert(0, str(ROOT_DIR))
    from sms_provider import create_sms_provider
    try:
        provider = create_sms_provider(cfg["sms_provider"], cfg)
        balance = provider.get_balance()
        return {
            "ok": True,
            "provider": cfg["sms_provider"],
            "balance": balance,
            "message": f"连接成功，余额: {balance}",
        }
    except Exception as e:
        raise HTTPException(500, f"连接失败: {e}")


@app.get("/api/settings/sms/countries")
def api_sms_top_countries():
    """查询当前接码平台的国家排名（价格 + 库存）。"""
    cfg = db.get_sms_internal_config()
    if not cfg.get("sms_api_key"):
        raise HTTPException(400, "未配置 sms_api_key")

    import sys as _sys
    ROOT_DIR = Path(__file__).resolve().parents[1]
    if str(ROOT_DIR) not in _sys.path:
        _sys.path.insert(0, str(ROOT_DIR))
    from sms_provider import create_sms_provider, OPENAI_SMS_COUNTRIES, SMS_COUNTRY_NAMES_CN
    try:
        provider = create_sms_provider(cfg["sms_provider"], cfg)
        rows = provider.get_top_countries(service=cfg.get("sms_service") or "dr")
        for r in rows:
            cid = str(r.get("country"))
            r["openai_sms_safe"] = cid in OPENAI_SMS_COUNTRIES
            r["name_cn"] = SMS_COUNTRY_NAMES_CN.get(cid, "未知")
        return {"ok": True, "countries": rows[:30], "openai_sms_safe": list(OPENAI_SMS_COUNTRIES)}
    except Exception as e:
        raise HTTPException(500, f"查询失败: {e}")


@app.get("/api/settings/sms/all_countries")
def api_sms_all_countries(provider: str = ""):
    """返回当前平台实际有库存的国家（动态查询）；查询失败则 fallback 到静态字典。"""
    import sys as _sys
    ROOT_DIR = Path(__file__).resolve().parents[1]
    if str(ROOT_DIR) not in _sys.path:
        _sys.path.insert(0, str(ROOT_DIR))
    from sms_provider import SMS_COUNTRY_NAMES_CN, OPENAI_SMS_COUNTRIES, create_sms_provider

    cfg = db.get_sms_internal_config()
    if provider:
        cfg["sms_provider"] = provider

    # 尝试从平台 API 动态获取有库存的国家
    if cfg.get("sms_api_key"):
        try:
            p = create_sms_provider(cfg["sms_provider"], cfg)
            rows = p.get_top_countries(service=cfg.get("sms_service") or "dr")
            countries = []
            for r in rows:
                cid = str(r.get("country") or "")
                countries.append({
                    "id": cid,
                    "name_cn": SMS_COUNTRY_NAMES_CN.get(cid, f"国家{cid}"),
                    "openai_sms_safe": cid in OPENAI_SMS_COUNTRIES,
                    "price": r.get("price"),
                    "count": r.get("count"),
                })
            if countries:
                return {"ok": True, "countries": countries,
                        "openai_sms_safe": list(OPENAI_SMS_COUNTRIES), "source": "live"}
        except Exception:
            pass

    # fallback: 静态字典
    items = sorted(SMS_COUNTRY_NAMES_CN.items(), key=lambda kv: int(kv[0]) if kv[0].isdigit() else 9999)
    countries = [
        {"id": cid, "name_cn": name, "openai_sms_safe": cid in OPENAI_SMS_COUNTRIES}
        for cid, name in items
    ]
    return {"ok": True, "countries": countries,
            "openai_sms_safe": list(OPENAI_SMS_COUNTRIES), "source": "static"}


# ──────────────────────── 自动导出 (CPA / SUB2API) ────────────────────────


class SaveExportConfigReq(BaseModel):
    # CPA
    cpa_enabled: Optional[str] = None       # "0" / "1"
    cpa_url: Optional[str] = None
    cpa_mgmt_key: Optional[str] = None      # 传 '***' 表示不修改
    cpa_timeout: Optional[str] = None
    # SUB2API
    sub2api_enabled: Optional[str] = None
    sub2api_url: Optional[str] = None
    sub2api_api_key: Optional[str] = None   # '***' 不修改
    sub2api_group_ids: Optional[str] = None  # 逗号分隔，例 "2" 或 "1,2,3"
    sub2api_timeout: Optional[str] = None
    # ChatGPT2API
    chatgpt2api_enabled: Optional[str] = None
    chatgpt2api_url: Optional[str] = None
    chatgpt2api_admin_key: Optional[str] = None
    chatgpt2api_target_group_id: Optional[str] = None
    chatgpt2api_sync_after_import: Optional[str] = None  # "0" / "1"
    chatgpt2api_timeout: Optional[str] = None


@app.get("/api/settings/export")
def api_get_export_config():
    return {"ok": True, "config": db.get_export_config()}


@app.post("/api/settings/export")
def api_save_export_config(req: SaveExportConfigReq):
    payload = req.model_dump(exclude_none=True)
    _validate_http_url_fields(payload)
    db.save_export_config(payload)
    return {"ok": True, "config": db.get_export_config()}


class TestExportReq(BaseModel):
    target: str = Field(..., description="cpa、sub2api 或 chatgpt2api")


@app.post("/api/settings/export/test")
def api_test_export(req: TestExportReq):
    """测试 CPA / SUB2API 连通性。"""
    from . import exporter
    cfg = db.get_export_internal_config()
    target = (req.target or "").strip().lower()
    try:
        if target == "cpa":
            return exporter.test_cpa(cfg["cpa"])
        if target == "sub2api":
            return exporter.test_sub2api(cfg["sub2api"])
        if target == "chatgpt2api":
            return exporter.test_chatgpt2api(cfg["chatgpt2api"])
        raise HTTPException(400, f"未知 target: {target}")
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(500, f"测试失败: {e}")


class PushTargetReq(BaseModel):
    name: Optional[str] = None
    type: Optional[str] = Field(default=None, description="cpa / sub2api / chatgpt2api / chat2api_go")
    url: Optional[str] = None
    credential: Optional[str] = Field(default=None, description="传 '***' 表示不修改")
    group_id: Optional[str] = None
    weight: Optional[int] = Field(default=None, ge=1, le=100)
    enabled: Optional[bool] = None
    timeout: Optional[int] = Field(default=None, ge=1, le=600)


@app.get("/api/push-targets")
def api_list_push_targets():
    """列出所有推送目标。密文字段以 *** 占位，前端不会拿到明文。"""
    items = []
    for target in db.list_push_targets():
        item = dict(target)
        item["has_credential"] = bool(item.get("credential"))
        item["credential"] = "***" if item.get("credential") else ""
        items.append(item)
    return {
        "ok": True,
        "targets": items,
        "types": [
            {"value": kind, "label": db.PUSH_TARGET_TYPE_LABELS.get(kind, kind)}
            for kind in db.PUSH_TARGET_TYPES
        ],
    }


@app.post("/api/push-targets")
def api_create_push_target(req: PushTargetReq):
    payload = req.model_dump(exclude_none=True)
    _validate_http_url_fields(payload)
    try:
        target_id = db.create_push_target(payload)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    return {"ok": True, "id": target_id}


@app.put("/api/push-targets/{target_id}")
def api_update_push_target(target_id: int, req: PushTargetReq):
    payload = req.model_dump(exclude_none=True)
    _validate_http_url_fields(payload)
    try:
        changed = db.update_push_target(target_id, payload)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    if not changed:
        raise HTTPException(404, f"未找到推送目标: {target_id}")
    return {"ok": True}


@app.delete("/api/push-targets/{target_id}")
def api_delete_push_target(target_id: int):
    if not db.delete_push_target(target_id):
        raise HTTPException(404, f"未找到推送目标: {target_id}")
    return {"ok": True}


@app.post("/api/push-targets/{target_id}/test")
def api_test_push_target(target_id: int):
    """连通性测试：不消耗真实账号，只验证鉴权与地址。"""
    from . import exporter
    target = db.get_push_target(target_id)
    if not target:
        raise HTTPException(404, f"未找到推送目标: {target_id}")
    try:
        result = exporter.test_target(target)
    except Exception as exc:
        raise HTTPException(500, f"测试失败: {exc}")
    return {"ok": bool(result.get("ok")), "result": result}


class RetryPushReq(BaseModel):
    target_id: Optional[int] = Field(default=None, description="只重推该目标；为空则按权重随机")
    limit: int = Field(default=50, ge=1, le=500)


@app.post("/api/push-targets/retry")
def api_retry_pending_push(req: RetryPushReq):
    """把 registered 里推送失败（extra_json.push.ok=false）的账号再推一次。

    只挑「失败」的，不碰已成功的，避免重复入库。
    """
    from . import exporter, pool_balance
    pending = db.list_registered_push_pending(limit=req.limit)
    if not pending:
        return {"ok": True, "attempted": 0, "succeeded": 0, "results": []}
    fixed_target = db.get_push_target(req.target_id) if req.target_id else None
    if req.target_id and not fixed_target:
        raise HTTPException(400, "指定的推送目标不存在")
    results = []
    succeeded = 0
    last_target = fixed_target
    for cred in pending:
        target = fixed_target or pool_balance.pick_push_target() or db.pick_push_target()
        if not target:
            if not results:
                raise HTTPException(400, "没有可用的推送目标")
            break
        last_target = target
        result = exporter.run_exports_to_target(cred, {**target, "sync_after_import": True})
        ok = bool(result.get("ok"))
        message = str(result.get("message") or result.get("error") or "")
        db.record_push_result(int(target["id"]), ok, message)
        pool_balance.record_push_outcome(int(target["id"]), ok)
        db.mark_registered_push(cred.get("email", ""), {
            "target_id": target.get("id"),
            "target_name": target.get("name"),
            "type": target.get("type"),
            "ok": ok,
            "message": message[:500],
            "at": __import__("time").time(),
        })
        succeeded += 1 if ok else 0
        results.append({"email": cred.get("email"), "ok": ok, "message": message})
    return {
        "ok": True,
        "attempted": len(results),
        "succeeded": succeeded,
        "results": results,
        "target": {"id": last_target.get("id"), "name": last_target.get("name")} if last_target else None,
    }


class ManualExportReq(BaseModel):
    email: str = Field(..., description="要导出的已注册账号邮箱")
    target_ids: list[int] = Field(
        default_factory=list,
        description="推送到这些 push_targets.id；为空则按权重随机选一个启用中的目标",
    )
    targets: list[str] = Field(
        default_factory=list,
        description="兼容旧调用：按类型选 cpa / sub2api / chatgpt2api / chat2api_go",
    )


@app.post("/api/registered/export_to_panel")
def api_manual_export_to_panel(req: ManualExportReq):
    """对一个已注册账号手动触发推送。

    优先级：target_ids > targets（按类型）> 按权重随机。
    """
    from . import exporter
    cred = db.get_registered(req.email)
    if not cred:
        raise HTTPException(404, f"未找到已注册账号: {req.email}")

    all_targets = db.list_push_targets()
    selected: list[dict] = []
    if req.target_ids:
        wanted = {int(i) for i in req.target_ids}
        selected = [t for t in all_targets if int(t["id"]) in wanted]
    elif req.targets:
        wanted_types = {t.strip().lower() for t in req.targets if t}
        selected = [t for t in all_targets if t["type"] in wanted_types]
    else:
        picked = db.pick_push_target()
        selected = [picked] if picked else []
    if not selected:
        raise HTTPException(404, "没有匹配的推送目标")

    results = []
    for target in selected:
        result = exporter.run_exports_to_target(cred, target)
        ok = bool(result.get("ok"))
        message = str(result.get("message") or result.get("error") or "")
        db.record_push_result(int(target["id"]), ok, message)
        db.mark_registered_push(req.email, {
            "target_id": target.get("id"),
            "target_name": target.get("name"),
            "type": target.get("type"),
            "ok": ok,
            "message": message[:500],
            "at": __import__("time").time(),
        })
        results.append({
            "target_id": target.get("id"),
            "target_name": target.get("name"),
            "type": target.get("type"),
            "ok": ok,
            "message": message,
        })
    return {"ok": True, "email": req.email, "results": results}


class UpdateCredReq(BaseModel):
    email: str = Field(..., description="要修改的已注册账号邮箱")
    # None = 该字段不动；空串 = 主动清空。前端不填的字段就别传。
    password: Optional[str] = Field(None, description="新密码，None=不修改")
    totp_secret: Optional[str] = Field(None, description="新 TOTP secret，None=不修改")


@app.post("/api/registered/update_credentials")
def api_update_credentials(req: UpdateCredReq):
    """手动修正已注册账号的密码 / TOTP secret。

    ⚠️ 只改本地库，不会同步到 OpenAI。用途是把外部已知凭证补进来或修正记录。

    改完的值会被登录流程直接用上（registrar 的 account_callback 走
    db.get_registered，不区分数据来源），所以 totp_secret 必须过 base32
    校验 —— 脏值存进去要等真登录时才炸，那时根本看不出是手填填错的。
    """
    email = (req.email or "").strip().lower()
    if not email:
        raise HTTPException(400, "email 不能为空")
    if req.password is None and req.totp_secret is None:
        raise HTTPException(400, "没有要修改的字段")
    try:
        ok = db.update_registered_manual(
            email, password=req.password, totp_secret=req.totp_secret
        )
    except ValueError as e:
        # 校验失败：把具体原因带给前端，别让用户猜哪里填错了
        raise HTTPException(400, str(e))
    if not ok:
        raise HTTPException(404, f"未找到已注册账号: {email}")

    changed = [n for n, v in (("密码", req.password), ("TOTP secret", req.totp_secret))
               if v is not None]
    logger.info(f"[registered] 手动修改凭证 email={email} 字段={'+'.join(changed)}")
    return {"ok": True, "email": email, "changed": changed}


# ──────────────────────── Plus 试用检查 ────────────────────────


class CheckPlusReq(BaseModel):
    emails: list[str] = Field(..., description="要检查的邮箱列表")
    proxy: str = Field("", description="查询代理，留空直连")


# 封号在 401/403 响应体里的措辞。OpenAI 不止一种写法，全部小写后子串匹配。
# 新措辞加在这里即可；日志会打出未匹配的 401/403 原文方便补充。
_DEACTIVATED_MARKERS = (
    "account_deactivated",
    "accountdeactivated",
    "deactivated",
    "has been deactivated",
    "disabled",
    "suspended",
    "banned",
    "violat",          # violating / violation of our policies
    "potential abuse",
    "terminated",
)


def _body_text(resp) -> str:
    """安全取响应体文本，任何异常都不许打断检测循环。"""
    try:
        return (resp.text or "").strip()
    except Exception:  # noqa: BLE001
        return ""


def _looks_deactivated(body: str) -> bool:
    return any(m in body.lower() for m in _DEACTIVATED_MARKERS)


@app.post("/api/registered/check_plus")
def api_check_plus(req: CheckPlusReq):
    """用 access_token 查询账号的 Plus 试用状态。"""
    from http_client import create_http_session

    log = logging.getLogger("webui")
    url = "https://chatgpt.com/backend-api/accounts/check/v4-2023-04-27"
    ua = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/145.0.0.0 Safari/537.36"
    )

    # 走和注册流程同一个 create_http_session，不再自己拼 proxies dict。
    # 它负责两件这里以前漏掉的事：
    #   1) socks5:// -> socks5h://，DNS 交给代理端解析。用本地 DNS 打
    #      chatgpt.com 经常握手失败，这是「填了 SOCKS5 就检测不出来」的真正原因。
    #   2) trust_env=False + 显式空代理，代理留空时是真直连，
    #      不会被系统 HTTP_PROXY/HTTPS_PROXY 悄悄接管。
    proxy = req.proxy.strip()
    try:
        sess = create_http_session(proxy=proxy or None, impersonate="chrome110")
    except Exception as e:  # noqa: BLE001
        raise HTTPException(500, f"创建 HTTP 会话失败: {e}")

    note = ""

    def _check(access_token: str, account_id: str = "", device_id: str = ""):
        """打一次检测请求。

        ⚠️ 这里**不再自动降级直连**。原来的行为是：代理第一次报错就永久切直连，
        后面所有号都用主人的真实 IP 去打 chatgpt.com 的账号接口，而提示只是
        结果末尾一句小字。2026-08-10 实测踩到：主人改了代理池密码，这页却还在
        用 localStorage 里的旧代理 → curl:(97) 鉴权被拒 → 静默直连。
        检测失败重试一次就好，不值得拿真实 IP 换。

        请求头按 chatgpt.com 前端真实发的补齐（Origin/Referer/ChatGPT-Account-ID/
        OAI-Device-Id）。以前只发 Authorization，缺 Origin/Referer 属于典型的
        非浏览器特征，容易被风控挑出来；account_id 从 access_token 的 JWT 里解，
        不额外请求。
        """
        nonlocal note
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/json",
            "User-Agent": ua,
            "Origin": "https://chatgpt.com",
            "Referer": "https://chatgpt.com/",
        }
        if account_id:
            headers["ChatGPT-Account-ID"] = account_id
        if device_id:
            headers["OAI-Device-Id"] = device_id
        try:
            return sess.get(url, headers=headers, timeout=15)
        except Exception as e:  # noqa: BLE001
            if proxy and not note:
                # 把 curl 的错误码带出来：(97)=SOCKS5 鉴权被拒，(7)=连不上，
                # 笼统一句「代理连不通」会让人以为是网络抖动，其实是密码/配额问题。
                msg = str(e)
                if "(97)" in msg or "rejected by the SOCKS5" in msg:
                    note = "代理认证被拒（SOCKS5 (97)）—— 检查代理账号密码/配额是否已变更"
                elif "(7)" in msg:
                    note = "代理连不上（curl (7)）—— 检查代理地址端口是否可达"
                else:
                    note = f"代理请求失败（{type(e).__name__}）—— 已保持代理，未改直连"
                log.warning(f"[check_plus] {note}: {msg[:140]}")
            raise

    results = {}
    for email in req.emails:
        cred = db.get_registered(email)
        if not cred:
            results[email] = {"status": "not_found", "label": "未找到"}
            continue
        at = (cred.get("access_token") or "").strip()
        if not at:
            results[email] = {"status": "no_at", "label": "无AT"}
            continue
        # account_id 直接从 AT 的 JWT payload 解（实测 12/12 都带），不发额外请求。
        auth_claims = _get_auth(_decode_jwt_payload(at))
        account_id = str(
            auth_claims.get("chatgpt_account_id") or auth_claims.get("account_id") or ""
        ).strip()
        # device_id 库里普遍是空的（注册时没落盘），按邮箱派生一个稳定 UUID：
        # 同一个号每次检测都是同一个 device，比每次随机更像正常客户端。
        device_id = (cred.get("device_id") or "").strip() or str(
            uuid.uuid5(uuid.NAMESPACE_DNS, f"dango-check-plus:{email}")
        )
        try:
            resp = _check(at, account_id, device_id)
        except Exception as e:  # noqa: BLE001
            results[email] = {"status": "error", "label": "网络失败"}
            log.warning(f"[check_plus] {email} 请求失败: {str(e)[:140]}")
            continue
        if resp.status_code in (401, 403):
            # 401/403 的**响应体必须看**。以前这里只看状态码就贴「凭证失效」，
            # 结果是封号号 100% 显示成凭证失效：账号被封时 access_token 会被一起
            # 吊销 → 请求在这里就 401 了 → 永远走不到下面 200 分支的 is_deactivated
            # 判据。2026-08-10 实测某个被封号：JWT exp 还有 239 小时、
            # 13:53 检测还是 plus_eligible，之后被封 → 同一个 token 直接 401。
            #
            # 未过期却失效 = 被吊销，而 OpenAI 会在响应体里写明原因，
            # 所以按响应体内容区分「封号」和「单纯的凭证过期/轮换」。
            body = _body_text(resp)
            if _looks_deactivated(body):
                results[email] = {"status": "banned", "label": "封号"}
                log.info(f"[check_plus] {email} 判定封号 (HTTP {resp.status_code}): {body[:200]}")
                continue
            if resp.status_code == 401:
                results[email] = {"status": "token_invalid", "label": "凭证失效"}
                # 日志留原文：万一是没覆盖到的封号措辞，主人看一眼就能告诉我补进去。
                log.info(f"[check_plus] {email} 401 响应体: {body[:200]}")
                continue
            results[email] = {"status": "error", "label": f"HTTP {resp.status_code}"}
            log.info(f"[check_plus] {email} 403 响应体: {body[:200]}")
            continue
        if resp.status_code != 200:
            results[email] = {"status": "error", "label": f"HTTP {resp.status_code}"}
            continue
        try:
            data = resp.json()
        except Exception:  # noqa: BLE001
            results[email] = {"status": "error", "label": "响应非 JSON"}
            continue
        accts = data.get("accounts", {})
        if not accts:
            results[email] = {"status": "error", "label": "无账户数据"}
            continue
        info = next(iter(accts.values()))
        acct = info.get("account", {})
        ent = info.get("entitlement", {})
        promo = info.get("eligible_promo_campaigns", {})
        if acct.get("is_deactivated", False):
            results[email] = {"status": "banned", "label": "封号"}
            continue
        plan = acct.get("plan_type", "free")
        has_sub = ent.get("has_active_subscription", False)
        has_plus_promo = "plus" in promo and promo["plus"].get("id") == "plus-1-month-free"
        if plan == "plus" or has_sub:
            results[email] = {"status": "plus_active", "label": "Plus生效中"}
        elif has_plus_promo:
            results[email] = {"status": "plus_eligible", "label": "可领Plus试用"}
        else:
            results[email] = {"status": "free", "label": "Free"}

    try:
        sess.close()
    except Exception:  # noqa: BLE001
        pass

    checked_at = time.time()
    for email, info in results.items():
        # not_found / no_at / error 不写库：它们不是「检测结论」而是**没检测成**
        # （号不在库里、没凭证、代理挂了），写进去号就从 unchecked 过滤器里消失，
        # 看着像已经检测过。修好后重点一次即可。
        #
        # token_invalid **要写**（2026-08-10 改）。原先不写的理由是「凭证问题不是
        # 账号问题，换新凭证后该重查」，但实测下来：AT 没过期却 401 = 被吊销，
        # 大概率就是封号（2026-08-10 实测那个号即是）。不写库的实际后果是这号
        # 一直挂着上次的 plus_eligible，列表上显示「可领Plus试用」——比标成凭证
        # 失效误导得多。写库后 unchecked 过滤器会跳过它，正是想要的：它已经有结论了。
        if info["status"] not in ("not_found", "no_at", "error"):
            db.update_plus_check(email, {**info, "checked_at": checked_at})

    return {"ok": True, "results": results, "note": note}


@app.get("/api/settings/proxy_preset")
def api_proxy_preset():
    """VPS 最优代理配置 + .bench-secrets.env（私有部署用，免手填密码）。"""
    return {
        "ok": True,
        "preset": preset_for_frontend(),
        "secrets_loaded": SECRETS_PATH.is_file(),
    }


# ──────────────────────── auto-loop ────────────────────────


class AutoLoopStartReq(BaseModel):
    """跟 RegisterReq 复用同样的字段，auto-loop 内部传给每个 run。"""
    registration_driver: str = Field(
        "chatgpt",
        description="chatgpt | platform",
    )
    want_access_token: bool = True
    want_session_token: bool = True
    want_refresh_token: bool = False
    proxy: str = ""              # 单代理（concurrency=1 + 无代理池时用）
    proxy_pool: str = ""         # 多代理池（每行一个）；zooproxy 开启时忽略
    concurrency: int = 1         # 并发 worker 数（1-100）
    otp_timeout: int = 120
    allow_existing_login: bool = True
    cool_down_seconds: float = 3.0  # 每个 worker 跑完后冷却（防风控）
    target_count: int = 0        # 目标成功数（0=不限量，达标自动停止）
    zooproxy_enabled: bool = False
    zooproxy_mode: str = "gateway"
    zooproxy_api_url: str = ""
    zooproxy_scheme: str = "http"
    zooproxy_gateway_host: str = "us-eu.zooproxy.com:5000"
    zooproxy_gateway_account: str = ""
    zooproxy_gateway_password: str = ""
    zooproxy_gateway_region: str = "US"
    zooproxy_gateway_session_minutes: int = 10
    ipwo_enabled: bool = False
    ipwo_host: str = "us.ipwo.net:7878"
    ipwo_username: str = ""
    ipwo_password: str = ""
    ipwo_zone: str = "NA"
    ipwo_scheme: str = "http"
    ipwo_session_minutes: int = 10
    proxy_multi_country: bool = True
    proxy_countries_zoo: str = ""
    proxy_countries_ipwo: str = ""
    proxy_dual_mode: str = "split_workers"
    # 每格在途上限（0 = 用后端预设）。并发提高时通常要同时提高它，
    # 否则一旦格子都到上限，平衡器会退化成「全格兜底」而压低有效并发。
    proxy_max_in_flight_per_cell: int = 0
    auto_resume_on_network: bool = True
    auto_resume_delay_seconds: float = 45.0
    zooproxy_fail_sleep: float = 15.0
    # 批量页已放开关且**默认开**（主人要求每个号都绑）。
    # 这里的 default 仍保持 False —— 它只在「前端没传这个字段」时生效，
    # 是给旧前端缓存 / 直接打 API 的保守兜底：漏传时宁可不绑，也不要
    # 替调用方做一个不可逆的决定。真实默认值由 AutoLoop.vue 的 autoWant2fa 决定。
    want_2fa: bool = False
    defer_panel_export: bool = False
    chatgpt2api_sync_after_import: bool = True


@app.post("/api/auto/start")
def api_auto_start(req: AutoLoopStartReq):
    res = AUTO_LOOP.start(apply_for_auto_loop(req.model_dump()))
    if not res.get("ok"):
        raise HTTPException(400, res.get("error", "启动失败"))
    return res


@app.post("/api/auto/pause")
def api_auto_pause():
    res = AUTO_LOOP.pause()
    if not res.get("ok"):
        raise HTTPException(400, res.get("error", "暂停失败"))
    return res


@app.post("/api/auto/resume")
def api_auto_resume():
    res = AUTO_LOOP.resume()
    if not res.get("ok"):
        raise HTTPException(400, res.get("error", "恢复失败"))
    return res


@app.post("/api/auto/stop")
def api_auto_stop():
    res = AUTO_LOOP.stop()
    if not res.get("ok"):
        raise HTTPException(400, res.get("error", "停止失败"))
    return res


@app.get("/api/auto/status")
def api_auto_status():
    return {"ok": True, **AUTO_LOOP.status()}


class QuotaGuardConfigReq(BaseModel):
    enabled: Optional[bool] = None
    interval_seconds: Optional[int] = Field(default=None, ge=30, le=86400)
    min_total_quota: Optional[int] = Field(default=None, ge=0)
    target_total_quota: Optional[int] = Field(default=None, ge=0)
    min_total_active: Optional[int] = Field(default=None, ge=0)
    target_total_active: Optional[int] = Field(default=None, ge=0)
    max_batch_size: Optional[int] = Field(default=None, ge=1, le=500)
    min_mail_reserve: Optional[int] = Field(default=None, ge=0)
    quota_per_account: Optional[int] = Field(default=None, ge=1, le=500)
    min_trigger_batch: Optional[int] = Field(default=None, ge=1, le=500)
    push_after_batch: Optional[bool] = None
    push_limit: Optional[int] = Field(default=None, ge=1, le=2000)
    push_cap_per_batch: Optional[int] = Field(default=None, ge=1, le=500)
    batch_cooldown_seconds: Optional[int] = Field(default=None, ge=15, le=86400)
    critical_batch_cooldown_seconds: Optional[int] = Field(default=None, ge=0, le=86400)
    per_target_min_quota: Optional[int] = Field(default=None, ge=0)
    per_target_critical_quota: Optional[int] = Field(default=None, ge=0)
    per_target_min_active: Optional[int] = Field(default=None, ge=0)
    per_target_critical_active: Optional[int] = Field(default=None, ge=0)
    concurrency: Optional[int] = Field(default=None, ge=1, le=100)
    stall_timeout_seconds: Optional[int] = Field(default=None, ge=120, le=3600)
    paused_timeout_seconds: Optional[int] = Field(default=None, ge=60, le=1800)
    fail_trigger_delta_calls: Optional[int] = Field(default=None, ge=0, le=500)
    fail_trigger_min_success_rate: Optional[float] = Field(default=None, ge=0.0, le=100.0)
    switch_trigger_delta_calls: Optional[int] = Field(default=None, ge=0, le=2000)
    failure_bonus_accounts: Optional[int] = Field(default=None, ge=0, le=300)


class PoolBalanceConfigReq(BaseModel):
    enabled: Optional[bool] = None
    rebalance_interval_seconds: Optional[int] = Field(default=None, ge=60, le=86400)
    traffic_ttl_seconds: Optional[int] = Field(default=None, ge=300, le=86400)
    pin_below_active: Optional[int] = Field(default=None, ge=0)
    surplus_active: Optional[int] = Field(default=None, ge=0)
    min_push_weight: Optional[int] = Field(default=None, ge=1, le=100)
    max_push_weight: Optional[int] = Field(default=None, ge=1, le=100)
    push_fail_breaker_threshold: Optional[int] = Field(default=None, ge=1, le=50)
    push_fail_breaker_seconds: Optional[int] = Field(default=None, ge=30, le=3600)
    traffic_shares: Optional[dict[int, float]] = None


@app.get("/api/quota-guard/status")
def api_quota_guard_status(fresh: bool = False):
    from .quota_guard import get_cached_probe, probe_push_targets

    if fresh:
        try:
            probe_rows, probe_summary = probe_push_targets(force=True)
            cache_age = 0.0
        except Exception as exc:
            probe_rows, probe_summary, cache_age = [], {"error": str(exc)}, None
    else:
        probe_rows, probe_summary, cache_age = get_cached_probe()
    st = QUOTA_GUARD.status()
    return {
        "ok": True,
        **st,
        "cache_age_seconds": cache_age,
        "probe": {
            "targets": probe_rows,
            "summary": probe_summary,
            "cache_age_seconds": cache_age,
            "fresh": bool(fresh),
        },
    }


@app.post("/api/quota-guard/config")
def api_quota_guard_config(req: QuotaGuardConfigReq):
    from .quota_guard import save_config

    payload = req.model_dump(exclude_none=True)
    cfg = save_config(payload)
    return {"ok": True, "config": cfg}


@app.post("/api/quota-guard/probe")
def api_quota_guard_probe():
    from .quota_guard import probe_push_targets

    rows, summary = probe_push_targets(force=True)
    return {"ok": True, "targets": rows, "summary": summary, "cache_age_seconds": 0.0}


@app.post("/api/quota-guard/run-once")
def api_quota_guard_run_once(sync: bool = False):
    result = QUOTA_GUARD.run_once(sync=sync)
    if not result.get("ok", True):
        raise HTTPException(400, result.get("error") or result.get("reason") or "执行失败")
    return {"ok": True, "result": result}


@app.get("/api/pool-balance/status")
def api_pool_balance_status(fresh: bool = False):
    from . import pool_balance
    from .quota_guard import get_cached_probe, probe_push_targets

    if fresh:
        rows, summary = probe_push_targets(force=True)
        cache_age = 0.0
        traffic = pool_balance.refresh_traffic_shares_48h(force=True)
        _, traffic_at = pool_balance.get_cached_traffic_shares()
    else:
        rows, summary, cache_age = get_cached_probe()
        traffic, traffic_at = pool_balance.get_cached_traffic_shares()

    traffic_age = round(max(0.0, time.time() - traffic_at), 2) if traffic_at > 0 else None
    plan = pool_balance.compute_balance_plan(rows, traffic)
    return {
        "ok": True,
        "config": pool_balance.get_config(),
        "summary": summary,
        "cache_age_seconds": cache_age,
        "traffic_cache_age_seconds": traffic_age,
        "fresh": bool(fresh),
        "traffic_shares": traffic,
        "plan": plan,
        "breakers": pool_balance.get_breaker_status(),
        "targets": [
            {k: t.get(k) for k in ("id", "name", "weight", "enabled", "fail_count")}
            for t in db.list_push_targets()
        ],
    }


@app.post("/api/pool-balance/config")
def api_pool_balance_config(req: PoolBalanceConfigReq):
    from . import pool_balance

    payload = req.model_dump(exclude_none=True)
    shares = payload.pop("traffic_shares", None)
    cfg = pool_balance.save_config(payload)
    if shares:
        pool_balance.set_traffic_shares(shares)
    return {"ok": True, "config": cfg, "traffic_shares": pool_balance.get_cached_traffic_shares()[0]}


@app.post("/api/pool-balance/rebalance")
def api_pool_balance_rebalance(refresh_traffic: bool = True):
    from . import pool_balance
    from .quota_guard import probe_push_targets

    rows, _ = probe_push_targets(force=True)
    result = pool_balance.rebalance_push_weights(rows, refresh_traffic=refresh_traffic)
    if not result.get("ok"):
        raise HTTPException(400, result.get("reason") or "拉平失败")
    return {"ok": True, **result}


# ──────────────────────── VeilImage CDK 自动提号 ────────────────────────


class VeilImageConfigReq(BaseModel):
    enabled: Optional[bool] = None
    mode: Optional[str] = None
    low_watermark: Optional[int] = Field(default=None, ge=0, le=50000)
    claim_quantity: Optional[int] = Field(default=None, ge=1, le=1000)
    identity_key: Optional[str] = None
    switch_mail_source: Optional[bool] = None
    clear_auth_pause: Optional[bool] = None


class VeilImageAddCdksReq(BaseModel):
    keys: str = Field(..., description="每行一张 CDK 卡密")
    note: Optional[str] = ""


class VeilImageClaimReq(BaseModel):
    quantity: Optional[int] = Field(default=None, ge=1, le=1000)
    mode: Optional[str] = None


@app.get("/api/veilimage/status")
def api_veilimage_status():
    return {"ok": True, **veilimage_cdk.CONTROLLER.status()}


@app.post("/api/veilimage/config")
def api_veilimage_config(req: VeilImageConfigReq):
    payload = req.model_dump(exclude_none=True)
    try:
        db.save_veilimage_config(payload)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    try:
        QUOTA_GUARD.notify_config_changed()
    except Exception:
        pass
    return {"ok": True, **veilimage_cdk.CONTROLLER.status()}


@app.post("/api/veilimage/cdks")
def api_veilimage_add_cdks(req: VeilImageAddCdksReq):
    try:
        res = db.add_veilimage_cdks(req.keys, note=req.note or "")
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    try:
        QUOTA_GUARD.notify_config_changed()
    except Exception:
        pass
    return {"ok": True, **res, **veilimage_cdk.CONTROLLER.status()}


@app.post("/api/veilimage/cdks/{cdk_id}/enable")
def api_veilimage_enable_cdk(cdk_id: int):
    if not db.update_veilimage_cdk(cdk_id, status="active"):
        raise HTTPException(404, f"未找到 CDK: {cdk_id}")
    return {"ok": True, **veilimage_cdk.CONTROLLER.status()}


@app.post("/api/veilimage/cdks/{cdk_id}/pause")
def api_veilimage_pause_cdk(cdk_id: int):
    if not db.update_veilimage_cdk(cdk_id, status="paused"):
        raise HTTPException(404, f"未找到 CDK: {cdk_id}")
    return {"ok": True, **veilimage_cdk.CONTROLLER.status()}


@app.post("/api/veilimage/cdks/{cdk_id}/reset")
def api_veilimage_reset_cdk(cdk_id: int):
    if not db.update_veilimage_cdk(cdk_id, reset=True):
        raise HTTPException(404, f"未找到 CDK: {cdk_id}")
    return {"ok": True, **veilimage_cdk.CONTROLLER.status()}


@app.delete("/api/veilimage/cdks/{cdk_id}")
def api_veilimage_delete_cdk(cdk_id: int):
    if not db.delete_veilimage_cdk(cdk_id):
        raise HTTPException(404, f"未找到 CDK: {cdk_id}")
    return {"ok": True, **veilimage_cdk.CONTROLLER.status()}


@app.post("/api/veilimage/claim")
def api_veilimage_claim(req: VeilImageClaimReq):
    res = veilimage_cdk.CONTROLLER.claim_now(
        quantity=req.quantity,
        mode=req.mode,
        trigger="manual",
        blocking=False,
    )
    snap = veilimage_cdk.CONTROLLER.status()
    if res.get("in_flight"):
        return JSONResponse(
            status_code=409,
            content={"ok": False, "detail": res.get("error") or "提取进行中", "result": res, **snap},
        )
    if not res.get("ok"):
        return JSONResponse(
            status_code=400,
            content={"ok": False, "detail": res.get("error") or "提取失败", "result": res, **snap},
        )
    return {"ok": True, "result": res, **snap}


@app.get("/api/auto/stream")
async def api_auto_stream(request: Request):
    """SSE 推送 auto-loop 状态变化 + run_started / run_finished 事件。"""
    q = AUTO_LOOP.subscribe()

    async def gen():
        loop = asyncio.get_event_loop()
        try:
            while True:
                if await request.is_disconnected():
                    break
                # 阻塞拿消息，但每 30s 心跳
                try:
                    msg = await loop.run_in_executor(None, lambda: q.get(timeout=30))
                except Exception:
                    yield ": heartbeat\n\n"
                    continue
                if msg is None:
                    break
                kind = msg.get("kind", "state")
                data = msg.get("data", {})
                yield f"event: {kind}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
        finally:
            AUTO_LOOP.unsubscribe(q)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )


# ──────────────────────── 静态资源 ────────────────────────


@app.get("/")
def root():
    return FileResponse(STATIC_DIR / "index.html")


app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("webui.app:app", host="127.0.0.1", port=8765, reload=False)
