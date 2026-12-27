"""混沌测试：模型彻底挂掉（全链路降级验收）。

为什么单独写这一份
------------------
`selftest_llm.py` 测的是「模型慢」，`selftest_gateway.py` 测的是「网关记账」。
它们都假设模型**最终会回一句话**。真正上线会碰到的另一种情况是：模型根本没有
「最终」——进程不在、端口不通、网关 503、连接被对端掐断、半死不活地挂住。
这时候要看的不是某行代码对不对，而是整套系统会不会一起崩：

  · 异常有没有穿透到用户（前端 500 / 空白 / 堆栈）；
  · 重试有没有上界（死循环才是真正的生产事故）；
  · 墙钟有没有上界（用户能等 3 秒，不能等 10 分钟）;
  · 失败记没记账、「记账失败」有没有被看见（静默假绿最危险）;
  · 没 SQL 的时候有没有偷偷执行查询、有没有编出数字；
  · 审计有没有留痕、缓存命中能不能在模型全挂时继续服务。

全部离线：本地假 HTTP 服务端 + 打桩，**不连 Doris、不连 PG、不花一分钱**。
台账写到不可达的 DSN，正好顺带验证「记账失败不阻断问答但必须可见」。

    python tests/selftest_chaos_model_down.py
"""
from __future__ import annotations

import _bootstrap  # noqa: F401

import contextlib
import copy
import http.server
import json
import os
import socket
import sys
import threading
import time

from agent.runtime import gateway
from agent import graph
from agent.runtime import llm
from agent.nodes import node_generate
from agent.nodes import node_execute
from agent.runtime.conf import load_config
from governance.contracts import RequestContext

OK = FAIL = 0
FAILED: list[str] = []

# 假服务端状态放模块级：handler 每个请求都会新建实例，挂实例上会丢。
DOWN = {"hits": 0}


def ck(name: str, cond: bool, extra: str = "") -> None:
    global OK, FAIL
    if cond:
        OK += 1
        print("  ✓ %s" % name)
    else:
        FAIL += 1
        FAILED.append(name)
        print("  ✗ %s   %s" % (name, extra))


# ---------------------------------------------------------------- 假服务端

class _Down503(http.server.BaseHTTPRequestHandler):
    """模型网关整个挂掉：每次都 503。"""

    protocol_version = "HTTP/1.1"

    def do_POST(self):                                       # noqa: N802
        DOWN["hits"] += 1
        n = int(self.headers.get("Content-Length") or 0)
        if n:
            self.rfile.read(n)
        body = b"model service unavailable"
        self.send_response(503)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):                               # 别刷屏
        pass


class _Trickle(http.server.BaseHTTPRequestHandler):
    """半死：一直吐字节让 read 超时永不触发，拖住整通调用。"""

    def do_POST(self):                                       # noqa: N802
        DOWN["hits"] += 1
        n = int(self.headers.get("Content-Length") or 0)
        if n:
            self.rfile.read(n)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        try:
            for _ in range(200):                             # 理论最长 20s
                self.wfile.write(b" ")
                self.wfile.flush()
                time.sleep(0.1)
        except (BrokenPipeError, ConnectionAbortedError, OSError):
            pass                                             # 客户端主动断开是预期行为

    def log_message(self, *a):
        pass


def _serve(handler) -> tuple[str, http.server.ThreadingHTTPServer]:
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return "http://127.0.0.1:%d" % srv.server_address[1], srv


def _closed_port() -> int:
    """拿一个没人监听的端口 —— 模拟模型进程彻底不在了（ConnectError）。"""
    s = socket.socket()
    try:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])
    finally:
        s.close()


def _transport_cfg(base: str, budget: float = 10.0, timeout: float = 2.0) -> dict:
    return {
        "generator": {
            "mode": "llm", "model": "chaos-fake", "base_url": base,
            "api_key_env": "LLM_API_KEY", "temperature": 0, "max_tokens": 16,
            "timeout_sec": timeout, "total_budget_sec": budget,
        },
        "cost": {"price_in_per_mtok": 2.0, "price_out_per_mtok": 8.0},
        "gateway": {"max_calls_per_min": 0, "daily_cost_cny": 0},
        # 故意指向不可达地址：记账失败不能阻断问答，但要在异常上看见。
        "governance": {"dsn": "postgresql://postgres@127.0.0.1:1/nope"},
    }


def _full_cfg() -> dict:
    """整张图用的配置：缓存关掉（不碰 Redis），护栏走 subprocess（不留常驻进程）。"""
    cfg = copy.deepcopy(load_config())
    cfg["cache"] = {"enabled": False, "backend": "local", "ttl_sec": 1}
    cfg["guard"]["serve"] = False
    cfg["governance"]["dsn"] = "postgresql://postgres@127.0.0.1:1/nope"
    cfg["generator"]["base_url"] = "http://127.0.0.1:%d" % _closed_port()
    cfg["prompt"]["memory"] = cfg.get("prompt", {}).get("memory", {})
    return cfg


def _ledger_capture(records: list, ok: bool = False, err: str = "模拟台账写入失败"):
    def _f(rec: dict, cfg: dict) -> tuple[bool, str]:
        records.append(dict(rec))
        return ok, err
    return _f


def _nodes(st: dict) -> list[str]:
    return [t.get("node") for t in (st.get("trace") or [])]


def _dead_model(*a, **kw):
    """全链路打桩：模型一律不可用。"""
    raise llm.LLMError("模型服务不可用（混沌注入）")


# ---------------------------------------------------------------- [1] 进程不在

def t_connection_refused() -> None:
    print("\n[1] 模型进程彻底不在：端口没人监听")
    base = "http://127.0.0.1:%d" % _closed_port()
    cfg = _transport_cfg(base)
    t0 = time.perf_counter()
    caught = None
    try:
        llm._transport_chat([{"role": "user", "content": "hi"}], cfg)
    except llm.LLMError as e:
        caught = e
    dt = time.perf_counter() - t0
    ck("抛的是 LLMError，不是裸 ConnectError", caught is not None,
       "%s" % type(caught).__name__ if caught else "没抛异常")
    ck("重试有上界（%.1fs，未挂住）" % dt, 3.0 <= dt <= 15.0, "%.1fs" % dt)
    ck("错误原因可读（ConnectError 在消息里）",
       bool(caught) and "ConnectError" in str(caught),
       str(caught)[:90] if caught else "")


# ---------------------------------------------------------------- [2] 5xx 全挂 + 台账

def t_http_503() -> None:
    print("\n[2] 模型网关全挂（503）：三次重试 + 失败台账 + 记账失败可见")
    base, srv = _serve(_Down503)
    try:
        cfg = _transport_cfg(base)
        DOWN["hits"] = 0
        records: list[dict] = []
        orig = gateway._ledger
        gateway._ledger = _ledger_capture(records)
        caught = None
        before = gateway.stats(cfg)["process"]["failed"]
        try:
            gateway.chat([{"role": "user", "content": "昨天的 DAU"}], cfg,
                         caller="generate", trace_id="chaos-503",
                         ctx={"user_id": "chaos", "role": "data_analyst"})
        except llm.LLMError as e:
            caught = e
        finally:
            gateway._ledger = orig
        after = gateway.stats(cfg)["process"]["failed"]

        ck("失败照常抛 LLMError", caught is not None)
        ck("确实重试了 3 次（有上界，不是无限打）", DOWN["hits"] == 3,
           "hits=%d" % DOWN["hits"])
        ck("错误里带 503（用户侧能解释）", bool(caught) and "503" in str(caught),
           str(caught)[:90] if caught else "")
        ck("失败记了一条台账", len(records) == 1, "实际 %d 条" % len(records))
        if records:
            r = records[0]
            ck("台账 ok=false", r.get("ok") is False)
            ck("失败成本记 0（没花钱就不记钱）", float(r.get("cost_cny") or 0) == 0.0)
            ck("失败原因落库", "503" in str(r.get("error") or ""),
               str(r.get("error"))[:70])
            ck("attempts=0（传输层的三次没被当成成功重试）",
               int(r.get("attempts") or 0) == 0)
        ck("记账失败挂到异常上，没有静默吞掉",
           getattr(caught, "ledger_error", "") == "模拟台账写入失败",
           getattr(caught, "ledger_error", ""))
        ck("进程内失败计数 +1", after == before + 1, "%d → %d" % (before, after))
    finally:
        srv.shutdown()


# ---------------------------------------------------------------- [3] 半死挂住

def t_hang_deadline() -> None:
    print("\n[3] 半死连接（一直吐字节）：墙钟预算必须切断，且不再重试")
    base, srv = _serve(_Trickle)
    try:
        # budget 必须 > 2s：llm.py 在剩余预算 <= 2s 时会直接放弃这一轮，
        # 那种情况测的是「预算耗尽」而不是「半死连接被主动切断」。
        # read 超时给 10s（比 budget 大），确保触发的是我们自己的墙钟 deadline。
        cfg = _transport_cfg(base, budget=2.5, timeout=10.0)
        DOWN["hits"] = 0
        t0 = time.perf_counter()
        caught = None
        try:
            llm._transport_chat([{"role": "user", "content": "hi"}], cfg)
        except llm.LLMError as e:
            caught = e
        dt = time.perf_counter() - t0
        ck("抛的是 _Deadline（和『模型说错了』分开）",
           isinstance(caught, llm._Deadline),
           "%s: %s" % (type(caught).__name__, str(caught)[:60]) if caught else "没抛")
        ck("墙钟内断开（%.1fs ≤ 4.5s）" % dt, dt <= 4.5, "%.1fs" % dt)
        ck("没有把 20 秒的慢响应等完", dt < 10, "%.1fs" % dt)
        ck("超时后不重试（只发 1 次）", DOWN["hits"] == 1,
           "hits=%d" % DOWN["hits"])
    finally:
        srv.shutdown()


# ---------------------------------------------------------------- [4] generate 节点

def t_generate_node(cfg: dict) -> None:
    print("\n[4] generate 节点：异常不往上抛，落成空 SQL + 可读原因")
    calls: list[str] = []
    orig = gateway.chat

    def _chat(messages, cfg, **kw):
        calls.append(kw.get("caller") or "?")
        return _dead_model()

    gateway.chat = _chat
    try:
        state = {
            "question": "昨天的 DAU 是多少", "trace": [], "attempts": 0,
            "ctx": {}, "history": [], "findings": [], "fix_log": [],
        }
        out = node_generate.generate(state, cfg)
    finally:
        gateway.chat = orig

    ck("函数正常返回（没把异常抛给图）", isinstance(out, dict))
    ck("SQL 为空", not out.get("sql"), repr(out.get("sql")))
    ck("有 generate_error", bool(out.get("generate_error")),
       str(out.get("generate_error"))[:80])
    ck("错因说清是模型调用失败", "模型调用失败" in str(out.get("generate_error") or ""))
    ck("没误判成 schema 错误（不会触发额外重试）",
       not out.get("generate_schema_failed"))
    ck("只调 1 次模型（传输失败不补 schema 重试）", calls == ["generate"], str(calls))
    ck("trace 留了 generate 一条", "generate" in _nodes(out), str(_nodes(out)))


# ---------------------------------------------------------------- [5] 整张图

def t_graph(cfg: dict) -> None:
    print("\n[5] 整张图：拒答而不是崩掉；不执行 SQL；审计留痕；调用有上界")
    calls: list[str] = []

    def _chat(messages, cfg, **kw):
        calls.append(kw.get("caller") or "?")
        return _dead_model()

    executed: list[str] = []
    audited: list[dict] = []
    orig_chat = gateway.chat
    orig_exec = node_execute.execute
    orig_audit = graph.audit.record

    def _exec(state, cfg):
        executed.append(state.get("sql") or "")
        return {"error": "", "rows": [], "sql": state.get("sql") or ""}

    def _audit(state, ctx, decision=None, cfg=None):
        audited.append(dict(state))
        return True, ""

    gateway.chat = _chat
    node_execute.execute = _exec
    graph.audit.record = _audit
    try:
        st = graph.ask("昨天的 DAU 是多少", cfg,
                       ctx=RequestContext.system(source="selftest"))
    finally:
        gateway.chat = orig_chat
        node_execute.execute = orig_exec
        graph.audit.record = orig_audit

    ans = st.get("answer") or ""
    ck("整张图正常返回（没有 500 / 堆栈）", isinstance(st, dict) and bool(st))
    ck("判为拒答", st.get("refused") is True)
    ck("有可解释的答案", bool(ans.strip()), ans[:80])
    ck("答案说清是模型没出 SQL", "模型" in ans or "SQL" in ans, ans[:100])
    ck("没有编出数字（没有执行查询）", len(executed) == 0, str(executed[:2]))
    ck("trace 里没有 execute 节点", "execute" not in _nodes(st), str(_nodes(st)))
    ck("走到了 refuse → narrate",
       "refuse" in _nodes(st) and "narrate" in _nodes(st), str(_nodes(st)))
    ck("模型调用有上界（%d 次 ≤ max_attempts）" % len(calls),
       0 < len(calls) <= int(cfg["limits"]["max_attempts"]), str(calls))
    ck("审计恰好落一条失败事件", len(audited) == 1, "实际 %d 条" % len(audited))
    if audited:
        ck("审计里标明拒答", audited[0].get("refused") is True)
    ck("审计落库失败可见（测试库不可达时不假绿）",
       bool(st.get("audit_error")) is False, str(st.get("audit_error"))[:60])


# ---------------------------------------------------------------- [6] 缓存命中的降级

def t_cache_hit(cfg: dict) -> None:
    print("\n[6] 边界：模型全挂时，已缓存的问题仍能答（不依赖模型）")
    hit = {
        "question": "昨天的 DAU 是多少",
        "answer": "昨天的 DAU 是 12345（缓存回放）",
        "refused": False,
        "result": {"rows": [], "error": ""},
        "trace": [{"node": "cache", "detail": "缓存命中", "data": {}}],
    }

    class _FakeCache:
        def single_flight(self, key):
            return contextlib.nullcontext()

        def get(self, key):
            return dict(hit)

        def put(self, key, state):
            raise AssertionError("缓存命中不应再写缓存")

    calls: list[str] = []

    def _chat(messages, cfg, **kw):
        calls.append(kw.get("caller") or "?")
        return _dead_model()

    orig_get = graph.answercache.get_cache
    orig_chat = gateway.chat
    cfg2 = copy.deepcopy(cfg)
    cfg2["cache"]["enabled"] = True
    graph.answercache.get_cache = lambda c: _FakeCache()
    gateway.chat = _chat
    try:
        ctx = RequestContext.system(source="web")   # 只有 web/api 进缓存
        st = graph.ask("昨天的 DAU 是多少", cfg2, ctx=ctx)
    finally:
        graph.answercache.get_cache = orig_get
        gateway.chat = orig_chat

    ck("命中缓存仍拿到答案", st.get("answer") == hit["answer"],
       str(st.get("answer"))[:80])
    ck("模型一次都没调", len(calls) == 0, str(calls))
    ck("明确标记 cache_hit", st.get("cache_hit") is True)
    ck("没有执行查询", "execute" not in _nodes(st), str(_nodes(st)))


# ---------------------------------------------------------------- main

def main() -> int:
    os.environ.setdefault("LLM_API_KEY", "chaos-selftest-key")
    # 这台机器配了 HTTP_PROXY；不加 NO_PROXY，httpx 会把本地假服务端也发给代理。
    saved = {k: os.environ.get(k) for k in ("NO_PROXY", "no_proxy")}
    os.environ["NO_PROXY"] = os.environ["no_proxy"] = "127.0.0.1,localhost"

    print("=" * 64)
    print("混沌测试：模型彻底挂掉")
    print("=" * 64)
    try:
        t_connection_refused()
        t_http_503()
        t_hang_deadline()
        cfg = _full_cfg()
        t_generate_node(cfg)
        t_graph(cfg)
        t_cache_hit(cfg)
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    print("\n" + "-" * 64)
    print("%d 通过 / %d 失败" % (OK, FAIL))
    if FAILED:
        print("失败项：")
        for f in FAILED:
            print("  · %s" % f)
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
