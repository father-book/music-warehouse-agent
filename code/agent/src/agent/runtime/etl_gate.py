"""ETL 写表人工审计闸门 —— 自动触发，不做选择性判断。

触发条件只有一条：**AI 生成物要改动数仓表就挂起等人审计**。
不再按"金额类 / 非金额类"分流——口径事故（如 2026-11-11 的 5.24 倍收入低估）
不会因为这次不是金额就变得无害，而"选择性二次确认"本身会让人学会等那一声
提醒，没弹提醒时就默认是安全的。

放行条件（服务端判定，前端绕不过）：
  1. 审计令牌绑定「记录号 + SQL 指纹 + 审批人 + 当日日期」，换 SQL / 换人 / 隔天即失效；
  2. 令牌核验通过后，先把这次审批写进不可变表 etl_approvals，落库失败即中止执行；
  3. 最后才调用 etl_exec.execute_ctas 真正改表。

风险清单不再决定是否触发，只作为**人工审计的依据**随审批页摊开：
  W0 本次要新建/改写的目标表（永远有，明确改的是哪张表）
  M1 金额列聚合（SUM/AVG 打在 amount/amt/price/gmv/... 上）
  M2 收入语义域的表（dwd_pay / ads_revenue / dws_revenue_daily / dev_*revenue*）
  M3 输出列名像金额（net_rev / gmv / income / 收入 / 金额 ...）
  M4 生成时的口径机检已经报过 WARN（把已知风险原样带进审批页）
"""
from __future__ import annotations

import hashlib
import hmac
import datetime as _dt
import re

import sqlglot
from sqlglot import exp

# 金额/度量列名。用分段匹配而不是裸子串：rev_ 会误伤 review，amt 会误伤 amount 以外
# 的缩写，所以统一按"下划线分段"判断。
_MONEY_SEG = {
    "amount", "amt", "price", "fee", "money", "gmv", "revenue", "rev",
    "income", "payment", "cost", "profit", "refund", "pay",
}
# 收入语义域的表（命中即提示"这张表的金额口径有历史坑"）
_MONEY_TABLE = re.compile(
    r"^(dwd_pay|ads_revenue|dws_revenue_daily|dwd_refund)$|revenue|_pay$", re.I)
_CN_MONEY = re.compile(r"收入|金额|销售额|营收|流水|退款额|客单价")


def _segments(name: str) -> list[str]:
    return [s for s in re.split(r"[^a-z0-9]+", (name or "").lower()) if s]


def is_money_name(name: str) -> bool:
    """列名是否像金额。分段匹配 + 中文关键词兜底。"""
    if not name:
        return False
    if _CN_MONEY.search(name):
        return True
    segs = _segments(name)
    if not segs:
        return False
    if segs[-1] in _MONEY_SEG or segs[0] in _MONEY_SEG:
        return True
    return any(s in ("amount", "amt", "revenue", "gmv", "income") for s in segs)


def _column_name(node) -> str:
    """从聚合参数里挖出列名（可能是 CASE WHEN ... THEN amount 的形式）。"""
    try:
        if isinstance(node, exp.Column):
            return node.name
        if isinstance(node, exp.Alias):
            return node.alias or ""
        cols = list(node.find_all(exp.Column)) if node is not None else []
        if len(cols) == 1:
            return cols[0].name
        # 多列（CASE 里的 amount 与 0）时优先取金额列
        for c in cols:
            if is_money_name(c.name):
                return c.name
    except Exception:
        pass
    return ""


def _tables(tree) -> set[str]:
    out = set()
    try:
        for t in tree.find_all(exp.Table):
            n = (t.name or "").lower()
            if n:
                out.add(n)
    except Exception:
        pass
    return out


def _target(tree) -> str:
    """CTAS 的目标表名 —— 它也叫 *_revenue_* 时不能算"源表涉及收入域"。"""
    try:
        c = tree.find(exp.Create)
        if c is not None and c.this is not None:
            return (getattr(c.this, "name", "") or "").lower()
    except Exception:
        pass
    return ""


def _write_targets(trees) -> list[str]:
    """本次生成物要新建/改写的数仓表，用于 W0 写表审计提示。"""
    out = []
    for tree in trees:
        try:
            for c in tree.find_all(exp.Create, exp.Drop, exp.Alter,
                                   exp.Insert, exp.Update, exp.Delete):
                t = c.find(exp.Table)
                if t is None and isinstance(getattr(c, "this", None), exp.Table):
                    t = c.this
                if t is not None:
                    db = getattr(t, "db", "") or ""
                    name = (getattr(t, "name", "") or "").lower()
                    if name:
                        out.append(("%s.%s" % (db, name)).lower() if db else name)
        except Exception:
            pass
    return sorted(set(out))


def risks(sql: str, stored_checks: dict | None = None) -> list[dict]:
    """返回人工审计依据清单（至少含 W0）。纯静态，不联网。"""
    text = sql or ""
    try:
        trees = [t for t in sqlglot.parse(text, read="hive") if t is not None]
    except Exception:
        trees = []

    targets = _write_targets(trees)
    out: list[dict] = [{
        "code": "W0", "title": "写表操作 · 需人工审计",
        "detail": ("目标表：%s" % "、".join(targets)) if targets
                  else "未能解析目标表，仍须人工核对全文",
        "hint": "核对目标表名、分区范围与口径定义；审计通过后才会提交 Hive 执行",
    }]

    hit_agg, hit_alias, hit_table = [], [], []
    for tree in trees:
        try:
            for node in tree.find_all(exp.Sum, exp.Avg):
                col = _column_name(node.this)
                if col and is_money_name(col):
                    hit_agg.append(col)
        except Exception:
            pass
        try:
            for sel in tree.find_all(exp.Select):
                for e in sel.expressions:
                    alias = e.alias if isinstance(e, exp.Alias) else ""
                    if alias and is_money_name(alias):
                        hit_alias.append(alias)
        except Exception:
            pass
        hit_table += [t for t in _tables(tree) if _MONEY_TABLE.search(t)]

    tgt = {_target(t) for t in trees} - {""}
    hit_table = [t for t in hit_table if t not in tgt]

    if hit_agg:
        cols = sorted(set(hit_agg))
        out.append({"code": "M1", "title": "对金额列做聚合",
                    "detail": "聚合列：%s" % "、".join(cols),
                    "hint": "确认事件覆盖（收入需含 vip_subscribe）与退款符号（order_refund 取负）"})
    if hit_table:
        tbs = sorted(set(hit_table))
        out.append({"code": "M2", "title": "涉及收入语义域的表",
                    "detail": "源表：%s" % "、".join(tbs),
                    "hint": "这些表历史上出过口径事故（5.24 倍），执行前请对照指标定义"})
    if hit_alias:
        als = sorted(set(hit_alias))
        out.append({"code": "M3", "title": "产出列是金额指标",
                    "detail": "输出列：%s" % "、".join(als),
                    "hint": "命名指标（如 revenue_sum）有口径评测，列名对上不等于口径对上"})
    if not trees:
        # 解析失败也要给出人工审计依据，不因为解析不出就少提示
        extra = ("文本含金额字样" if (_CN_MONEY.search(text)
                                  or re.search(r"\bamount\b|\bgmv\b", text, re.I))
                 else "静态解析未通过")
        out.append({"code": "M1", "title": "SQL 解析失败",
                    "detail": extra,
                    "hint": "先确认 SQL 可解析（护栏会拦），再逐行人工核对"})

    stored = (stored_checks or {}).get("caliber") or []
    if stored:
        items = ["%s：%s" % (f.get("rule") or "口径", (f.get("message") or "")[:90])
                 for f in stored[:3]]
        out.append({"code": "M4", "title": "口径机检在生成时报过告警",
                    "detail": "；".join(items),
                    "hint": "生成时的告警不会随执行消失，确认你是有意这么写的"})
    return out


def _today() -> str:
    return _dt.date.today().isoformat()


def token(script_id: int, sql: str, user_id: str = "") -> str:
    """审批令牌：绑定记录号 + SQL 指纹 + 审批人 + 当日日期。

    绑 SQL：库里存的 SQL 可被重新生成覆盖，只绑记录号会让昨天的"我确认过"
    变成今天的免死金牌；绑审批人：不让 A 签的批给 B 拿去执行。
    """
    fp = hashlib.sha1((sql or "").encode("utf-8")).hexdigest()
    raw = "%s|%s|%s|%s" % (script_id, fp, user_id or "", _today())
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def verify(script_id: int, sql: str, given: str, user_id: str = "") -> bool:
    return bool(given) and hmac.compare_digest(
        token(script_id, sql, user_id), given.strip())


def gate(script_id: int, sql: str, stored_checks: dict | None = None,
         user_id: str = "") -> dict:
    """闸门结论：写表必审，need_confirm 恒为 True；risks 仅作审计依据。"""
    return {"need_confirm": True, "stage": "hitl_approval",
            "risks": risks(sql, stored_checks),
            "token": token(script_id, sql, user_id)}
