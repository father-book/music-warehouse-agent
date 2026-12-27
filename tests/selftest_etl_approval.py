"""ETL 写表人工审计闸门自测（自动触发，不做选择性判断）。

离线部分：任意写表生成物都触发、W0 目标表、令牌绑定 SQL/人/记录号。
PG 部分：审批留痕落 etl_approvals 且不可变、一个令牌只放行一次、
        /api/etl/execute 无令牌绝不调用 Hive。

用法：python tests/selftest_etl_approval.py
"""
from __future__ import annotations

import datetime as _dt

import _bootstrap  # noqa: F401
from unittest.mock import patch

from agent.runtime import etl_gate
from agent.runtime.conf import load_config
from governance import store

PASS = FAIL = 0
SCRIPT_ID = -999001
API_SCRIPT_ID = -999002


def expect(cond, msg):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [ok] {msg}")
    else:
        FAIL += 1
        print(f"  [FAIL] {msg}")


SQL_MONEY = (
    "CREATE TABLE music_dw.dev_revenue_check AS "
    "SELECT dt, SUM(amount) AS revenue FROM dwd_pay "
    "WHERE dt='2026-11-08' GROUP BY dt"
)
SQL_PLAIN = (
    "CREATE TABLE music_dw.dev_cnt_check AS "
    "SELECT count(*) AS c FROM dwd_play_start WHERE dt='2026-11-08'"
)


def main() -> int:
    cfg = load_config()
    # 每次运行换一个审批人后缀，避免不可变留痕表里的 selftest 记录撞 UNIQUE
    uid = "u_appr_" + _dt.datetime.now().strftime("%H%M%S")

    print("[1] 自动触发：不看金额、不看风险清单")
    g1 = etl_gate.gate(SCRIPT_ID, SQL_MONEY, user_id=uid)
    g2 = etl_gate.gate(SCRIPT_ID, SQL_PLAIN, user_id=uid)
    expect(g1["need_confirm"] is True and g1["stage"] == "hitl_approval",
           "金额类生成物触发 hitl_approval")
    expect(g2["need_confirm"] is True and g2["stage"] == "hitl_approval",
           "纯计数类生成物同样触发（不再选择性放行）")
    expect(bool(g2["token"]), "非金额生成物也发审批令牌")
    expect(any(r["code"] == "W0" for r in g2["risks"]),
           "审计依据至少含 W0 写表项")
    expect("music_dw.dev_cnt_check" in g2["risks"][0]["detail"],
           "W0 明确写出目标表")

    print("[2] 风险清单只作审计依据，不决定触发")
    rs = {r["code"] for r in g1["risks"]}
    expect({"W0", "M1", "M2", "M3"}.issubset(rs),
           "金额类命中 W0/M1/M2/M3：%s" % sorted(rs))
    expect(etl_gate.gate(SCRIPT_ID, "CREATE TABLE x AS SELECT 1",
                         user_id=uid)["need_confirm"] is True,
           "最简写表语句也要审批")

    print("[3] 审批令牌绑定记录号 + SQL + 审批人 + 当日")
    tok = g1["token"]
    expect(etl_gate.verify(SCRIPT_ID, SQL_MONEY, tok, uid),
           "同一人、同一 SQL、同一记录通过")
    expect(not etl_gate.verify(SCRIPT_ID, SQL_MONEY, tok, "u_other"),
           "换审批人即失效")
    expect(not etl_gate.verify(SCRIPT_ID, SQL_MONEY + " ", tok, uid),
           "SQL 改一个空格即失效")
    expect(not etl_gate.verify(SCRIPT_ID + 1, SQL_MONEY, tok, uid),
           "换记录号即失效")
    expect(not etl_gate.verify(SCRIPT_ID, SQL_MONEY, "", uid),
           "空令牌不通过")
    expect(etl_gate.token(SCRIPT_ID, SQL_MONEY, uid)
           == etl_gate.token(SCRIPT_ID, SQL_MONEY, uid),
           "令牌可复算用于服务端核验")

    print("[4] 审批留痕落库与不可变触发器")
    try:
        ok, _ = store.init_schema(cfg)
    except Exception as e:
        ok, _ = False, str(e)
    if not ok:
        print("  [skip] 治理库未启动，跳过落库与接口段（离线断言仍有效）")
        print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
        return 1 if FAIL else 0

    tok = etl_gate.gate(SCRIPT_ID, SQL_PLAIN, user_id=uid)["token"]
    aok, aid = store.record_etl_approval(
        SCRIPT_ID, SQL_PLAIN, uid, tok,
        risks=etl_gate.risks(SQL_PLAIN), role="data_engineer",
        note="selftest", cfg=cfg)
    expect(aok and isinstance(aid, int) and aid > 0,
           "审批通过写入 etl_approvals，id=%s" % aid)

    rows = store.fetch_etl_approvals(SCRIPT_ID, cfg=cfg)
    expect(bool(rows) and rows[0]["approver"] == uid
           and rows[0]["token"] == tok,
           "审批记录可按 script_id 查回")
    expect(bool(rows) and any(r["code"] == "W0"
                              for r in (rows[0]["risks"] or [])),
           "审批记录带上 W0 审计依据")
    fp = etl_gate.hashlib.sha1(SQL_PLAIN.encode()).hexdigest()
    expect(bool(rows) and rows[0]["sql_fp"] == fp,
           "审批记录绑定 SQL 指纹")

    aok2, _ = store.record_etl_approval(
        SCRIPT_ID, SQL_PLAIN, uid, tok, note="selftest-dup", cfg=cfg)
    expect(not aok2, "同一令牌不能复用第二次执行（UNIQUE 约束）")

    with store.connect(cfg) as conn, conn.cursor() as cur:
        try:
            cur.execute("UPDATE etl_approvals SET note='tampered' WHERE id=%s",
                        (aid,))
            upd_blocked = False
        except Exception:
            upd_blocked = True
            conn.rollback()
        try:
            cur.execute("DELETE FROM etl_approvals WHERE id=%s", (aid,))
            del_blocked = False
        except Exception:
            del_blocked = True
            conn.rollback()
    expect(upd_blocked, "不可变触发器拦住 UPDATE")
    expect(del_blocked, "不可变触发器拦住 DELETE")

    print("[5] /api/etl/execute 无令牌不执行，带令牌才落审批并跑 Hive")
    from fastapi.testclient import TestClient
    import webapp  # apps/webapp.py，由 _bootstrap 注入 apps/

    fake_rec = {"id": API_SCRIPT_ID, "sql_text": SQL_PLAIN, "checks": {},
                "user_id": uid, "target_table": "music_dw.dev_cnt_check"}
    fake_ctx = {"user_id": uid, "role": "data_engineer"}
    calls = []
    webapp.app.dependency_overrides[webapp.current_user] = lambda: fake_ctx
    try:
        with patch.object(webapp.store, "get_etl_script", return_value=fake_rec), \
             patch.object(webapp.store, "record_etl_exec", return_value=True), \
             patch.object(webapp.etl_rowcount, "upsert", return_value={"ok": True}), \
             patch.object(webapp.etl_exec, "execute_ctas",
                          side_effect=lambda *a, **kw:
                              (calls.append(1) or
                               {"ok": True, "rows": 1, "seconds": 0.1,
                                "refreshed": True,
                                "target": "music_dw.dev_cnt_check"})):
            cli = TestClient(webapp.app)
            r0 = cli.post("/api/etl/execute", json={"id": API_SCRIPT_ID})
            d0 = r0.json()
            expect(r0.status_code == 200 and d0.get("need_confirm") is True
                   and d0.get("stage") == "hitl_approval",
                   "无令牌：返回 hitl_approval，不执行")
            expect(any(x["code"] == "W0" for x in d0.get("risks") or []),
                   "审批页返回 W0 写表依据")
            expect(len(calls) == 0, "无令牌时 Hive 调用次数 = 0")
            expect(bool(d0.get("token")), "审批页下发绑定审批人的令牌")

            rbad = cli.post("/api/etl/execute",
                            json={"id": API_SCRIPT_ID, "confirm_token": "deadbeef"})
            expect(rbad.json().get("need_confirm") is True and len(calls) == 0,
                   "错令牌：仍不执行")
        # 带真令牌：另起 patch，避免作用域交叉
        fresh_tok = etl_gate.gate(API_SCRIPT_ID, SQL_PLAIN, user_id=uid)["token"]
        with patch.object(webapp.store, "get_etl_script", return_value=fake_rec), \
             patch.object(webapp.store, "record_etl_exec", return_value=True), \
             patch.object(webapp.etl_rowcount, "upsert", return_value={"ok": True}), \
             patch.object(webapp.etl_exec, "execute_ctas",
                          side_effect=lambda *a, **kw:
                              (calls.append(1) or
                               {"ok": True, "rows": 1, "seconds": 0.1,
                                "refreshed": True,
                                "target": "music_dw.dev_cnt_check"})):
            cli = TestClient(webapp.app)
            r1 = cli.post("/api/etl/execute",
                          json={"id": API_SCRIPT_ID, "confirm_token": fresh_tok})
            d1 = r1.json()
            expect(d1.get("ok") is True and d1.get("approved") is True
                   and d1.get("approval_id"), "有效令牌：落审后执行成功")
            expect(len(calls) == 1, "Hive 恰好调用 1 次")
            r2 = cli.post("/api/etl/execute",
                          json={"id": API_SCRIPT_ID, "confirm_token": fresh_tok})
            expect(r2.json().get("stage") == "approval_persist_failed"
                   and len(calls) == 1,
                   "同一令牌二次执行被 UNIQUE 拦住，不重跑 Hive")
    finally:
        webapp.app.dependency_overrides.pop(webapp.current_user, None)

    print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
