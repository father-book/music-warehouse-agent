# 63 · 给 WorkBuddy 的修改工单

> 先纠正一个前提：工程上没有“100% 完美”。
>
> 这里的“完美”只能定义成：**同一份代码、同一配置，128 题连跑 3 次都不掉题；所有失败都有确定原因；安全边界有测试；文档和代码数字一致。** 达不到这个，就别叫完美，只叫“当前最好”。

---

## 0. 直接粘给 WorkBuddy 的开场

```text
你是本项目（C:\Users\魏文铖\Desktop\毕业设计）的修改执行者。先读：
docs/61-端到端复测与开关AB.md 的 §六、§九、§十二；
docs/62-LangChain课程落地路线.md；
code/agent/README.md；
code/agent/graph.py、tools.py、node_generate_llm.py、node_react.py、
node_plan.py、gateway.py；
code/governance/pii.py。

硬约束：
1. 不要改 graph.py 的十节点拓扑，不要用 create_agent 替换它。
2. 不要换掉 gateway.chat 这个唯一模型出口，不要引入 ChatOpenAI 直连。
3. 不要为了“用上 LangChain”重写已经工作的 guard/caliber/costgate。
4. 每步只改一个主题，单独 commit；改完跑对应测试；失败就修或回退，不许口头“已完成”。
5. 以 docs/61 §六 为当前数字真值；README、tools.py 里的旧数字要同步，但 docs/33/34/41/50/54/55/56/59/60 是历史快照，不许回改。
6. 最后交一份报告：改了什么文件、为什么、测试命令与输出、还剩什么风险。

按下面 P0 → P1 → P2 做，P0 没全绿之前不要开新功能。
```

---

## P0：先把“单次 128/128”变成“可复现的稳定”

### P0-1 稳定性基线

先不要改代码。跑一次带投票的全量：

```powershell
cd C:\Users\魏文铖\Desktop\毕业设计
.\code\agent\venv\Scripts\python.exe eval\run.py --repeat 3 --json eval\last.json
```

判定：

- 128/128，且所有 value 题 `votes = 3/3`：通过。
- 任何一题 `2/3` 或 `1/3`：不算通过。先定位根因，再改代码。
- 只允许改“根因层”：缺指标补 `metrics.yaml`；检索漏召回补 `glossary.yaml` / `not_for` / 混合检索；护栏漏判补 `guard.py` 规则；口径歧义补 `caliber_guard`。
- 不许用“调高 temperature / 放宽判据 / 改 baseline”把波动压下去。

验收：`eval/gate.py` 通过，且没有稳定性告警；`eval/last.json` 里每题的 `votes` 可查。

### P0-2 文档与代码数字对齐

只改“当前对外文档”，不改历史快照：

- `code/agent/runtime/tools.py`：`validate_sql` 描述里的“26 条静态护栏”改成“27 条”。
- `code/agent/README.md`：把旧的“126 题 / 21 条护栏 / 42 题”等数字同步到 `docs/61 §六` 的 128 题 / 27 条 / 6 条口径机检。
- `docs/57`、`docs/58` 如果还有旧数字，按 `docs/61 §六` 校准；`docs/60` 等历史快照不动。

验收：面向用户的文档里不再出现“126 题、21 条、26 条、57 指标、173 项”这类旧值；历史快照目录保持原样。

### P0-3 PII 进模型前脱敏

现状：`governance/pii.py` 已经会脱手机号/身份证/邮箱/银行卡/IP，但主要用在审计和结果；用户问题进模型前还没完全脱。

改法：

- 在 `gateway.chat` 进入 `llm._transport_chat` 之前，对每条 message 的 `content` 调 `pii.redact`。
- 命中数写进返回值和台账备注；`prompt_head` 只能是脱敏后的文本。
- 不要重新写一套 PII 正则，复用 `governance/pii.py`。

必须补测试 `selftest_pii_gateway.py`：

- 输入含假手机号、身份证、邮箱各一条；
- 断言送进 transport 的 messages 里没有原文；
- 断言 `cost_ledger` 的 `prompt_head` 没有原文；
- 断言 `pii_hits = 3`。

验收：`selftest_audit.py`、`deploy_smoke.py` 全过，新测试全过。

---

## P1：把“能跑”变成“接口可校验、交互可恢复”

### P1-1 结构化输出：Pydantic 校验

现状：`node_generate_llm.py` 用 `json_mode` + `parse_json_object`，只保证“大概是 JSON”，不保证字段齐全/类型正确/没有多余字段。

改法：

- 新增 `code/agent/runtime/schemas.py`：
  - `SQLDraft`：`sql: str`、`used_tables: list[str]`、`metric_code: str | None`、`reason: str`、`assumptions: list[str]`，`extra="forbid"`。
  - `QueryPlan`：对齐 `planner.py` 现有字段。
- `node_generate_llm._call_once`：`SQLDraft.model_validate(obj)`；失败时把 `ValidationError` 前两条写进 `detail`，只重试一次；不要为了 `with_structured_output` 绕开 `gateway`。
- `planner.make_plan`：同样用 `QueryPlan.model_validate`。
- 新增 5 条坏输出测试：缺 `sql`、`reason` 是对象、多一个字段、`used_tables` 是字符串、`sql` 空串；要求都是“干净报错 + 不进执行”。

验收：`selftest_prompt.py`、`selftest_plan.py` 全过；10 道硬题（V16/C18/C15/C19 各 2 道 + 2 道普通）不退化。

### P1-2 真 HITL：澄清后能恢复

现状：`node_plan.py` 的 `need_clarify` 只是走 `refuse`，用户补一句后要重新问一遍，不是“中断 → 用户回答 → 恢复执行”。

这条不要和 P0/P1-1 混在一个 commit。做法：

- `graph.compile` 加 `checkpointer`，每次请求带 `thread_id`。
- `node_plan` 的 `need_clarify` 改成 `interrupt({"question": clarify_question, "thread_id": ...})`。
- `webapp.py` 的 `/api/ask` 返回 `interrupted` + 问题；新增 `/api/ask/resume` 接收用户回答，用同一 `thread_id` 恢复。
- 审计要能同时看到“中断”和“恢复”两条事件；恢复后不能重复执行同一 SQL。

验收：一个模糊问题返回 `interrupted`；补一句后能继续出 SQL；审计有两条事件；不破坏 128 题单轮评测。

> 如果 WorkBuddy 只做一件事，跳过这条；这是 LangGraph 课的任务，不是 LangChain 课的任务。

---

## P2：有余力再做，不做也不影响答辩

### P2-1 RAG 方法迁移到 few-shot

`verified.py` 现在用 BM25 检索“问题-SQL”示例。可以复用 `vecindex.py` 的 `BgeOnnxEncoder`，做 BGE 向量 + BM25 融合，只对 V16/C18/C15 这类硬题 A/B。

保留条件：硬题通过率上升，且 token 增幅不超过 10%；否则回退。不要为了“用了向量”而保留。

### P2-2 模型 Fallback / 工具 Retry

`gateway.py` 目前只有 DeepSeek。没有第二把 key / 第二个模型，就不要做 fallback；`tools.execute` 已把异常转文本给模型看，这比盲目 retry 更符合 ReAct。

---

## 不许碰的清单

1. **`graph.py` 的十节点拓扑**：固定拓扑、显式边、DAG 回放是答辩资产；`create_agent` 会把它变成不可审计的自由循环。
2. **`gateway.chat` 的唯一出口**：换 `ChatOpenAI` 直连会丢台账、预算、限流、出网校验。
3. **`guard.py` / `caliber.py` 的现有规则**：要加规则必须带正反例测试；不许为了过题放宽规则。
4. **`metrics.yaml` / `tables.yaml`**：改完必须跑 `gen_tables.py` + `sem_check.py`；不许绕过结构自检。
5. **`eval/baseline.json`**：只能用 `gate.py --update-baseline` 更新，不许手改。
6. **历史快照文档**：`docs/33/34/41/50/54/55/56/59/60` 保留当时数字，不回改。

---

## 已知边界（记录在案，本轮不修）

不是待办，是**明确知道有、也明确知道为什么不修**的地方。写下来是为了答辩时能直接回答“这个边界你考虑过吗”。

| # | 边界 | 触发条件 | 为什么本轮不修 |
|---|---|---|---|
| 1 | `gateway._estimate_tokens` 只认 `content` 为 `str` | 传多模态 `parts` 列表（`[{"type":"text","text":...}]`）时抛 `TypeError` | 本项目十节点全部传字符串，唯一的 `parts` 入口在 `_redact_messages`（已做非 `str` 透传保护）。修它要连带改 `_head`/`prompt_hash` 的取值语义，属独立一轮，不塞进 P0-3 / P1-1 |
| 2 | 答案缓存命中时不重算 `trust` | `cache.enabled: true` 且 `source` 为 `web`/`api` | 缓存只存问答快照，可信度随数据变化，命中即返回历史判定。评测链路 `source="eval"` 不进缓存，所以基线不受影响 |

> 第 1 条是 2026-11-15 P0-3 落 PII 脱敏时发现的：`_redact_messages` 对非 `str` 的 `content` 直接透传（不炸），但整条 `chat` 链路仍不支持 `parts`。**P1-1 也不要顺手改它**。

---

## 最终“可交付”验收清单

> **状态（2026-11-15，P0 + P1-1 + P1-2 交付后）：可复现验收通过。**
>
> 这里的“通过”指：同一份代码、同一配置，按每条后面给出的命令能复现出同样结果。
> **不是“100% 完美”**——P2 未做；字段级不确定性、在线自一致性、Milvus 三项也没有实现。

- [x] `smoke.py` 6/6。
      `cd code/agent && ./venv/Scripts/python.exe smoke.py` → `6/6 通过`
- [x] `deploy_smoke.py` 11/11。
      `./venv/Scripts/python.exe run_redis.py && ./venv/Scripts/python.exe deploy_smoke.py`
      → `11 通过 / 0 失败 / 0 跳过`，结论“部署可用”。
      必须与 `run_redis.py` 写进同一条命令：本机 redis 是它的子进程，独立跑会看到 Redis 假红。
- [x] 所有 `selftest_*.py` 全过。
      → **31 个脚本全部 `exit=0`**，无 `FAIL` / `Traceback`（`selftest_cache_redis.py`
      需先 `run_redis.py`；其余 30 个可独立跑）。
- [x] `eval/run.py --repeat 3`：128/128，且没有 `1/3`；`2/3` 必须写明根因和处置。
      `./code/agent/venv/Scripts/python.exe eval/run.py --repeat 3 --json eval/last.json`
      → `128/128 通过`，其中 **82 题 3/3**、**46 题 no-vote**（`零LLM` 标签或 `mode: stub`，
      进模型前就定死结论，重复跑只会得到同一个答案，因此不产生 votes）；
      `1/3` 0 条、`2/3` 0 条。
- [x] `eval/gate.py` 通过，无单题退化、无稳定性告警。
      → `门禁：通过（阈值 3.0 个百分点，无单题退化、无覆盖缩减）`；覆盖 100%（12/12 格）。
- [x] PII 测试：假手机号/身份证/邮箱不进模型、不进台账。
      `selftest_pii_gateway.py` → `21 通过 / 0 失败`（打桩 `_transport_chat` 与 `insert_cost`，
      断言 transport 与 `prompt_head` 都没有原文、`pii_hits=3`）；真调用复核 `pii_hits=3`、
      台账 `prompt_head='用户手机 [PHONE]、身份证 [IDCARD]、邮箱 [EMAIL] 的播放量是多少'`。
- [x] 结构化输出测试：5 种坏输出都干净报错。
      `selftest_schema.py` → `46 通过 / 0 失败`，覆盖缺 `sql`、`reason` 是对象、多一个字段、
      `used_tables` 是字符串、`sql` 空串，外加自然语言冒充 SQL 与多 JSON；坏输出不产生 SQL、
      只重试一次（模型调用数固定为 2）。
- [x] `docs/61 §六` 的数字与 README / tools.py 一致。
      → 128 题 / 27 条护栏 / 59 指标（原子 31 · 派生 21 · 衍生 7）/ 6 条口径机检 /
      175 项结构自检 / 31 套回归；P0-2、P0-2c、P1-1b 三次同步后用 grep 复核，
      面向用户的文档里已无「126 题 / 21 条 / 26 条 / 57 指标 / 173 项」；
      `docs/33/34/41/50/54/55/56/59/60` 历史快照保持原样。
- [x] 报告里写明“未做项”：不许假装全做了。
      → 本轮未做项：**字段级不确定性、在线自一致性采样（成本 ×3）、Milvus 向量库**。
      真 HITL 已在 P1-2 交付（commit `afd3631`），从“未做”移出。
- [x] P1-2 真 HITL：模糊问题返回 `interrupted`，补一句后能继续出 SQL，审计两条事件，重复恢复不重复执行。
      `selftest_hitl.py` → `55 通过 / 0 失败`（暂停无 SQL/无执行、恢复只执行一次、
      plan 不重算、重复 resume 不重跑、拒绝不生成、越权/不存在/空回答/复用 trace_id 四个边界）。
      接口层实测（TestClient + 打桩模型）：`/api/ask` 200 `interrupted=true` →
      `/api/ask/resume` 200 出 SQL → 再次 resume `duplicate_resume=true`；
      不存在 404、空回答 400、别人的 thread 403。全量 128 题仍 128/128。
- [ ] P2-1（few-shot 向量化）、P2-2（模型 fallback）：**未做，不勾**。

### 追加：长期偏好（显式写入，不存历史数字）

用户 2026-11-22 要求做长期记忆，并在「两者都要 + 自动归纳」与「只存偏好 + 显式写入」之间选了后者（按推荐方案）。原因：历史结论里的数字会被模型抄进本轮答案，口径一改就过期；自动归纳会把猜出来的偏好当事实，用户根本不知道系统记住了什么。

- [x] `governance/schema.sql` 新增 `user_memory`（按 user/tenant 隔离、软删、带 caliber_version）；`store.py` 四个函数（upsert/load/delete/touch）。
- [x] `memory.py`：只有显式句式（记住/以后/默认/都按…）才归纳；content 剥掉结果数字；按相关度 Top-3 召回；口径版本不一致一律不注入；指纹进缓存键。
- [x] `webapp.py`：`/api/memory` GET/POST/DELETE（只看自己的）；「记住」在 ask 入口短路返回，不拿它去跑图。
- [x] `selftest_memory.py` 29/0；`selftest_conversation.py` 35/35。
- [x] 128 题全量复测（2026-11-23 16:39，集群恢复后补跑）：`eval/run.py --repeat 3 --json eval/last.json` → **128/128，L1/L2/L3 均 100%，加权 100，耗时 893.8s**；稳定性 82 题 3/3、46 题 no-vote（41 拒答 + 2 元问题 + 3 无投票），**无 1/3、无 2/3**；soft_mismatch 0。
      `selftest_hitl.py` 同步恢复 **55/0**（此前 51/4 确为 MySQL 服务关闭所致）；`selftest_costgate.py` 热库后 **42/0**（冷启动时仅「EXPLAIN <2s」一项超时）；`selftest_memory.py` 34/0。

---

## WorkBuddy 的最后一句

不要报告“已完美”。只报告：

```text
改了什么：文件 / 函数 / 为什么
测试了什么：命令 + 实际输出
还剩什么：未做项 / 已知风险 / 需要用户拍板的点
```

能把这三件事说清楚，比“100% 完美”可信得多。
