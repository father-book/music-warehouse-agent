# 62 · LangChain 120 集怎么落到毕业设计上

> 结论：不要按 120 集顺序看。你的项目已经跑到课程中后期：LangGraph 固定十节点、4 个工具、27 条 SQL 护栏、6 条口径机检、128 题评测、Hybrid(BGE) R@4 49.6%。
>
> 课程对你不是“从零学”，而是“补 3 个标准接口 + 找 3 个真实缺口”。120 集里大约只有 **5.5~6 小时** 值得看，其余 15 小时是重复演示、参数细节和客服知识库项目。

---

## 一、先看清：课程和你项目谁在前面

| 课程模块 | 你项目里的对应物 | 判断 |
|---|---|---|
| 11–24 模型调用 | `llm.py` + `gateway.py`，已有唯一出口、台账、预算、限流 | 只看消息怎么传，不要把 `gateway` 换成 `ChatOpenAI` 直连 |
| 25–32 消息与 Prompt | `node_react.py` 手拼 OpenAI messages；`promptlib.py` 管铁律与上下文 | 看 25–27 建立消息心智模型，30–31 可跳 |
| 33–40 工具调用 | `tools.py` 4 个工具：`search_semantic` / `get_metric_def` / `validate_sql` / `submit_sql` | 值得看；只迁移一个工具做标准化，不重写 ReAct 循环 |
| 41–50 结构化输出 | `node_generate_llm.py` 用 `json_mode` + 手写 `parse_json_object`；`planner.py` 也是手写 JSON | **最值得看，也最值得改**：加 Pydantic 模型，把“字段缺失/多余”变成可判错误 |
| 51–63 Agent 本体 | `graph.py` 固定拓扑 + `node_react.py` 可选 ReAct | 课程 demo 不如你的工程化；只看 Agent 定义和 tool binding，不要用 `create_agent` 替换现有图 |
| 64–85 中间件 | `guard.py` 27 条、`caliber.py` 6 条、`etl_gate.py`、`costgate.py`、`trust.py`、`gateway.py` | 不重建；只对照找缺口：PII 是否在进模型前脱敏、澄清是否只是拒答 |
| 86–101 记忆 | `webapp.py` 只带最近 3 轮问答摘要 | 不是核心；长期记忆可跳，除非论文要写“用户偏好记忆” |
| 102–120 RAG | `retrieval.py` Hybrid BM25+BGE；`vecindex.py` 内存向量索引；约 180 条语料 | 你的主链路已经超过课程客服 demo；只借“切分/召回/评测”的方法，不搬 Milvus 客服项目 |

一句话：**课程里真正能改你项目的，是 33–40、41–44、50、66–67 这四段；RAG 那段是“对照”，不是“照做”。**

---

## 二、课程筛选表：只看这些

| 顺序 | 集号 | 用大白话说，这段在解决什么 | 看的时候对照哪里 | 看完做什么 |
|---|---|---|---|---|
| 1 | 11–12、25–27 | 模型怎么收话、怎么回话；`system/user/assistant/tool` 四种消息各装什么 | `node_react.py` 的 `messages.append(...)`；`state.py` 的 `history_turns` | 不写代码；画一张“消息流向图”，能说清 ToolMessage 为什么必须带回历史 |
| 2 | 33–36、38–40 | 怎么把“查表结构/查口径/验 SQL”包装成模型能调的工具；参数描述怎么写模型才调得对 | `tools.py` 的 `SPECS`、`MAX_RESULT_CHARS`；`node_react.py` 的工具循环 | 只迁移 `search_semantic` 一个工具到 `@tool` + `args_schema`，其余三个先不动 |
| 3 | 41–44、50 | 怎么逼模型交固定格式的作业，而不是一段散文；Pydantic 模型、字段校验、失败重试 | `node_generate_llm.py` 的 `_call_once` / `parse_json_object`；`planner.py` 的 `PLAN_SPEC` | 新增 `schemas.py`，用 `SQLDraft` / `QueryPlan` 校验现有 JSON；不绕开 `gateway` |
| 4 | 66、67、69–71、73 | 危险操作先问人、敏感信息先遮、调用次数/预算上限、模型挂了换路 | `node_plan.py` 的 `need_clarify`；`governance/pii.py`；`gateway.py` 的预算/限流；`node_react.py` 的 `max_tools` | 只做 PII 进模型前脱敏；HITL 的“真中断/恢复”留给 LangGraph 课 |
| 5 | 102–106、107–112、113–116（1.5 倍速） | RAG 为什么先检索再回答；文档怎么切、怎么嵌、怎么取；Milvus 是什么 | `retrieval.py` 的 BM25/BGE 融合；`vecindex.py` 的 `BgeOnnxEncoder`；`verified.py` 的 BM25 few-shot | 不装 Milvus；选做：把 `verified.py` 的示例检索升级成 BGE 向量 + BM25 融合 |
| 选看 | 51–55 | Agent = 模型 + 工具 + 循环；模型怎么决定调哪个工具 | `graph.py` 的 route/react/generate/validate/execute；`node_react.py` | 只看概念，不跟写 `create_agent`；现有固定拓扑更适合审计与答辩 |

### 可以直接跳过

- 07：conda 安装，你会。
- 13–15、22–24：多平台/中转/profile 参数，你只用 DeepSeek 一个。
- 30–31：PromptTemplate，你已有 `promptlib.py`，看了也不会换。
- 45–49：TypedDict / JSON Schema / dataclass 三种替代方案；你 `state.py` 已经在用 TypedDict，Pydantic 只补输入输出模型。
- 58–60：ToolStrategy 字段细节。
- 61–62：错误处理/流式；你已有 `generate_error`、`cache`、`audit`，不是当前瓶颈。
- 64–65、68、72、74–85：中间件细节与 hook 体系；知道名字即可。
- 86–101：长期记忆四种访问方式；你的 Web 只保留 3 轮，够用。
- 113–120 的动手部分：Milvus 安装、客服知识库项目；你的语料是表/指标/口径，不是客服 FAQ。

---

## 三、5 天执行表（每天 1.5 小时，可拆成 6~7 天）

### Day 1：先读懂自己的项目，再看“消息”

- 0.5h：读 `code/agent/README.md` 第一~四节、`graph.py` 前 160 行、`tools.py`、`node_react.py` 前 200 行。
- 跑一次基线：
  ```powershell
  cd C:\Users\魏文铖\Desktop\毕业设计\code\agent
  .\venv\Scripts\python.exe run.py "2026-11-08 的 DAU 是多少" --trace
  ```
- 1h：看 11–12、25–27（1.5 倍速）。
- 产出：在笔记里写清“用户问题 → system prompt → assistant tool_calls → tool 结果 → assistant 最终 SQL”这条消息链，对应 `node_react.py` 哪几行。

### Day 2：工具层只改一个

- 1.5h：看 33–36、38–40。37 可快进，39 只看多工具 demo。
- 改 `code/agent/runtime/tools.py`：只把 `search_semantic` 改成 `@tool` + Pydantic `args_schema`，用 `convert_to_openai_tool` 生成原来的 `SPECS` 形状；`gateway.chat` 和 `node_react.py` 一行不改。
- 验收：
  ```powershell
  .\venv\Scripts\python.exe tests\selftest_react.py
  ```
  期望 33/33；再用一个需要先检索再写 SQL 的问题开 ReAct，确认工具调用次数没有变多。

### Day 3：结构化输出，最值钱的一天

- 1.5h：看 41–44、50。重点看 Pydantic 模型、字段校验、解析失败怎么重试；`with_structured_output` 只看思想。
- 新增 `code/agent/runtime/schemas.py`：
  - `SQLDraft`：`sql: str`、`used_tables: list[str]`、`metric_code: str | None`、`reason: str`、`assumptions: list[str]`，`extra="forbid"`。
  - `QueryPlan`：对齐 `planner.py` 现有的字段。
- 改 `node_generate_llm.py` 的 `_call_once`：`SQLDraft.model_validate(obj)`，失败时把 `ValidationError` 的前两条写进 `detail`，重试一次；不要为了 `with_structured_output` 绕开 `gateway`。
- 验收：
  ```powershell
  .\venv\Scripts\python.exe tests\selftest_prompt.py
  .\venv\Scripts\python.exe tests\selftest_plan.py
  ```
  期望全过；再抽 10 道硬题（V16、C18、C15、C19 各 2 道 + 2 道普通）跑一遍，确认不会因为多一个字段就整题失败。

### Day 4：安全缺口，不要重写中间件

- 1.5h：看 66、67（重点），69–71、73（1.5 倍速对照）。
- 先做审计表，不写代码：

  | 课程中间件 | 你项目对应 | 结论 |
  |---|---|---|
  | HumanInTheLoop | `node_plan.py` 的 `need_clarify` → `refuse` | 只是“拒答并让用户补一句”，没有“中断后恢复”；P1，放 LangGraph 课 |
  | PIIMiddleware | `governance/pii.py` 只脱审计/结果 | 进模型的 prompt 还没脱；P1，今天做 |
  | ToolCallLimit | `node_react.py` 的 `max_tools=8` | 已有，不重建 |
  | ModelCallLimit | `gateway.py` 的预算/日限额/每分钟限流 | 已有，不重建 |
  | ModelFallback | 目前只有 DeepSeek | 可选；没有第二把 key 就不做 |
  | ToolRetry | `tools.execute` 把异常转文本 | 可选；现有“让模型看到工具炸了”更符合 ReAct |

- 做 PII 前置：在 `gateway.chat` 进入传输层之前，对每条 message 的 `content` 调 `governance.pii.redact`，把命中数写进返回值和台账备注；不要把原文再写进 `prompt_head`。
- 验收：
  ```powershell
  .\venv\Scripts\python.exe tests\selftest_audit.py
  .\venv\Scripts\python.exe deploy_smoke.py
  ```
  再用一个带假手机号的问题跑一次，确认 `cost_ledger` 里没有明文号码、`pii_hits > 0`。

### Day 5（选做）：RAG 只借方法，不搬项目

- 1h：看 102–106、107–112、113–116（1.5 倍速）。117–120 跳过。
- 不要动 `retrieval.py` 的主链路，也不要把 `metrics.yaml` / `tables.yaml` 切块丢进向量库——表/指标的 `grain`、`caveats`、`not_for` 是结构化字段，切碎就丢约束。
- 选做：把 `verified.py` 的 few-shot 检索从“纯 BM25”升级成“BGE 向量 + BM25 融合”，复用 `vecindex.py` 的 `BgeOnnxEncoder`；只对 V16/C18/C15 这类硬题做 A/B，如果通过率不升、token 反升，就回退。
- 产出：一段“为什么 180 条语料用内存向量索引、不用 Milvus”的答辩说明；这比装一个 Milvus 更能加分。

---

## 四、三个真正值得改的地方（按优先级）

### A. 结构化输出（最高优先级）

- 文件：新增 `code/agent/runtime/schemas.py`；改 `node_generate_llm.py`、`planner.py`。
- 解决：现在 `json_mode` 只保证“大概是 JSON”，不保证“字段齐全、类型对、没有多余字段”；模型少一个 `used_tables` 或把 `reason` 写成对象，就要靠后面猜。
- 验收：`selftest_prompt.py`、`selftest_plan.py` 全过；10 道硬题不退化。

### B. 工具 schema 标准化（中优先级）

- 文件：`code/agent/runtime/tools.py`。
- 解决：4 个工具的 JSON schema 是手写的，描述和实现容易漂移；`validate_sql` 的描述还写着“26 条静态护栏”，而 `docs/61` 已经是 27 条。
- 做法：只迁移 `search_semantic` 一个工具，验证 `@tool` + `args_schema` + `convert_to_openai_tool` 能和现有 `gateway.chat` 兼容；不要一次改四个，也不要把 `node_react.py` 换成 `create_agent`。
- 验收：`selftest_react.py` 33/33；ReAct 工具调用次数不增加。

### C. PII 进模型前脱敏（安全优先级）

- 文件：`code/agent/runtime/gateway.py`、`code/governance/pii.py`（只复用，不重写规则）。
- 解决：现在 PII 主要在“结果脱敏”和“审计脱敏”，用户问题里的手机号/身份证仍可能进模型。
- 验收：`selftest_audit.py`、`deploy_smoke.py` 全过；台账里没有明文 PII。

### 选做 D. RAG 方法迁移到 few-shot（答辩加分，不强制）

- 文件：`code/agent/retrieval/verified.py`。
- 解决：现在相似示例是 BM25；用 BGE 向量 + BM25 融合，可能把“问法不像但形状像”的示例捞回来。
- 验收：只在 V16/C18/C15 等硬题上 A/B；通过率不升就回退，不要为了“用了向量”而保留。

---

## 五、这些别做

1. **不要用 `create_agent` 替换 `graph.py`。** 你的固定十节点、显式边、DAG 回放、审计是答辩资产；换成自由 Agent 会丢可解释性。
2. **不要把 `gateway.chat` 换成 `ChatOpenAI` 直连。** 那样会绕开台账、预算、限流、出网校验；课程里的 `init_chat_model` 只看不搬。
3. **不要把 `metrics.yaml` / `tables.yaml` 切块进 Milvus。** 你的语料是结构化元数据，不是长文档；切块会破坏 `grain`、`caveats`、`not_for`。
4. **不要为了“用上中间件”重写 `guard.py` / `caliber.py` / `costgate.py`。** 你已经有等价物；课程的作用是帮你发现“PII 前置”和“澄清中断”两个缺口。
5. **不要每改一行就跑 128 题全量。** 全量约 300 秒、约 1 元；平时跑对应 selftest + 10 道硬题，三处都改完再跑一次全量。
6. **不要混看 0.x 老教程。** 只看 2026-06 版；`LLMChain`、`AgentExecutor` 那套和现在的 LangChain 1.x 不是一回事。

---

## 六、验收命令

```powershell
cd C:\Users\魏文铖\Desktop\毕业设计\code\agent

# 基线
.\venv\Scripts\python.exe run.py "2026-11-08 的 DAU 是多少" --trace

# 分块自测
.\venv\Scripts\python.exe tests\selftest_react.py
.\venv\Scripts\python.exe tests\selftest_prompt.py
.\venv\Scripts\python.exe tests\selftest_plan.py
.\venv\Scripts\python.exe tests\selftest_audit.py
.\venv\Scripts\python.exe deploy_smoke.py
```

全量评测只在三处改完后跑一次：

```powershell
cd C:\Users\魏文铖\Desktop\毕业设计
.\code\agent\venv\Scripts\python.exe eval\run.py --json eval\last.json
```

期望不低于 127/128；如果掉到 126，先看 `failed_ids` 和 `trace`，不要先调门禁阈值。

---

## 七、两句话的答辩口径

- “我没有把项目改成 LangChain Demo；我是用课程里的标准接口，重构了已有的自研实现。工具层对应 `tools.py`，结构化输出对应 `node_generate_llm.py`，中间件对应 `guard/caliber/costgate/trust`。”
- “课程里的 HITL、PII、限流、Fallback 我不是从零新建，而是对照现有实现找缺口；目前补的是 PII 进模型前脱敏，澄清中断留给 LangGraph 的 checkpointer。”

---

## 八、下一门 LangGraph 课怎么接

不用再按 6 小时全看。你已经有 `graph.py` 固定图，第二门课只看三块：

1. `interrupt` + `checkpointer`：把 `node_plan.py` 的“需要澄清 → 拒答”改成“中断 → 用户回答 → 恢复执行”。
2. 子图：如果以后要把“检索/规划/校验”拆成独立子图，再看。
3. 状态持久化：会话恢复、审计回放，你已经有一半，补 `thread_id` 即可。

其余状态机、Command、边定义，你已经在项目里做过，不必重看。
