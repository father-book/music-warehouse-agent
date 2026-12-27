# 60 · Agent 能力补齐记录（P0 六项对照 JD 之后）

起因：把 Boss 直聘上 Agent 开发岗的 JD 按 P0/P1/P2 归类后，逐条对到本项目代码上。

| JD P0 | 补齐前 | 现在 |
|---|---|---|
| Python + FastAPI + 异步 | 10 个路由全同步 def | `/api/ask` 异步 + 线程池桥接 + 信号量 + 硬超时 |
| Prompt 全家桶 | 只有上下文工程 | + CoT（结构化 plan）、Few-shot（Verified Query）、Self-Consistency |
| RAG 完整管线 | 只有 BM25 | + 稠密向量（TF-IDF+SVD）、混合融合、规则 rerank |
| LangChain / LangGraph | 已有 | 不变 |
| Function Calling / Tool Use | 无 | + 4 个工具 + ReAct 循环 |
| Planning + Memory + Tools | 只有 Memory | + 独立 Planning 阶段（计划可校验） |

**全部默认关闭。** 126 题基线是在"全关"下跑出来的，改默认值等于偷偷改基线。
每项都要先用对应 A/B 脚本复测，确认不退化才能开。

---

## 一、RAG：稠密向量 + 混合融合 + rerank

### 为什么不引神经 embedding

语料是 177 条结构化元数据（42 表 / 57 指标 / 75 术语 / 3 口径规则），不是自然
语言长文本。sentence-transformers 要数百 MB 模型 + torch，本机磁盘紧、无 GPU、
pip 常年被墙；换来的语义泛化在这个语料规模上无法覆盖依赖成本。

所以稠密表示用 **TF-IDF 加权 → L2 归一化 → SVD 投影（LSA）**：本质是矩阵分解，
零外部依赖、可复现、可被 A/B 证伪。代码注释和本文档都叫它 LSA，不叫"embedding 模型"。

### 三段式

```
Embedding   TF-IDF(sublinear tf) → L2 归一化 → SVD 降到 128 维（语料 < N 时自动收缩）
检索        余弦相似度暴力扫描（177 条，近似索引是负优化）
Rerank      规则化多特征：精确点名 / 中文名覆盖 / 字段覆盖 / not_for 负向排除
```

### 实测（`python eval/retrieval_ab.py`，115 题）

判定：路由召回的表，是否覆盖最终 SQL 实际用的那张表。这是**检索层代理指标**，
不是业务通过率。

| 方案 | R@4 | MRR | ms/题 |
|---|---|---|---|
| BM25（现状，主链路） | 28.7% | 0.193 | 0.07 |
| 稠密(LSA) 单路 | 24.3% | 0.168 | 0.20 |
| BM25 + rerank | 28.7% | 0.184 | 0.24 |
| **Hybrid α=0.3** | **33.9%** | **0.238** | 0.51 |
| vecindex 内 BM25 基线 | 26.1% | 0.175 | 0.25 |

三个结论：

1. **稠密单路打不过 BM25**（24.3% vs 28.7%）。表名和中文指标名是专有名词，词频
   精确命中比语义相似更准。
2. **rerank 单独几乎无效**（28.7% → 28.7%，MRR 还降了 0.009）。在只有 4 个候选时，
   精确点名/中文名覆盖这些特征区分度太低。
3. **增益全部来自两路融合**：28.7% → 33.9%，+5.2pp（相对 +18%），MRR +0.045。

代价：0.07 → 0.51 ms/题。一次模型调用是 2~4 秒，这 0.44ms 是噪声。

`hybrid_enabled=false` 时回落到 vecindex 内置 BM25（26.1%），**不等于**主链路 BM25
（28.7%）——两套文档表示的字段权重不同。看融合增益用前者，看接入收益用后者。

---

## 二、Prompt 三件套

### CoT：结构化 plan 字段

不用"请一步一步思考"这种自由文本——模型会写一大段散文，还得再解析，而且这段话
不进任何下游校验。改成在 JSON 里加 `plan` 对象（metric / source_table / joins /
filters / time_condition / shape），**放在 sql 字段之前**。自回归模型会先填 plan
再写 sql，思维链因此可被 validate 事后核对（`plan.source_table` 必须出现在 SQL 里）。

代价：提示词 +184 token。

### Few-shot：Verified Query 库

数据来源两类，都要求 SQL 可解析且不含 PII：
- `eval/baseline.json` 里 status=PASS 的题（期望值独立重算，不是自证）
- `qa_logs` 里 verdict=pass 的问答（PG 不可用时自动跳过）

日期一律替换成 `<本次时间窗>`：示例里留 `dt = '2026-11-08'`，模型会养成硬编码日期的习惯。

**三个过滤，缺一个就会把模型带歪：**

1. **排除问题自身**。示例池里就有这道题的答案，不排除等于把答案抄给模型——
   评测虚高，A/B 失去意义。
2. **形态过滤**。相似问题 ≠ 相似 SQL。实测「2026-11-08 的 DAU 是多少」检索到
   最相似的是「DAU 比昨天多多少」（3.70 分），但那版 SQL 有对比窗口、输出两列。
   所以按答案形态（scalar/comparison/ranking/ratio/trend/detail/distribution）过滤，
   一条同形态的都没有时返回空，宁可不给。
3. **分数门槛 2.0**。完全不相关的问题在 100+ 条语料上也能拿到 0.5~1.5 的噪声分。

形态预判（`guess_shape`）与 baseline 人工标注的一致率：**53/77 = 68.8%**。
主要混淆是 argmax→ranking（6 次）和 distribution→scalar（5 次）。这个准确率不算高，
但配合严格阈值，至少挡掉了最危险的错配。

### Self-Consistency

temperature=0.7 采样 N 次，用 **sqlglot 重新序列化后的结构指纹**投票。

不比字符串：换个别名、多个空格就永远不等。也不强行合并别名差异——别名不同的
两版可能真是两种写法，让它们分票、平票取第一次生成，比硬合并安全。

只在首次生成启用。修复路径已经有护栏 fix 指明改法，再采 3 次等于把同一份 fix
读 3 遍，成本翻倍而分歧极小。

### 实测 A/B（`python eval/prompt_ab.py --limit 20`，实际可用 17 题）

判定不依赖 Doris，用两个"必要不充分"的判据：
- **护栏通过**：生成的 SQL 过 26 条静态护栏（该拦的没拦 = 直接不可用）
- **表一致**：用到的表与基线 SQL 完全一致（选错表 = 口径必然错）

| 档位 | 护栏通过 | 表一致 | 均 token | 均耗时 | 成本¥ |
|---|---|---|---|---|---|
| off | 100.0% | 82.4% | 2036 | 14.5s | 0.0804 |
| cot | 100.0% | 82.4% | 2213 (+9%) | 14.8s | 0.0924 |
| fewshot | 100.0% | 82.4% | 2175 (+7%) | 15.0s | 0.0849 |
| cot+fewshot | 100.0% | 82.4% | 2358 (+16%) | 13.8s | 0.0977 |

**结论：两项判据零变化，成本涨 7%~16%。默认保持关闭。**

这个结果和失败案例库那次（`docs/59`，6/6 对 6/6、成本 +6.8%）一模一样，是第二次
同类证伪。但要说清楚它证明了什么、没证明什么：

**证明了**：在"基础生成已经 100% 过护栏、82% 表一致"的样本上，再给 CoT 和 few-shot
没有任何可测收益，只有成本。

**没证明**：
1. **判据封顶**。护栏通过率 100%，本身就无从提升——样本里没有失败案例可供修复。
   要测出差异，得用一份"基础生成会失败"的题集。
2. **判据过严**。`表一致` 要求集合完全相等。实测「2026-11-08 的 DAU 是多少」被判
   "缺 dws_user_daily"，但模型用的 dwd_session 才是指标定义里的源表——
   两个都可能是对的，判据把等价解判成了错。更合理的做法是比数值，那需要 Doris。
3. **样本量**。17 题，每档差异 0pp，统计上也说明不了"一定没用"。

所以准确的表述是：**在这套判据和这批样本上测不出收益，成本增量是确定的。**
要真判它有没有用，得等 Doris 起来跑 L2 数值对比。

---

## 三、Function Calling + ReAct

### 只有 4 个工具，且没有 run_sql

执行 SQL 在本项目里要过执行闸门（金额类需二次确认令牌、扫描量过成本闸、结果落审计）。
把它做成模型可自主调用的工具，等于让模型自己签发自己的通行证——一次死循环能扫穿
全表，而台账上只看到"调了 run_sql 4 次"。

所以 ReAct 的职责边界是**规划与自检**，不是执行：

| 工具 | 作用 | 副作用 |
|---|---|---|
| `search_semantic` | 检索表/指标 | 无（纯本地） |
| `get_metric_def` | 查指标口径详情 | 无（语义层） |
| `validate_sql` | 调 26 条护栏 | 无（子进程） |
| `submit_sql` | 提交最终 SQL | 无（终止信号，不执行） |

四步全本地、零外部副作用，也不碰 Doris。模型可以放开试错，错了护栏立刻告诉它。

### 防护

- `max_steps` 4 轮、`max_tool_calls` 8 次，双上限防死循环
- 同一工具同一参数重复调用 → 识别并提示"换个查法"，不重复执行
- 工具异常转文本返回给模型（观察结果也是信息），不让整个问数崩
- ReAct 没交出 SQL → 回落到一次成型，标记 `generate_via=react-fallback-generate`

### 传输层改动

`llm._transport_chat` 加 `tools` / `tool_choice` 透传，返回 `tool_calls`；
`gateway.chat` 同参数透传，并把工具名写进台账 note。

**必须走网关**：否则"模型自己决定调哪个工具"会变成没有预算和台账约束的野路子。

json_mode 与 tools 互斥（DeepSeek 会回 400），传了 tools 时强制关掉 json_mode。

---

## 四、Planning（Plan-and-Execute）

和 CoT 的区别：

| | cot | planning |
|---|---|---|
| 调用次数 | 1 | 2 |
| plan 可被程序校验 | 否（只是文本） | 是（规则校验） |
| 计划错了怎么办 | 已经写完 SQL 了 | 只重做计划 |

校验规则（`planner.validate_plan`）：

| 情况 | 级别 |
|---|---|
| 引用了不存在的表 | REJECT |
| 缺时间条件且未标记澄清 | REJECT |
| 空计划 | REJECT |
| 引用了语义层不存在的指标 | WARN |
| 用了候选表之外的表 | WARN（语义层反查出来的表可能不在候选里） |
| shape 不在枚举内 | WARN |
| 标记要澄清却没写问什么 | WARN |

计划被 REJECT 时**不注入提示词、不阻断流程**（一份自己都过不了校验的计划，塞给
模型只会把 SQL 一起带歪）。唯一中断的情况是模型明确说"这问题有歧义，得问清楚"——
这时走 refuse 让用户补信息，比猜一个口径强。

开 Planning 时自动停用 CoT 的 plan 字段：两份计划并存，模型会二选一，而且多半
选后者（更靠后），规划阶段白做。

---

## 五、异步化

只改 `/api/ask` 一条。33 个路由里只有它是长耗时（等模型 2~10 秒）。

其余路由保持同步 def：它们本身是毫秒级，改 async 只是多一次调度开销，而且在
async 函数里漏包一个阻塞调用会**直接卡死整个事件循环**——比同步 def 危险得多。

三个改动：

1. `async def api_ask` + `run_in_threadpool(_ask_blocking, ...)` 整体桥接
2. `asyncio.Semaphore(max_concurrent_ask=8)` 限并发
3. `asyncio.wait_for(timeout=300)` 硬超时，超时返回 504 并说明原因

信号量是实际收益：没有它，20 个并发 ask 各自占一个线程等模型，anyio 默认线程池
只有 40 个，几个用户连点就能占满，之后连"读首页"都排不上。

不拆细粒度并发的原因：DB 连接池只有 `pool_size=3`，两个查询"并发"只会互相抢连接。

信号量按 `(事件循环, 上限)` 缓存：上限变了要重建（配置热改生效），循环变了也要
重建（Semaphore 内部缓存创建它的 loop）。

---

## 六、踩到的七个坑（全是静默失败）

这一节比上面五节都值钱——每个都是**不报错、但结果是错的**。

### 1. 缓存键不含能力开关 → A/B 全废

`answercache.make_key` 原本只看「问句 × 策略 × 语义层 × 模型参数」。开了 CoT 之后
同一个问题仍然命中关闭时那份答案。实测：开 Planning 后节点确实进了链路
（`route → plan → generate`），但返回的 state 里连 `plan` 键都没有——整条结果是
从旧缓存回放的。

修：`make_key` 加 `features_fingerprint`（cot/fewshot/plan/react/backend/alpha/
failcase）。代价是这批开关一改旧缓存全失效，这是对的——它们确实改变答案。

### 2. LangGraph 只保留 AgentState 注解过的键

`node_plan` 返回了 `{"plan": ..., "plan_valid": ...}`，但最终 state 里没有。
原因：`StateGraph(AgentState)` 按 TypedDict 的注解建 channel，**没声明的键被静默丢弃**。

修：在 `state.py` 显式声明 plan / plan_issues / plan_meta / plan_valid /
plan_need_clarify / react_trace / generate_via。并加了防回归断言（`test_state_declared`）。

### 3. `route()` 返回增量 dict，A/B 里 question 是空的

真实链路靠 LangGraph 合并入参与节点返回，所以 `route()` 只返回增量。A/B 脚本
直接调 `route()` 再传给 generate，`state["question"]` 是 `None` → few-shot 检索
拿到空问题 → 静默不注入。

表现：fewshot 档的 token 和 off **一模一样**（1970 vs 1970）。如果不看这个数字，
会得出"few-shot 零影响"的假结论。

修：A/B 里 `st = {"question": q}; st.update(route(...))`。

### 4. few-shot 把问题自身当示例

示例池里就有这道题的答案。检索「2026-11-08 的 DAU 是多少」，首位命中的就是它自己
（3.70 分）。这在评测时就是数据泄漏。

修：规范化后完全相等的问题跳过。

### 5. 相似问题 ≠ 相似 SQL 形状

去重之后仍然不对：「DAU 是多少」的第二个示例是「11-01 和 11-08 的 DAU 对比」，
SQL 有对比窗口、输出两列。照着它学会写歪。

修：按答案形态过滤，没有同形态的就不给示例。

### 6. 稠密编码投影后维度错配 → 静默返回空

`encode()` 返回词表维度（934），但 `matrix` 是投影后维度（128），
`q @ matrix.T` 形状不匹配，被 `if q.shape[0] != matrix.shape[1]: return []` 挡成空列表。

修：保存右奇异向量 `V_k`，查询侧 `vec(V) @ basis(V,k)` 投到同一子空间。

### 7. 索引用 `id(cfg)` 做缓存键 → 地址复用串索引

cfg 被 GC 后地址会复用，下一次请求可能拿到别人的索引（不同的 dense_dim / 语料）。

修：键改成「影响索引构造的配置 + 语义层文件 mtime」，语料一改自动失效。

---

## 七、开关矩阵

`config.yaml`：

```yaml
retrieval:
  backend: "bm25"        # bm25 | hybrid
  hybrid_enabled: true
  dense_dim: 128
  dense_alpha: 0.3

prompt:
  cot: false
  fewshot: {enabled: false, top: 2, min_score: 2.0, ...}
  self_consistency: {enabled: false, samples: 3, temperature: 0.7}
  react: {enabled: false, max_steps: 4, max_tool_calls: 8}
  plan: {enabled: false}

security:
  max_concurrent_ask: 8
  ask_timeout_sec: 300
```

默认全关。开工前必须用对应脚本复测：

| 改什么 | 用什么测 |
|---|---|
| 检索后端 / alpha | `python eval/retrieval_ab.py` |
| cot / fewshot | `python eval/prompt_ab.py --only cot,fewshot` |
| plan / react | 需 Doris 起来后跑 `eval/run.py` 的 L1/L2/L3 |

---

## 八、验证

新增自测（全离线，不联网、不调模型）：

| 脚本 | 项数 | 覆盖 |
|---|---|---|
| `selftest_vecindex.py` | 25 | 索引构造、编码维度、小语料收缩、融合、rerank、后端切换 |
| `selftest_prompt.py` | 41 | CoT 开关、few-shot 去泄漏/形态/阈值、指纹投票、自洽采样（打桩） |
| `selftest_react.py` | 33 | 4 个工具、参数解析、ReAct 循环、去重、回落、图接线 |
| `selftest_plan.py` | 38 | 计划校验、注入、与 CoT 互斥、澄清中断、state 声明 |
| `selftest_webapp_async.py` | 11 | 路由签名、信号量缓存、并发上限、超时返回 |

回归（既有）：cache 40 / dq 22 / gate 36 / guard_cte 6 / failcase 33，全部通过。

合计 **285 项通过，0 失败**。

`eval/report.md` 的 md5 未变（没覆盖全量报告）。

---

## 九、没做到的

- **端到端 L1/L2/L3 未复测**：Doris(9030) 与 webapp(8000) 当前都是 CLOSED。
  检索层与生成层的 A/B 用的是不依赖执行的判据（表集合一致、护栏通过），
  真实数值正确性要等服务起来跑 `eval/run.py`。
- **dense 不是神经 embedding**：是 LSA。面试时说清楚，别叫它 embedding 模型。
- **形态预判只有 68.8%**：够用来做过滤门槛，不够用来做决策。
- **ReAct 没有真实 A/B**：需要 Doris + 多轮调用成本，留待服务恢复。
- **没有 rerank 模型**：用的是规则多特征，不是 cross-encoder。实测它在 4 候选上
  几乎没有增益，换模型未必划算。
