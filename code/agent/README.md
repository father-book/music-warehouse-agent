# Data Agent · 问数智能体

把业务问题翻译成 Doris SQL，经 27 条护栏校验后执行，输出「结论 + 数字 + 出处 + 口径 + 复算 SQL」。

基于 **LangGraph 1.1.2** 编排，模型走 **DeepSeek**（OpenAI 兼容接口）。

---

## 一、目录结构（src 标准布局）

```
code/agent/
├── pyproject.toml          # 标准包声明（package-dir = src）
├── requirements.txt        # 运行依赖（离线安装见 _wheels/）
├── .env.example            # 环境变量模板；.env 已 gitignore
├── README.md
│
├── config/
│   ├── config.yaml         # 所有可调项：执行面、限制、模型、检索、链路开关
│   └── failcases.json      # 失败案例库（修复路径注入）
│
├── src/agent/              # 业务包（唯一可 pip install 的源码目录）
│   ├── __init__.py         # 仅做 _vendor 与 governance 路径注入
│   ├── graph.py            # LangGraph 十节点编排
│   ├── state.py            # 唯一状态类型 AgentState
│   ├── nodes/              # 11 个 node_*.py
│   ├── retrieval/          # 语义层、BM25/BGE 混合检索、时间、形态、可信度
│   ├── runtime/            # 网关、传输、护栏封装、执行面、ETL、记忆、缓存
│   └── web/                # 前端静态资源
│
├── apps/                   # 可执行入口
│   ├── _bootstrap.py       # 入口专用：注入 src/ 与 code/
│   ├── run.py              # 命令行问数
│   ├── webapp.py           # FastAPI 服务（/api/ask、/api/ask/resume）
│   └── run_redis.py        # 自带 Redis 启停
│
├── _vendor/                # 内置兜底依赖（jieba 等）
├── _wheels/                # 离线 wheel
└── venv/                   # 项目自带解释器（gitignored）
```

包导入统一用绝对路径，例如 `from agent.runtime import gateway`；入口脚本通过 `apps/_bootstrap.py` 把 `src/` 与 `code/` 放进 `sys.path`。

### PyCharm 打开方式

`File → Open` 选 `code/agent`，解释器指向 `code/agent/venv/Scripts/python.exe`（3.13.x）。运行配置已指向 `apps/run.py` 与 `apps/webapp.py`。

`.env` 放 `code/agent/.env`，形如：

```ini
LLM_API_KEY=sk-...
DORIS_RO_PASSWORD=...
```

> 换机器重建 venv：`python -m venv --system-site-packages venv` →
> `venv/Scripts/pip install --no-index --find-links=_wheels -r requirements.txt`
>
> `_wheels/` 有 17 个 wheel，覆盖 langgraph 依赖树里离线装不上的部分；`_vendor/jieba` 是精简中文分词词典，缺失时自动退化成二元切分。

---

## 二、三处「只此一处」

这不是代码风格，是结构性约束——让某些错误在类型上就不可能发生。

**1. 只有 `db.py` 能 `import pymysql`。** 别的模块想查数只能调 `run_sql()`，模型拿不到连接，也就不存在「它偷偷执行一条 DELETE」。

**2. 只有 `llm.py` 能发 LLM 请求。** 调用方拿不到 key；`gateway.py` 是唯一模型出口，统一做预算、限流、台账与 PII 脱敏。

**3. 护栏不在 Agent 里实现第二份。** `guardtool.check()` 调 `agent/guards/guard.py --json`，与 CI 里的护栏回归用例永远是同一套规则。

---

## 三、生成与修复是怎么走的

```
问题
  ↓
route        解析时间区间（裁剪后）／指标／维度／候选表；
             BM25 ∪ BGE 稠密向量混合召回 + 规则 rerank
  ↓
plan         可选 Planning；歧义时 interrupt 挂起（真 HITL）
  ↓
generate     ① stub：固定 SQL（只在 A 阶段用）
             ② 首轮：DeepSeek 生成，输出 JSON {sql, used_tables, reason}
             ③ 重试：先机械修复，再模型重写
  ↓
validate     27 条护栏 + 成本闸，返回 pass / warn / reject + 结构化 fix
  ↓
  ├─ pass/warn → execute → critique / narrate
  └─ reject    → 还有余量就回 generate，否则 refuse
```

图有 5 个条件分支、3 条有界回路：`max_attempts=3`、`exec_retries=2`、`shape_retries=1`、`recursion_limit=50`。

### 修复的两级

| 级别 | 触发条件 | 成本 | 覆盖 |
|---|---|---|---|
| **L1 机械修复** | 护栏 fix 带 `op=replace` / `add_condition` | 0 token，<10ms | R17 跨 catalog、R18 扇出 |
| **L2 模型重写** | L1 修不好，或 fix 是一句人话 | 一次调用，约 3 秒 | R9 SELECT *、R5 缺 LIMIT、语义错 |

`fixer.rewrite_alias()` 会把护栏 fix 里的逻辑表名换成 SQL 里的实际别名，避免 `Unknown column`。`_attempt_history_block()` 把前几轮被拦的 SQL 和规则编号一起送进修复 prompt——修复闭环缺的不是再试一次，是记忆。

---

## 四、语义层与检索

语义层在项目根 `agent/` 下：`tables.json`（42 表，含实时层）、`semantic/metrics.yaml`（59 指标 + 6 条口径机检规则）、`semantic/glossary.yaml`（80 术语）、`semantic/dimensions.yaml`（15 维）。摊平成 **187 条检索文档**，是唯一的口径事实源，也是 RAG 检索源。

三条关键设计：

1. **领域词典只注册 2~6 字短词**。整句中文名注册成 jieba 用户词会让「启动」「会话」从文档中消失，实测「有哪些用户启动了 App」召不到 `dwd_session`。
2. **软/硬加权分开**。维度命中与明细意图只作用于本来就有词面匹配的文档；精确点名表名才用 hard_boost。
3. **该不该 JOIN 由 `dimensions.yaml` 判定**，命中 `province` 才补维表，并把 `caution`（分省 DAU 求和 > 全站 DAU）送进 prompt。

`retrieval/vecindex.py` 建两路索引：BM25 倒排（物理名/指标码权重最高）+ 稠密向量（默认 `BGE-small-zh-v1.5` ONNX 神经 embedding，512 维 L2 归一化，本地 CPU；回退后端 TF-IDF+SVD）。两路各自归一化后按 `α=0.3` 融合，再规则 rerank（精确点名置顶 `hard_names`、中文名/字段覆盖、`not_for` 负向排除）。115 题检索 A/B：BM25 单路 R@4 28.7% → Hybrid(LSA) 47.8% → Hybrid(BGE) 49.6%，MRR 0.370。

**没有 Milvus/Qdrant**：187 条语料用内存向量矩阵暴力扫描（亚毫秒级），近似索引是负优化；结构化字段的 `grain` / `caveats` / `not_for` 切碎会丢约束。

---

## 五、时间、口径与可信度

- **双基准时间**：`today`（可固定，默认 2026-11-09）与 `data_since` / `data_until`（实测 10-05 ~ 11-08）。相对词相对 `today` 算；请求窗口超界裁剪并在答案写明，完全落在范围外直接拒答。`lag_days > 1` 时输出「⚠ 数据滞后 N 天」。
- **口径版本**：`semantic.caliber_digest()` 按影响口径的字段算内容指纹 `cal-xxxxxxxx`，历史答案与缓存按版本隔离。
- **四项结果自检**：量级（多跑一次上一窗口）、单行占优、形状、链路信号 → 高/中/低可信度，规则判、不调模型。
- **三层元路由**：`node_meta.detect_meta()` 在生成 SQL 前分流 help / explain / offscope；出现时间表达一律走问数链路。

---

## 六、常用命令

```bash
# 在 code/agent 下执行
python apps/run.py "2026-11-08 的 DAU 是多少" --trace
python apps/run.py "查 DAU" --json
python apps/run.py "x" --sql "SELECT * FROM dwd_session WHERE dt='2026-11-08' LIMIT 5"

# Web 服务（只绑定 127.0.0.1）
python apps/webapp.py --port 8000

# 从项目根一键部署 / 停止
.\start.ps1
.\stop.ps1

# 零外部依赖离线门禁（不需 Doris / PG / Redis / API key）
bash eval/ci.sh --offline

# 全量回归（项目根）：环境 → 关键自测 → 护栏 → 语义层 → 覆盖矩阵 → 128 题评测 → 门禁
bash eval/ci.sh
python eval/run.py --repeat 3 --json eval/last.json
python eval/caliber_impact.py --save     # 改口径前存语义层快照
python eval/caliber_impact.py --gate     # 改完看影响面
```

### 换机复现清单

| 依赖 | 准备方式 |
|---|---|
| Python 3.13 venv | `python -m venv --system-site-packages venv` → `venv/Scripts/pip install --no-index --find-links=_wheels -r requirements.txt` |
| BGE ONNX 模型（91MB） | 从 hf-mirror 下 `BAAI/bge-small-zh-v1.5` 的 ONNX 文件放进 `third_party/embedding_models/`；缺失时自动回退 TF-IDF+SVD（LSA），不影响跑通 |
| PostgreSQL 治理库 | 项目根执行 `.\setup.ps1`（复制本机 PG 或下载 EDB 便携版），再 `.\start.ps1` 起 PG + Redis + Web |
| Doris 只读查询面 | 配置 `config/config.yaml → execution.host/port` 与 `.env` 的 `DORIS_RO_PASSWORD`；无集群时只能跑离线门禁与 stub 管道，无法执行 SQL |
| 模型密钥 | `code/agent/.env` 写 `LLM_API_KEY`；模型不可达时走拒答与缓存命中降级，见 `tests/selftest_chaos_model_down.py` |

> 改了 `config/config.yaml`、`agent/semantic/*.yaml` 或 `promptlib.py` 后必须重启 `webapp.py`：Python 模块与语义层缓存在进程启动时加载，不会热更新。

---

## 七、前端

FastAPI + 原生单页，只绑定 127.0.0.1（能查生产数仓，不要暴露到局域网）。三段式界面：

- **左 · 答案**：数字卡片 / 结果表格、时间窗口与新鲜度、维度陷阱提示、带复制按钮的复算 SQL。
- **右 · Trace**：节点步骤树、时间解析摘要、命中维度与候选表、护栏 findings 徽章、SQL 演化逐版对照、机械修复动作。
- **顶栏**：执行面 `hive_catalog.music_dw`、数据截止日、27 条护栏、当前模型。

快捷问题里放了拒答 demo（「今天 DAU 多少」）和触发 R18 修复闭环的「11-08 各省份活跃用户数」。

---

## 八、已知限制

- **只走离线**。`lane.realtime.enabled = false`，最新分区 2026-11-08。问「今天」「最近一小时」会拒答并说明原因。
- **时间基准默认固定**。`fixed_today` 与 `lane.offline.data_until` 要一起改。
- **`data_since` / `data_until` 是硬边界**（实测 10-05 ~ 11-08）。
- **SQL 里没有 `dt` 条件的表会被 R6 拦**，`ads_user_retention` 用 `cohort_date` 分区，护栏已放行。
- **真 HITL 是进程内状态**：`MemorySaver` + `_PENDING`，服务重启后未完成挂起会丢失。
- **ETL 审批人与执行人同为 `data_engineer`**：已做到全量自动触发 + 不可变留痕，但未做双人职责分离。
- **关键自测在顶层 `tests/`**：与 `src/` 平级，保留混沌降级、ETL 全量审批、网关、密钥、审计五套核心断言；`bash eval/ci.sh --offline` 可零外部依赖跑完离线部分，其余历史用例在 `backup-before-enterprise-layout` 分支。

---

## 九、改这个项目前先看

| 想改什么 | 改哪儿 | 注意 |
|---|---|---|
| 换模型 | `config/config.yaml → generator` | `temperature` 必须为 0，保证可复现 |
| 加护栏规则 | `agent/guards/guard.py` | 改完跑 `agent/guards/test_cases.sh` |
| 改指标口径 | `agent/semantic/metrics.yaml` | 改完跑 `python agent/semantic/gen_tables.py` 与 `sem_check.py` |
| 改执行面 | `config/config.yaml → execution.init_sql` | 同时改护栏 `BAD_CATALOG` / `BAD_DB`，否则 R17 形同虚设 |
| 调 prompt | `src/agent/runtime/promptlib.py` 的 `RULES` | 每条铁律标了护栏编号 |
| 改路径 / 加入口 | `apps/_bootstrap.py`、`pyproject.toml` | 保持 `src/` 包导入，不退回到扁平导入 |
