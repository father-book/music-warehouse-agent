# 音乐业务数仓与可信问数 Agent

把自然语言业务问题翻译成 **Doris SQL**，经 27 条 AST 级护栏与 EXPLAIN 成本闸校验后执行，输出「结论 + 数字 + 出处 + 口径版本 + 可复核 SQL」。

一句话定位：**一个会拒绝、会复算、有权限边界的治理型 Text-to-SQL 问数系统**，不是"调个大模型写 SQL"的演示。

---

## 它解决什么问题

| 普通 Text-to-SQL 的硬伤 | 本项目的做法 |
|---|---|
| 模型写错 SQL 就给错数 | 生成 → 校验 → 带 `fix` 定向重写 → 结果形态复核；校验不过转拒答，不硬凑答案 |
| 数对了但口径错了没人知道 | 语义层作唯一事实源（42 表 / 59 指标 / 80 术语 / 15 维 / 6 条口径机检）；口径变更带版本号 |
| 一条 SQL 拖垮集群 / 越权看数 | EXPLAIN 成本闸 + 岗位×数据范围两维 RBAC（行级/列级编译期下推）+ 不可变审计 |
| AI 写表没人兜底 | ETL 生成物写表**全量自动触发人工审计**，令牌绑定 SQL 指纹与审批人，落不可变审批表后才执行 |

**自建 128 题评测集连续 3 轮 128/128，L1 / L2 / L3 全 100%，加权 100.0**（`eval/last.json` 可复核，期望值独立重算，不拿 Agent 自己输出自证）。

---

## 架构

![Data Agent 架构](docs/figures/agent-architecture.svg)

数仓底座（实时 Flink + 离线 Hive/Spark 双链路）：![数仓双链路架构](docs/figures/architecture-v10.svg)

```
问题 → route（时间窗 / 指标 / 混合检索）→ generate（SQL + 两级修复）
     → validate（27 护栏 + EXPLAIN 成本闸）→ execute（RBAC 下推 + 只读执行）
     → critique（答案形态）→ narrate（结论 + 出处 + 口径）
     侧路：meta 元问题 / refuse 安全拒答 / plan 歧义澄清（LangGraph interrupt）
```

LangGraph 十节点固定图 + 5 条件边 + 3 条有界回路（`max_attempts=3`、`exec_retries=2`、`shape_retries=1`、`recursion_limit=50`）。模型调用全项目只走 `gateway.chat` 一个出口，预算、限流、台账、进模型前 PII 脱敏与出网白名单都收在这里。

检索主链路：**BM25 ∪ BGE-small-zh-v1.5（ONNX 512 维，本地 CPU）→ α=0.3 融合 + 规则 rerank**。187 条语义层文档用内存归一化矩阵做余弦扫描，115 题检索 A/B 的 R@4 从 28.7% 提升到 49.6%，MRR 0.370；没有引入 Milvus/Qdrant（该语料规模下近似索引是负优化）。

---

## 界面

![答案与复算 SQL](docs/figures/ui-answer.png)

![Trace 与执行过程](docs/figures/ui-trace.png)

FastAPI + 原生单页，只绑定 `127.0.0.1`。左栏给数字卡片、口径与新鲜度、可复制的复算 SQL；Trace 栏给节点步骤树、护栏 findings、SQL 演化逐版对照。

---

## 快速开始

### 1. 零外部依赖离线演示（推荐先跑这一条）

```bash
bash eval/ci.sh --offline
```

不需要 Doris、PostgreSQL、Redis、API key，也不调用大模型，一条命令跑完：模型全挂混沌降级（39）、ETL 写表全量审批离线段（13）、密钥不落盘（50）、护栏回归（39/39）、语义层一致性（175）、覆盖矩阵（12/12）、答案层判据（34）。

治理库在线时（`.\setup.ps1` 已跑），`eval/ci.sh --quick` 额外跑通 5 套关键自测的全部 207 项断言：多出 ETL 审批的不可变留痕与接口验证（+15）、唯一模型出口与出网闸（49）、不可变审计与保留期（41）。

### 2. 完整问数（需要外部依赖）

| 依赖 | 用途 | 本项目是否自带 |
|---|---|---|
| PostgreSQL | 治理库（审计 / RBAC / 成本台账 / 审批留痕） | 二进制由 `setup.ps1` 准备，端口 55432 |
| Redis | 跨实例答案缓存 | 自带 `third_party/redis-win64`，由 `start.ps1` 起 |
| Doris | 只读查询面 `192.168.128.163:9030` | 外部集群，需可连通 |
| BGE ONNX 模型 | 中文神经 embedding（91MB） | gitignore，从 hf-mirror 下载，缺失时自动回退 LSA |
| `LLM_API_KEY` / `DORIS_RO_PASSWORD` | DeepSeek 与 Doris 只读账号 | 写入 `code/agent/.env`（已 gitignore） |

```bash
# Windows 一键：先 setup.ps1 准备 PG，再 start.ps1 起 PG + Redis + Web（:8000）
.\setup.ps1
.\start.ps1

# 命令行问数 / Web 服务（在项目根执行）
python code/agent/apps/run.py "2026-11-08 的 DAU 是多少" --trace
python code/agent/apps/webapp.py --port 8000

# 回归与评测
bash eval/ci.sh --quick                               # 零 LLM 快速门禁
python eval/run.py --repeat 3 --json eval/last.json   # 128 题 ×3 轮全量评测
.\stop.ps1
```

> Python 环境：项目自带 `code/agent/venv/`（3.13.x）；换机重建见 `code/agent/README.md`。

---

## 关键机制

- **护栏 27 条**：SQLGlot AST 静态检查；只读、多语句、越权、PII、注入均为不可重试的硬拒绝（R0 deny）。
- **成本闸**：EXPLAIN 判断"全分区扫描 + 表 ≥100 万行"直接拒，不重试。
- **口径机检**：记录一次真实事故——只算 `order_pay` 漏掉 `vip_subscribe`，收入低估 5.24 倍；四项静态检查全绿仍算错，最终固化为 AST 规则（见 `docs/52`）。
- **答案层断言**：66 题连答案文本一起校验，包括"拒答理由必须命中哪些关键词"。
- **长期偏好**：`user_memory` 只存用户显式说出口的口径偏好，不存历史答案数字；Top-3 召回按 `caliber_version` 隔离。
- **ETL 全量人工审计**：写表即挂起，令牌绑定「记录号 + SQL 指纹 + 审批人 + 当日」，不可变 `etl_approvals` 落库成功后才执行 Hive CTAS（见 `docs/65`）。

---

## 技术栈

`LangGraph` · `FastAPI` · `SQLGlot` · `jieba + BM25 + BGE(ONNX)` · `Pydantic` · `PyMySQL / psycopg` · `Redis` · `PostgreSQL` · `Doris` · `Hive on Spark` · `Flink` · `Kafka` · `HBase`

## 目录

```
code/agent/        src/agent 业务包 + apps 入口 + config 配置 + tests 关键离线自测
code/governance/   RBAC、审计、PII、密钥、成本台账（PostgreSQL）
agent/guards/      guard.py（27 条 AST 护栏，线上与 CI 共用同一份实现）
agent/semantic/    指标 / 维度 / 口径陷阱 YAML（生成 tables.json）
code/pipeline/     按 ODS/DWD/DWS/DIM/实时/质量/运维分层的数据加工脚本
sql/               DDL 与数据加工 SQL
eval/              128 题评测集 + 运行器 + 退化门禁 + 最新结果
docs/              文档导航（docs/00）、面试宝典（docs/57）、当前真值（docs/61）等
docs/figures/      架构图与界面截图
```

> 数据是**自造模拟音乐埋点**（曲目元数据来自 MusicBrainz，行为为模拟生成），不含真实用户隐私。指标结论均可在 `eval/` 复现。
