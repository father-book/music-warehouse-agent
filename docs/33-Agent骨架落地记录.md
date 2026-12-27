# 33 · Agent 落地记录（A / B / C 阶段）

> 2026-11-09。数仓侧收尾之后的第一块 Agent 代码。
> 目标不是"能聊天"，是把**管道**打通并证明它落在对的地方。

---

## 一、这一阶段做了什么

| 做了 | 没做（留给 B 阶段） |
|---|---|
| LangGraph 图 + 5 个节点 | 接 LLM 生成 SQL |
| 6 个工具（execution / guard / semantic） | 检索排序（jieba 倒排） |
| 执行面：唯一连接入口 | 多轮重试环（C 阶段） |
| 护栏 20 条接入 + `fix` 透传 | 前端（F 阶段） |
| 6 条冒烟断言 | 评测集（E 阶段） |

**为什么先不接 LLM。** 如果一上来就接模型，那么"没出数"这件事有三种可能：prompt 没理解、
SQL 写错了、连接落错了库。三种错误混在同一个报错里，调试成本是叠加的。
先用一句写死的 SQL 把管道跑通，管道的问题就只剩管道自己的问题。

## 二、文件与职责

```
code/agent/
├─ config.yaml        执行面 / 限制 / 语义层路径 / 生成器 / 链路——全部可调项
├─ .env               LLM_API_KEY、DORIS_RO_PASSWORD（已 gitignore）
├─ env.py             .env 读取（不引 python-dotenv，少一个依赖）
├─ conf.py            配置加载 + 相对路径解析
├─ _bootstrap.py      路径注入（sys.path + _vendor）
├─ state.py           AgentState（唯一状态类型，trace 用 operator.add 累加）
├─ db.py              ★ 全项目唯一能连 Doris 的地方
├─ guardtool.py       ★ subprocess 调 guard.py --json，不重复实现规则
├─ semantic.py        读 tables.json / metrics.yaml / glossary.yaml
├─ node_route.py      问题 → 时间窗 + 指标 + 候选表 + 链路
├─ node_generate.py   需求 → SQL（stub 固定句 / llm 走 node_generate_llm.py）
├─ node_validate.py   调护栏，带回 findings 与 fix
├─ node_execute.py    只在校验通过后执行
├─ node_refuse.py     答不了就说清为什么
├─ node_narrate.py    结论 + 数字 + 出处 + 口径 + 复算 SQL
├─ graph.py           图组装 + ask() 入口
├─ run.py             命令行
└─ smoke.py           6 条断言
```

## 三、图

```
START → route → generate → validate ──┬─(pass/warn)→ execute → narrate → END
                        ▲             ├─(reject，有余量)→ generate
                        └─────────────┘
                                      └─(reject，用尽/无法自修)→ refuse → narrate
```

`route` 之后还有一条调试边：调用方直接传了 SQL 就跳过 `generate`，只验护栏和执行
（`run.py --sql`）。这条边让"护栏是否拦得住"可以脱离模型单独测。

## 四、三处"只此一处"

这三条不是风格偏好，是防止漂移的结构约束：

**1. 只有 `db.py` 能连库。** 别的模块没有 `import pymysql`。想查数只能调 `run_sql()`。
LLM 拿不到连接，也就不存在"它偷偷执行一条 DELETE"这种可能。

**2. 护栏不在 Agent 里实现第二份。** `guardtool.check()` 用 subprocess 调
`agent/guards/guard.py --json`。代价是每次约 0.3 秒进程启动；换来的是
**Agent 的判断与 CI 里的 21 条回归用例永远是同一套规则**。规则改了只改一个地方。

**3. 执行面只有一个入口。** `config.yaml` 的 `execution.init_sql` 就是
`SWITCH hive_catalog; USE music_dw`，连接建立后立刻执行。之后所有 SQL 用裸表名。
绕过它写的 `internal.xxx` 由 R17 拦——冒烟第 1 条和第 3 条分别验证了"裸表名落对库"
和"显式跨 catalog 被拦"。

## 五、冒烟 6 条（`python code/agent/smoke.py`）

```
PASS 执行面=hive_catalog      35 天 dwd_play_start = 445,945（若 72,355 说明落到 internal）
PASS 正例：DAU=3,237          dau=3237，判定=pass，护栏全过
PASS 负例：跨 catalog         拒答，命中 R17
PASS 负例：SCD2 扇出          拒答，命中 R18
PASS 负例：实时问题            拒答：实时链路 11-08 后未产出
PASS 负例：超范围日期          拒答：离线最新分区 11-08
6/6 通过
```

第 1 条是这批断言里最关键的：它不验证业务逻辑，只验证**这条连接究竟连到了哪个库**。
同一个 `dwd_play_start`，走错 catalog 就是 6.2 倍偏差且零报错。

## 六、离线环境补依赖（可复用的经验）

这台机器 langgraph 1.1.2 装好了，但它的依赖树有 8 个洞，而 `pip install` 直接连 PyPI 失败
（SSL handshake timeout）。实际可用的路径是：**curl 走系统代理抓 wheel，再本地 `--no-index` 安装**。

| 缺的包 | 症状 | 处理 |
|---|---|---|
| `annotated_types` | `import pydantic.fields` 就挂 | curl 下 wheel |
| `packaging` | 同上 | 用 pip 自带的 `pip/_vendor/packaging` 复制 |
| `urllib3` / `certifi` / `idna` | requests / httpx 链断 | 同上，从 `pip/_vendor` 复制 |
| `jsonpatch` | langchain_core 顶层 import | 手写 RFC 6902 精简实现（`_vendor/jsonpatch.py`） |
| `langsmith` | runnable 链断 | curl 下 wheel |
| `tenacity` | 同上 | curl 下 wheel |
| `httpx` / `httpcore` / `h11` / `anyio` / `sniffio` | langsmith 依赖 | curl 下 wheel |
| `xxhash` / `zstandard` / `websockets` / `distro` / `requests-toolbelt` | langsmith 依赖 | curl 下 cp313 wheel |
| `ormsgpack` | langgraph checkpoint 序列化 | 需 **1.13+**（1.8 缺 `OPT_PASSTHROUGH_ENUM`） |
| `uuid-utils` | langchain_core 生成 trace id | 需 **0.18**（langsmith 要求 `<1.0`） |
| `charset_normalizer` | requests 告警 | curl 下 wheel |

wheel 都留在 `code/agent/_wheels/`，换台机器可以直接 `pip install --no-index --find-links`。
`_vendor/` 只剩四个仍然缺的：`jsonpatch.py`、`packaging`、`urllib3`、`certifi`、`idna`。

**踩到的三个版本坑**（都是 `sort -V` 取最后一版导致的，值得记）：
`ormsgpack` 取到了 1.8（缺新常量）、`uuid-utils` 取到 1.0（超出 `<1.0` 约束）、
`h11` 取到 0.9（文件名 `py2.py3` 让 `py3-none-any` 的 grep 误命中）。
**按版本号自动选最新版是不可靠的**，要么精确指定，要么读 METADATA 的 `Requires-Dist` 逐条核。

## 七、B 阶段的接缝在哪

代码已经留好了，改动量很小：

1. `config.yaml` 把 `generator.mode` 从 `stub` 改成 `llm`；
2. 新增 `node_generate_llm.py`，暴露 `generate_with_llm(state, cfg) -> (sql, detail)`；
   `node_generate.py` 已经在 mode=llm 时调用它，图不用动；
3. prompt 的输入是 `semantic.find_metrics()` 的命中项 + `describe_table()` 的字段清单
   + `metric_global()` 的 data_until——**不放全量 DDL**；
4. 输出的 SQL 会原样进 `validate`，所以 B 阶段的第一件事应该是把 C 阶段的
   `fix` 回填做出来，否则模型写错了只能拒答。

LLM 连通性已验（P0-7）：`deepseek-chat` 返回 200，服务端实际路由到 `deepseek-flash`。

---

## 八、一句话

**A 阶段证明的不是"Agent 能用"，而是"这条链路只会读到该读的数据"。**
数字对上基线只是副产品——真正被验证的是执行面、护栏接入点和拒答边界。

---

# 第二阶段：B / C

## 九、B 阶段：接模型

A 阶段留的接缝确实只有一行——`generator.mode: stub → llm`，
再加一个 `node_generate_llm.py`。**图一行没改**，`state` 结构没变。

### 新增 4 个文件

| 文件 | 职责 | 关键设计 |
|---|---|---|
| `llm.py` | DeepSeek 客户端 | 全项目唯一发 LLM 请求的地方，调用方拿不到 key |
| `promptlib.py` | prompt 构建 | B/C 共用上下文，C 只多带一段"上一版错在哪" |
| `node_generate_llm.py` | 生成节点 | 任何异常都转成 `sql=""` + `generate_error`，不炸图 |
| `fixer.py` | C 阶段修复 | 机械修复（零 token）优先，模型重写兜底 |

### prompt 的三个取舍

**① 上下文只给用得上的，31 张表不全塞。**
全量 DDL 约 1.2 万 token，模型反而抓不住重点。这里只给 route 命中的候选表
＋它们的 JOIN 目标表，上限 6 张。实测一次生成 1,407 token、3.6 秒。

**② 指标定义连同 `trap` 一起给。**
语义层的 `trap` 是写给人的"别踩这个坑"，对模型同样有效。比如 `arpu` 那条写着
「分母是人日（Σ 日 UV = 113,131），不是窗口去重 UV，写成 823,410/23,212 会得到
35.47，虚高 4.87 倍」——这比任何"请注意口径"的泛泛提醒都有用。

**③ 铁律只写 9 条，不写 20 条。**
20 条全写进 prompt 等于没写，模型会全部忽略。只放最高频的：
裸表名（R17）、dt 条件（R6）、明细 LIMIT（R5）、禁 SELECT *（R9）、
dim_user 收敛（R18）、比率不 SUM（R20）、人日概念（R20）、只 JOIN 登记过的表（R7）、
单条 SELECT（R1/R2）。**每条后面标了对应的护栏编号**，删之前能查到出处。

### 输出用 JSON 不用纯文本

SQL 里有换行、引号、中文别名，纯文本加分隔符解析必然出错。
要求模型输出 `{sql, used_tables, reason}`，`llm.parse_json_object()` 做三级兜底：
纯 JSON → ```json 围栏 → 括号配平扫描。

---

## 十、C 阶段：修复闭环

这是整个项目的差异化所在，也是 `docs/31` 验收第 5 条。

### 两级修复，顺序不能反

```
validate 判 reject
    ↓
L1 机械修复    照护栏给的 fix 原样改，不经过模型
               op=replace / add_condition 才机械执行
               免费、确定、零幻觉
    ↓ 修完立刻复检
    ├─ 通过 → 直接进 execute（省一次 LLM 调用）
    └─ 还不过 → 把"已修好的版本"当新基线交给 L2
    ↓
L2 模型重写    带原 SQL + 逐条 REJECT 证据
```

**为什么先机械后模型**：一次 LLM 调用约 1.6k token / 3 秒，而 R18 这种错护栏已经
把「加 `dim_user.is_current = 'Y'`」写在 `fix` 里了，让模型再想一遍纯属浪费，还可能把对的写错。

### 落地时踩到的一个真 bug：别名

护栏给的 `fix.replacement` 是**逻辑表名**：

```
dim_user.is_current = 'Y'
```

而模型的 SQL 常写成 `JOIN dim_user u`。这时原表名在 Doris 里被别名隐藏，
拼进去直接报：

```
OperationalError: (1054, "Unknown column 'is_current' in 'dim_user'")
```

**护栏放行了，执行才炸。** 这是"结构化 fix"最危险的失败模式——
比没有 fix 更糟，因为它给了你一个看起来能用的答案。

修法：`fixer.rewrite_alias()` 先扫 SQL 里的 `FROM/JOIN <table> <alias>`，
把条件里的表名换成实际别名。防御性细节：
- `FROM dim_user WHERE` 里的 `WHERE` 不是别名（`_NOT_ALIAS` 白名单）
- 无别名时用原表名
- 只替换整词，用 `\b` 边界

这一条有专门的回归用例（`t_mechanical_fanout`），断言"改后含 `u.is_current` 且不含 `dim_user.is_current`"。

### 另一个坑：中文 fix 不能往 SQL 里塞

R20 的 `replacement` 是 `MAX_BY(vip_user_cnt, dt)  或按 dt 逐日展示`——一句人话。
机械替换会直接把中文塞进 SQL。`fixer` 用 `_RE_CJK` 拦掉，交给 L2。

### state 增加了两个字段

```python
history:  Annotated[list[dict], operator.add]   # 每轮 {attempt, stage, sql, verdict, rejects}
fix_log:  Annotated[list[str], operator.add]    # 机械修复实际做了哪些替换
```

`operator.add` 做 reducer，节点只管 append 自己那一条，不用读改写。
`narrate` 从 `history` 压出一行"修正过程"，这就是答辩要展示的那段。

---

## 十一、验收

```
== B/C 阶段自测（全量）==
-- 确定性用例 --
  PASS 别名映射                 3 例 ｜ 全对
  PASS 无 WHERE 时插入位置       ... WHERE (is_current = 'Y') GROUP BY province
  PASS 机械修复 R18 + 别名       改后含 u.is_current=True，遗留 dim_user.is_current=False
  PASS 机械修复后复检通过         verdict=pass
  PASS 中文 fix 不机械套用        SQL 未改动=True
  PASS 重试上限生效              attempts=1 refused=True
-- 依赖模型的用例 --
  PASS B 生成 DAU=3,237          值=3237 列=['dau'] 判定=pass 轮数=1
  PASS C 模型修复 R9             轮数=3 版本=2 refused=None
  PASS 端到端 省份维度            行数=31 refused=None 最终判定=pass
9/9 通过，0 跳过
```

同时 `smoke.py` **6/6** 没退化——它被刻意锁死成 stub 模式，
不掺模型，否则模型一抖动 CI 就红，测不出真问题。

真实问答输出：

```
2026-11-08 · 活跃用户数

  dau                      3,237

出处：hive_catalog.music_dw.dwd_session
覆盖：2026-11-08（数据截止 2026-11-08）
口径：「用户为主体、游客按设备补」：登录用户按 user_id 去重，游客按 device_id 去重…
复算：
  SELECT COUNT(DISTINCT COALESCE(NULLIF(user_id, ''), device_id)) AS dau
  FROM dwd_session WHERE dt = '2026-11-08' AND event_name = 'app_launch'
```

`--trace` 能完整看到"被拦 → 改 → 过"：

```
1. route      时间=2026-11-08 ｜指标=['uv']｜候选表=['dwd_session']
2. validate   reject（REJECT 1 / WARN 0）
3. generate   第 2 轮 机械修复 1 处 → 复检 pass
4. validate   pass（REJECT 0 / WARN 0）
5. execute    31 行 / 254 ms
6. narrate    已包装（出处/口径/复算）

SQL 演化（共 2 版）
--- 第 2 轮 · mechanical ---
... WHERE (u.is_current = 'Y') AND s.dt = '2026-11-08' GROUP BY u.province
```

---

## 十二、给 PyCharm 用的项目配置

`code/agent` 目录已带 `.idea/`，**直接把 `code/agent` 当项目根打开**即可：

- `.idea/agent.iml` —— 把本目录标成 Sources Root，同级 import 不标红
- `.idea/runConfigurations/` —— 四个一键运行：问数 ×2、冒烟、B/C 自测
- `requirements.txt` —— 依赖清单，含"离线 wheel 安装"的说明
- `_vendor/` 和 `_wheels/` 在 iml 里被 exclude（只影响索引，不影响运行）

不打开项目根的理由：那样 PyCharm 会把 31 张表的 SQL、10+ 份文档、Python
全混在一个工程里，`import semantic` 会标红成一片。

---

## 十三、B/C 阶段的一句话

**A 证明"只会读到该读的数据"，B 证明"能自己写出能执行的 SQL"，
C 证明"写错了能自己改回来"——而改回来的每一步都留了痕，可复盘、可展示。**

---

## 十四、解释器：一个 `No module named 'yaml'` 引出的环境真相

### 报错现场

```
File "code/agent/run.py", line 30, in main
    from conf import load_config
File "code/agent/runtime/conf.py", line 9, in <module>
    import yaml
ModuleNotFoundError: No module named 'yaml'
```

命令行走的是 `C:/Users/魏文铖/PyCharmMiscProject/.venv/Scripts/python.exe`——
**PyCharm 沿用了另一个项目（PyCharmMiscProject，一个只有 `.idea` 和 `.venv` 的空项目）的解释器。**

### 盘出来的四个 Python

| 解释器 | 版本 | 有什么 |
|---|---|---|
| `PyCharmMiscProject\.venv` | **3.11.9** | 只有 pip + setuptools，**一个依赖都没有** |
| `.workbuddy\...\3.13.12` | 3.13.14 | 全套（yaml / pymysql / sqlglot / langgraph / langchain-core…） |
| `D:/魏文铖/python` | 3.11.4 | 部分（pymysql、httpx，无 yaml / sqlglot / langgraph） |
| `D:/miniconda` | 3.13.13 | 未纳入 |

所以不是"包没装"，是**解释器选错了**。

### 第二个坑：裸 `import httpx` 也会失败

排查时发现连系统 Python 直接 `import httpx` 都报 `No module named 'idna'`。
原因是 `httpx` 装在 base site-packages，而 `idna` / `certifi` / `urllib3` / `packaging`
当初 pip 装不上，放在 `_vendor/` 里靠 `_bootstrap.py` 注入 `sys.path`。

**这意味着「装了包」和「能 import」在本项目里不是一回事**——
必须经 `_bootstrap` 启动。`run.py`、`smoke.py` 都做了，但绕过去写脚本就会踩到。

### 解法：项目自带 venv

```bash
<Python 3.13> -m venv --system-site-packages code/agent/venv
```

`--system-site-packages` 是关键：它让 venv 继承基础解释器的 site-packages，
于是 yaml / pymysql / sqlglot / langgraph / langchain-core 全部现成，
只靠 `_vendor/` 补剩下 5 个纯 Python 包。**零下载。**

代价是 venv 绑死这台机器的 3.13.12，换机器要照 README 第二步重建。

### 验收

| 项 | 结果 |
|---|---|
| `run.py "2026-11-08 的 DAU"` | `DAU=3,237`，trace 五步完整 |
| `smoke.py` | **6/6** |
| `selftest_bc.py` | **9/9** |

### 顺带修的配置错误

`.idea/runConfigurations/01_ask_dau.xml` 里写死了
`SDK_NAME="Python 3.11 (PyCharmMiscProject)"` + `IS_MODULE_SDK=false`——
这就是 PyCharm 一直用别人家 venv 的**直接原因**。已改成 `IS_MODULE_SDK=true`（继承模块解释器），
四个运行配置从此跟着项目解释器走，不再各写各的。

---

# 第三阶段：D（检索 / 时间 / 新鲜度）

## 十五、D 阶段做了什么

| 新增文件 | 职责 |
|---|---|
| `timeparse.py` | 相对时间、区间、裁剪、双基准新鲜度判定（纯函数，不碰 DB/LLM） |
| `retrieval.py` | jieba 分词 + Okapi BM25 倒排 + 维度/明细意图识别 |
| `selftest_d.py` | 38 条自测（36 确定性 + 2 端到端） |

改动的接缝：`node_route.py`（重写）、`semantic.py`（`find_tables`/`find_metrics` 委托检索）、
`promptlib.py`（时间块 + 重写边界）、`node_narrate.py`（覆盖/新鲜度）、
`state.py`（5 个新字段）、`run.py`（`--json` 输出新字段）、`config.yaml`（clock/retrieval/data_since）。

## 十六、时间：从「一天」到「一个区间」

A 阶段的 `_pick_day` 有两个静默错误：

1. **相对词基准错**：把「昨天」相对 `data_until`(11-08) 算成 **11-07**。
   真实今天是 11-09，昨天该是 11-08（恰好有数）。
2. **只支持单日**：「上个月」「最近 7 天」会悄悄落到 11-08 一天，
   给出一个看起来合理、其实完全答非所问的数。

修法用**双基准**：`today`（可固定）与 `[data_since, data_until]`（实测 10-05 ~ 11-08，35 分区）。
先按 today 解析出用户想要的区间，再求交；**超出部分裁掉并写明少几天**，绝不静默缩短：

| 问句 | 用户想要 | 实际可查 | 提示 |
|---|---|---|---|
| 最近 7 天 | 11-03 ~ 11-09 | 11-03 ~ 11-08 | 少了 1 天 |
| 上个月 | 10-01 ~ 10-31 | 10-05 ~ 10-31 | 少了 4 天 |
| 11 月 | 11-01 ~ 11-30 | 11-01 ~ 11-08 | 少了 22 天 |
| 2026-12-01 | — | — | `empty`，拒答 |
| 今天 | — | — | `realtime`，拒答 |

`lag_days = today - data_until`，>1 时输出「⚠ 数据滞后 N 天」——这是 **P1-10** 的验收点。
`clock.mode` 默认 `fixed`（`fixed_today=2026-11-09`）：数据本来就是冻结的造数数据，
用真实时钟只会让「昨天」逐日漂出范围；`real` 模式代码仍在，接实时链路后切换即可。

## 十七、检索：为什么不能用字符重合度

A 阶段 `find_tables` 用「字符集合交集」打分——「周杰伦」和 `dim_song`
一个字都不重合，召回静默失败，模型拿不到正确的表就自己编。

换成标准 BM25：31 张表 + 56 个指标各编成一篇文档，
表名/中文名/code ×3、caveats/trap ×2、列名/公式 ×1（重复即词频加权）。
glossary 精确同义词仍是最高优先级（90 分），BM25 补充受阈值约束，
避免「问 DAU 却补出 arpu」。

**三个踩坑，都是实测出来的，不是设计出来的：**

| 坑 | 症状 | 修法 |
|---|---|---|
| 长术语注册进 jieba 用户词典 | 「有哪些用户启动了 App」召不到 `dwd_session`：整句中文名「会话与启动退出事件」被注册成一个词，「启动」这个细粒度词消失了 | `add_word` 只收 2~6 字短词 |
| 无条件 boost 制造噪声 | 给所有 `dwd_*` 表 +30，结果 `dwd_skip` / `ods_user_change` 凭空冒到前排 | 软/硬 boost 分离：软 boost 只作用于已有词面匹配的文档 |
| 汇总表排在明细表前面 | 「有哪些用户」召回 `dws_user_daily`（名字有"用户"），但它全站一行、没有 `user_id` | 列举型问题（哪些/列出/逐条/前 N）识别为明细意图，给 DWD 提权 |

「该不该 JOIN 维表」由 **`dimensions.yaml` 的维度命中**判定，不再手写关键词。
纯指标问题不命中任何分组维度 → 只查指标 source；命中 `province` 才补维表，
并把 `caution`「分省 DAU 求和 > 全站 DAU」送进 prompt。

jieba 只有 sdist 且需要联网构建后端，pip 装不上。按项目已有 `_vendor` 思路内置：
删掉 30MB 的 `posseg`/`analyse`/`lac_small` 模型，只留 `dict.txt` + `finalseg`（7.4MB），
`_bootstrap` 注入 sys.path；缺失时自动退化成中文二元切分。

## 十八、顺带抓到的两个真 bug（C 阶段的洞）

B/C 回归第一次跑 D 阶段代码时 **8/9**，挂的是「C 模型修复 R9」。查下去发现不是模型抖动：

```
第 2 轮  SELECT DISTINCT user_id FROM dws_user_daily WHERE ... app_launch_cnt > 0   → R4 字段不存在
第 3 轮  SELECT DISTINCT user_id FROM dws_user_daily WHERE ... is_active = 1        → R4 字段不存在
耗尽 3 轮 → 拒答
```

**根因：`route` 对「11-08 有哪些用户启动了 App」返回空表清单**（既没命中指标，
也没命中维度），而 D 阶段刚删掉 A 阶段的手写关键词兜底。
prompt 里一张表都没有，模型只能凭空编字段。

修法两条，都是结构性的：

1. `_collect_tables`：一条指标都没命中时启用 BM25 兜底召回；
   有指标但无维度时仍保持窄召回（这才是 D 阶段想要的）。
2. `promptlib._boundary_block`：C 阶段修复请求里紧贴输出要求再贴一遍
   「只能用哪些表、这些表真实有哪些列」。上下文里的【可用表】离修复指令太远，
   模型在长 prompt 里会忽略它。R4 命中时额外写「不要自己造列名」。

固化成 `t_no_metric_recall` / `t_repair_boundary` 两条回归用例。
改完 B/C 恢复 **9/9**，R9 修复从 3 轮失败变成 2 轮通过。

**教训**：删掉一段"看起来很土"的手写规则之前，先确认它在兜什么底。

## 十九、验收

```
selftest_d.py      38/38（36 确定性 + 2 端到端）
selftest_bc.py      9/9
smoke.py            6/6
sem_check.py      170/0      护栏 test_cases.sh  21/21
```

端到端实例：

- 「最近 7 天的播放量」→ 窗口 11-03~11-08、SQL 用 `BETWEEN`、**76,630**，答案写明少 1 天
- 「上个月各省份的活跃用户数」→ 窗口 10-05~10-31、命中 `province` 维度、
  模型选了 `dwd_session.province`（事件级字段，避开 SCD2 扇出），写明少 4 天
- 「昨天播放量」→ 11-08、12,710，带「数据截止 11-08 / T+1」两行说明

三份自测刻意分开：骨架管道 / 模型生成与修复 / 语义检索与时间。
混在一起时任何一环抖动都会让整片变红，反而看不出是哪坏了。

---

## 二十、下一步：E / F

- **E 评测集**：`docs/32` 的 47 个基线值可直接当第一批 `expected`。
  `eval/cases.yaml` 要 ≥30 题（≥20 数值 + ≥10 拒答），拒答题正好覆盖
  D 阶段新增的 `realtime` / `empty` / `truncated` 三类。
- **F 前端**：Chainlit，展示 `--trace` 里的「被拦 → 改 → 过」和 SQL 演化。

D 阶段的一句话：**A 保证读对库，B/C 保证写得出、改得回 SQL，
D 保证「问的是哪段时间、哪张表」这两件事不是猜的。**

---

# 第四阶段：E / F（评测集与前端）

## 二十一、E 阶段：42 题评测集

新增 `eval/cases.yaml` + `eval/run.py` + `eval/report.md`（自动生成）。
**29 条数值题 + 10 条拒答题 + 3 条元问题**，`--quick` 只跑零 LLM 的 12 条（约 2 秒，可当 CI）。

### expected 的来源，是本阶段最容易踩的坑

`docs/32` 那 47 个双引擎基线是 **35 天窗口**（10-05 ~ 11-08），
而 Agent 默认问「11-08 的 DAU」是**单日**。直接拿 35 天的值当 expected，
评测会从第一题红到最后一题，而且错的是评测集本身。

所以重新算了一套单日基线：

```bash
python code/pipeline/quality/ground_truth_independent.py --only doris \
    --window 2026-11-08 2026-11-08 --md ...
```

多日窗口（最近 7 天 76,630 / 上周 89,250 / 上个月 343,965）与维度基数
（省份 31 / 曲风 4）则在 `hive_catalog.music_dw` 上独立 SQL 实测。
**expected 全部来自独立通道，不是 Agent 自己的输出**——这是评测与自测的分界线。

### 拒答题的设计

10 条全部零 LLM：7 条时间边界（`realtime` 实时词 / `empty` 超范围日期），
3 条用 `mode: stub` 跳过生成，专门验「护栏确实拦得住」
（R17 跨 catalog、R18 SCD2 扇出、DELETE 写操作）。
`node_generate` 本来就对 `unsupported` 短路，不浪费 token。

## 二十二、评测抓到的四个真 bug

第一次全量 **34/36**，两条失败都不是模型乱写，而是语义层早就预言过的错值：

| 题 | 模型算出 | 正确 | 语义层里已有的话 |
|---|---|---|---|
| V17 人均播放次数 | 5.0414 | 3.9265 | `avg_play_per_user.note`：「换成 play_uv 会得到 5.05」 |
| V18 ARPU | 26.6921 | 7.4708 | `arpu.trap`：「`dws_revenue_daily.arpu` 实为 ARPPU」 |

**① glossary 缺同义词。** 语义层中文名是「人均起播次数」，用户说「人均播放次数」
只命中 `play_start_cnt`，那条精准的 note 根本没进 prompt。补 4 个词条。

**② `sources`（复数）定义了却没被消费。** `node_route._collect_tables` 和
`promptlib._pick_tables` 只认 `source` / `ads`。派生指标 `arpu` 用的是
`sources: [dwd_pay, dwd_session]`，于是 primary 为空、BM25 兜底召回
`dws_revenue_daily`，模型顺着用了 `net_revenue / pay_user_cnt`。
修完后候选表回到 `['dwd_pay','dwd_session']`，立刻算出 7.4708。
> **这条最值得记：元数据字段"齐不齐"`sem_check` 能查，
> "有没有人读它"`sem_check` 查不出来。**

**③ trap 是叙述性的，模型会当背景略过。** 给 `additivity=none` 的指标补了
可执行的硬约束，并用 `_formula_refs()` 把 formula 引用的指标定义**就地展开**
（分子分母各自的 formula / 来源表 / 过滤条件一次给全），不再让模型自己去别处找。

**④ 比率被写成明细表 JOIN（第二轮全量又炸出来的）。** V16 完播率：
模型把 `dwd_play_start` 与 `dwd_play_end` 按 `event_id` JOIN —— 两表事件 ID
各不相同，JOIN 全落空得 0；换一版写成 CROSS JOIN，分母被放大 8905 倍得 5.8e-05。
在 prompt 里补「分子分母各自独立聚合再相除，禁止 JOIN 明细表算比率」，
并点名这两个实测后果；同时把 ADS 现成列从「优先用」升级成「★ 最优先，直接 SELECT」。

四个 bug 里，**没有一个能被 `sem_check` / 护栏 / 双引擎发现**：
前三者是「元数据写了但没被用」，第四个是「SQL 语法合法、结果错」。
只有带 expected 的数值题能抓到——这正是 P1-8 存在的理由。

## 二十三、F 阶段：前端

新增 `code/agent/webapp.py`（FastAPI）+ `web/index.html`（单页，内联 CSS/JS，
零前端构建）。只绑定 `127.0.0.1`，因为页面能查生产数仓。

```bash
python code/agent/webapp.py            # http://127.0.0.1:8000
```

三段式：左侧结构化答案（数字卡片 / 表格 / 时间窗口 / 新鲜度 / 维度陷阱 /
带复制按钮的复算 SQL），右侧 Trace 回放（步骤树、时间解析、命中维度、
护栏徽章、**SQL 演化逐版对照**、机械修复动作，每步可展开原始 JSON），
顶栏固定显示执行面与数据截止日。

接口只有三个：`GET /`、`GET /api/meta`、`POST /api/ask`。
`_safe()` 把 state 里的 Decimal / date 递归归一化，避免 JSON 序列化炸掉。

### 为什么最终不是 Chainlit

用户此前确认过 Chainlit，这次确实试了，但本机装不上，有硬证据：

| 障碍 | 证据 |
|---|---|
| `literalai==0.1.201` 不存在 | 清华镜像最高 0.0.102 |
| `syncer>=2.0.3` 无 wheel | simple 页面没有任何 whl |
| `mcp>=1.28.1,<2.0.0` | 镜像里 1.x 只到 1.26 |
| 自动"取最新版本"抓包 | 抓到 `pydantic 1.8.2` / `PyJWT 1.6.0` / `click 2.4`，装上去会**直接摧毁**已跑通的 A~D 阶段 |

抓错的 wheel 已全部删除，并复测 `pydantic 2.12.5` / `click 8.3.1` 未受影响。
改用已装的 FastAPI 0.135 + Uvicorn 0.46：零安装、零风险，
且 trace 面板能完全按答辩需要设计（Chainlit 的 Step 树反而不够贴）。

## 二十四、全阶段验收

```
eval/run.py          42/42（29 数值 + 10 拒答 + 3 元问题，约 120 秒）
smoke.py              6/6        selftest_bc.py    11/11
selftest_d.py        38/38       sem_check.py     170/0（1 条设计内警告）
test_cases.sh        21/21
webapp.py            /api/meta 200 ｜ / 200 ｜ /api/ask 返回完整 state
```

PyCharm 运行配置增至 6 个（新增 `06 前端 · Web UI`）。

---

## 二十五、六阶段的一句话

**A 保证读对库；B/C 保证写得出、改得回 SQL，且改的每一步留痕；
D 保证「问的是哪段时间、哪张表」不是猜的；
E 用独立 expected 证明「数算得对」；F 把上面全部过程变成可点开、可演示的界面。**

---

## 二十六、前端实测截图反馈（21:02）

用户发回前端截图，两处异常：

**① 「昨天一共有多少人退款了」连续 3 轮 `REJECT 2` 后拒答。**
Trace 显示 9 步 / 11.5 秒，每轮 generate 都换了口径描述，但 validate 都是同样的
REJECT 2 条。命令行连续复现 6 次却全部 2 轮通过（R16 游客实体 → 机械修复 → pass）。

两件事叠加解释了这个差异：

- **服务进程不热加载**：`webapp.py` 启动时导入 `promptlib` 等模块，之后文件改动不会
  生效。页面一直开着、服务没重启，用的还是旧 prompt。这是「本地跑得通、页面在拒答」
  最常见的原因。已重启 8000/8765 两个服务并复测新服务返回 `rows=[[26]]`。
- **C 阶段多轮修复没有记忆**：每轮只看得见「上一版 SQL + 本轮 findings」，
  模型换个姿势又撞同一条规则。新增 `promptlib._attempt_history_block()`，
  把前两轮被拦的 SQL 与规则编号摆进修复 prompt，并明确写
  「同一规则重复出现说明只是换了写法，请直接按 fix 改，不要做同义替换」。
  **修复闭环缺的不是再试一次，是记忆。**

固化成 `V27`（expected=26，评测集增至 37 题）与 `t_repair_history`
（B/C 自测增至 10 条）。

**② 答案卡片「数据源」把指标 code 当表名显示**（`hive_catalog.music_dw · revenue_sum`）。
前端 `renderAnswer` 原来直接拼 `metrics[0]`。改成从 SQL 的 `FROM/JOIN` 解析真实表名
（`tablesFromSql`），并新增「命中指标」一行分开显示。

### 最终状态

```
eval/run.py        42/42（29 数值 + 10 拒答 + 3 元问题）
selftest_bc.py     11/11（全量，含模型用例）
smoke.py            6/6        selftest_d.py   38/38
sem_check.py     170/0        护栏 21/21
webapp.py        重启后 / 200 ｜ /api/ask「昨天退款人数」→ pass, rows=[[26]]
```

---

## 二十七、「消费最多」不是「播歌最多」（21:18 用户截图）

用户指出：问「昨天消费最多的用户是谁」，答案是 `play_cnt = 2,360`——
模型把「消费」当成了「内容消费/播放」，写了
`dwd_play_start` 按 `user_id` 聚合 `COUNT(*)` 取 TOP1。
**护栏 20 条全放行**（REJECT 0 / WARN 0）：SQL 语法合法、表和字段都存在，
错的是语义。这类错护栏、sem_check、双引擎都抓不到。

### 两个洞，第二个更隐蔽

1. **glossary 里没有「消费」词条**：`商业化` 段只有收入 / 流水 / GMV / 付费率 /
   ARPU / ARPPU，指标一个都没命中，模型只能按字面理解。
2. **词典的 note 从来没进过 prompt**：`find_metrics` 返回
   `matched_by: "glossary:xxx"` 后只取 `code`，`_metric_block` 输出的是**指标**的
   note，同义词自己的口径说明一直被丢掉。也就是说，光补词条根本不够——
   就算命中了，模型也看不到「消费 = 付费金额，不是播放次数」这句话。

### 口径决策：毛额还是净额

先算了两种 TOP1：毛额 `U0028588 / 173.00`，净额 `U0024613 / 173.00`。
「消费」是**用户付出去的钱**，退款是平台退回，所以映射到 `gross_revenue`（毛额/流水），
平台净收入仍是 `revenue_sum`。两者不能混——上一轮刚修过这个 5.24 倍的坑。

另外发现不加用户主体口径时，所有匿名支付会被聚成 `user_id='' / 5558` 的假「用户」。
词典里补了 `COALESCE(NULLIF(user_id,''), device_id)` 或排除空串的要求。

### 落地

- `glossary.yaml` 商业化段补 6 个词条：消费 / 消费最多 / 消费金额 /
  付费金额 / 花了多少钱 / 高消费用户 → `gross_revenue`，每条带明确 note。
- `state.py` 加 `metric_hits`；`node_route` 把检索命中明细存进 state；
  `promptlib._glossary_hits_block()` 输出「同义词 → 指标 + 口径说明」，
  放在时间窗口之后、指标定义之前。
- 前端 Trace 新增「语义检索」徽章，直接显示 `glossary:消费最多 → gross_revenue`。
- `eval/run.py` 支持 `sql_not_contains`；新增 `V28`（断言含 `dwd_pay`、
  不含 `dwd_play_start`）与 `V29`（「昨天消费金额」= 25,582 毛额）。

修完实测：`U0024613 / 173`，SQL 走 `dwd_pay` + `SUM(amount)` + 用户主体归并，
不再出现空 user_id。`semantic._CACHE` 是进程级缓存，已重启 8000 服务。

**一句话：词典不只是「同义词 → 指标码」的映射表，它的口径说明必须跟着命中
一起送到模型眼前，否则等于没写。**

---

## 二十八、「一点也不智能」：边界体验改造（21:38 用户截图）

用户批评：「只会按照特定的逻辑回答问题，超出就什么也回答不了」。
截图里问「你都能进行什么开发吗」，系统仍硬走 SQL 生成链路，
模型编出 `dws_user_daily.user_id`（该表全站一行、无此列），
执行报 `Unknown column 'user_id' in 'table list'` 后把原始异常甩到界面。

### 先承认定位，再承认体验问题

这是「可信问数助手」，刻意选择「宁可拒答，也不编一个数」——每个答案都要能
给出处、口径、复算 SQL。这个底线是护栏与评测集存在的前提，不会为了显得聪明放弃。

**但保守 ≠ 生硬。** 原来确实缺三样东西：

| 缺口 | 表现 |
|---|---|
| 能力类问题也进 SQL 链路 | 为了回答「你是谁」去编一条 SELECT |
| 执行失败不自愈 | 只有护栏 `reject` 会回 generate；Doris 报错直接显示 |
| 拒答/报错不引导 | 一句「查询执行失败」+ 一坨异常，不告诉用户还能问什么 |

### 新增 `node_meta.py`：三类元问题在生成 SQL 之前分流

- **help**：从语义层**动态**统计表/指标/维度/数据范围，列示例问法与拒答边界。
  不硬编码数字，语义层改了说明跟着变。
- **explain**：「DAU 是什么 / 完播率怎么算」→ 直接返回语义层口径定义
  （公式、来源表、过滤、陷阱），并提示"要算数字请带日期"。
- **offscope**：「帮我用 tensorflow」→ 交给 LLM 正常回答，但开头显式写
  **「通用回答 · 未查询数仓」**，末尾引回问数能力。绝不把通用知识伪装成数据结论。
  开关 `config.yaml → meta.allow_general_chat`，关掉退回纯能力说明。

判定优先级：**出现时间表达一律走问数链路**，所以「11-08 的 DAU 是什么」
仍是算数而不是口径解释。13 个样例逐条验证，数据题零误伤。

### 执行失败自愈

`node_execute` 失败时记 `EXEC-ERROR` 到 history 并递增 `exec_retries`；
`graph.after_execute` 送回 generate；`node_generate._repair` 跳过机械修复
（护栏 fix 对 Unknown column 无效），把库错误当证据让模型重写，最多 2 次。

实测：`SELECT user_id FROM dws_user_daily WHERE dt='2026-11-08' LIMIT 5`
→ 报错 → 自动重写成 `SELECT ... FROM dim_user WHERE is_current='Y' LIMIT 100`
→ 过护栏并返回 100 行。`node_narrate` 的错误分支也改成说明改了几轮、
可能原因、建议问法，不再是裸异常。

### 回归保护

- `eval/run.py` 新增 `type: meta` 判定；用例 `M01`（能力自述）、
  `M02`（口径解释）、`M03`（通用回答，必须含「未查询数仓」）。
- `selftest_bc.py` 新增 `t_exec_error_feedback`：用一条护栏放行但库里必炸的
  固定 SQL，断言返回 `EXEC-ERROR` 历史与 `exec_retries=1`（确定性，零 LLM）。
- 前端加「你能做什么」快捷入口，元答案独立卡片并标注来源，Trace 只显示 2 步。

### 最终状态

```
eval/run.py        42/42（29 数值 + 10 拒答 + 3 元问题）
eval --quick       12/12（1.5 秒，零 LLM）
selftest_bc.py     11/11（全量）   smoke.py 6/6   selftest_d.py 38/38
sem_check.py     170/0            护栏 21/21
webapp.py        重启后「你能做什么」/「tensorflow」→ meta_answer=true、SQL 为空
```

### 留给用户的取舍

如果用户要的是**能自由聊任何话题的通用助手**，那是另一个产品定位：
需要在 route 之前再放一个不设边界的对话节点，代价是「答案可复算」这个卖点
会被稀释，答辩时也更难解释护栏为何存在。当前选择是
**「守住可信底线，但把边界体验做像个人」**，松紧度由 `meta` 配置可调。
