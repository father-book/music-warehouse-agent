# 51 · ETL 执行通道与语义层登记（把断链补成闭环）

> 2026-11-11 下午。前一天 ETL 只做到"生成 + 校验 + 登记脚本"，执行要人工 SSH 上
> 161 跑 hive，登记要做五步手工活。本次把这两段都交给系统，形成
> **生成 → 机检 → 执行 → 回读 → 登记 → 授权 → 可问数** 的完整闭环。

## 一、执行通道（`etl_exec.py`）

**为什么执行走 SSH + Hive 而不是 Doris**：Doris 2.x 不允许向外部 catalog
（`hive_catalog`）写数据（`NativeInsertStmt` 限制，2026-11-11 实测）。而护栏放行的
SQL 是两段式 `music_dw.dev_*` 的 Hive 方言，本来就是给 Hive 引擎准备的。

**三道边界，缺一不可**：

| 边界 | 落点 | 说明 |
|---|---|---|
| 角色 | `api_etl_execute` | 仅 `data_engineer` |
| 语句 | `etlguard.validate` 重验 | **不信任入库时的结论**——旧版本护栏放行过的东西不能因"当时验过"一直免检 |
| 机器 | `config.etl_exec.host` | 白名单写死在配置里，不接受请求参数覆盖 |

**执行后两件收尾**（缺一件都会变成下游的坑）：
1. `REFRESH TABLE` / `REFRESH CATALOG` 刷 Doris 元数据——外部 catalog 不是实时同步的
2. 用问数账号 `agent_ro` 回读行数与 dt 范围——证明"建好了且查得到"

### 踩到的两个坑（都是真实、可复现的）

**坑 1：`hive` 从 stdin 读 CTAS 会假成功**
首版用 `ssh host hive -S` 把 SQL 从 stdin 喂进去，返回码 0、无 FAILED 行，但表没建出来
（DROP 却生效了）——Spark 作业被提前收尾。改成"stdin 落远程临时文件 + `hive -f`"后正常，
这也是手工验证一直走通的路径。**教训：执行通道的"成功"必须由外部事实（表存在）判定，
不能只看返回码。**

**坑 2：新表要用 `REFRESH CATALOG`，不是 `REFRESH TABLE`**
表是新建的情况下 `REFRESH TABLE` 直接报 `Table does not exist`，必须先
`REFRESH CATALOG hive_catalog` 让 FE 重拉 metastore。现在的实现是"先精确、后整库"。

## 二、语义层登记（`etl_register.py`）

**设计取舍：四步自动化，一步留给人和判断。**
机械化的工作（DDL 文件、tables.yaml 条目、rowcount.tsv、gen_tables + sem_check）
由系统写；**"这个口径要不要成为命名指标"留在草案里显式提示**——因为指标要进口径
评测，自动写入等于让模型给自己发通行证。

**草案（draft）**：实测表结构与行数 → 冲突机检（语义层同名、DDL 文件同名、数据为空、
列数过少）→ 生成 DDL 与策展条目供人确认。
**入库（commit）**：重建草案复核 → 四处写入 → `gen_tables.py` → `sem_check.py`
→ **登记即授权**。

### 这次顺带修的三个推断 bug

1. `COMMENT 'Yes'`：Doris `DESCRIBE` 的列序是 Field/Type/**Null**/Key/Default/Extra，
   没有注释列。把第 3 列当注释，生成的 DDL 全是 `COMMENT 'Yes'`。
2. 粒度把度量算进去：自动推断用"前 3 个非 dt 列"，把 `gross_revenue` 写进粒度
   （"天 × province × user_id × gross_revenue"）。改为**只取字符串维度列**。
3. 主键只写 `[dt]`：改为 `dt + 最多两个维度`（`dev_*` 表的天然主键组合）。

### 登记即授权（`identity.grant_table`）

事故现场：表登记进了语义层、guard 也认识，但 analyst 一问就报"表不在角色可见范围"。
根因是 seed 把 layers **展开成行**落库，新表不在权限行里。现在 commit 第 5 步自动补
allow 行（按 role.layers 判断），并对含 `province` 的表补华东行级策略。
**只增不删**：force seed 会清 sessions 把在线用户踢下线，代价与收益不成比例。

## 三、顺带发现并修复的护栏误伤（重要）

登记后第一次验证问数，正确 SQL 被拒：

```
R3-表白名单 表 `ranked` 不在元数据白名单内
R21-PERM 越权或越界的表访问：ranked、user_prov
```

模型对"Top N 排名"问题自然写出 `WITH ... AS (...), ranked AS (...) SELECT ... FROM ranked`，
**`FROM ranked` 在 AST 里是 Table 节点**，R3（白名单）和 R21（权限）把它当实体表。
这不是登记的问题，而是护栏对 CTE 的系统性误伤——任何带 CTE 的正确 SQL 都会被拒。

修复位置三处，都跳过"派生名（CTE 名 + 子查询别名）"：
- `agent/guards/guard.py` → `_derived_names()`，R3 与 R21 共用
- `code/governance/policy.py` → `apply()` 的表级判定
- 新增 `selftest_guard_cte.py`（6 项）：合法 CTE 通过、CTE 体内真实表仍受白名单约束、
  真越权仍被拒（证明修复没把边界放空）

修复后同一问题 pass，SQL 完整执行。

## 四、端到端验证（真实数据）

以 etl_scripts #13（`dev_province_daily_top20_user`）为对象走完六步：

| 步骤 | 结果 |
|---|---|
| 执行 | ok，17,178 行，~52s，元数据刷新 `mode=table` |
| 回读 | dt 2026-10-05 ~ 2026-11-08（问数账号可见） |
| 登记草案 | 6/6 机检通过（无同名、有数据、5 列） |
| 入库 | gen_tables 33 张表 + sem_check **171 项通过 / 0 失败 / 1 警告** |
| 授权 | data_analyst / data_engineer / data_pm + 华东行级策略 |
| 问数 | analyst 直查新表 **pass**：`SELECT user_id, gross_revenue ... FROM dev_province_daily_top20_user WHERE dt='2026-11-08' AND province='广东省'` |

回归：selftest_etlguard 26/26、selftest_etlexec 16/16、selftest_guard_cte 6/6、
selftest_conversation 35/35、selftest_bc 11/11、deploy_smoke 可用、smoke 6/6。

## 五、论文可用点

1. **"系统可验证"要贯穿到执行**：生成物"验过"不等于"跑过"，跑过不等于"查得到"——
   三段各有各的验证手段（静态+EXPLAIN / 执行后回读 / 问数账号可见性）。
2. **校验通道必须对齐执行通道**：这次两连击——EXPLAIN 在 Doris（认 catalog 三段式）、
   执行在 Hive（不认）；返回码 0 但作业没收尾。护栏的"通过"必须由执行侧事实验证。
3. **元数据治理需要准入流程**：登记不是"改个 YAML"，而是"草案 → 机检 → 人工确认 →
   授权"的四段式；机器做机械的四段，人只判断口径/指标要不要命名。
4. **权限是登记的一部分**：只登记不授权，用户看到的是"建好、登记好，就是查不了"。
