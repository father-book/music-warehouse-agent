# pipeline —— 数仓建设与运维脚本

按数据流阶段分组，避免几十个一次性脚本平铺在 `code/` 下。
`code/agent`（在线问数）、`code/governance`（治理库）不在这里，它们各有独立目录。

## 目录

| 目录 | 职责 | 典型脚本 |
|---|---|---|
| `ods/` | 数据接入与造数 | `gen_events.py`、`kafka_ods.py`、`gen_offline_ods.py`、`spark_landing_to_ods.py` |
| `dwd/` | 明细层建表与清洗 | `gen_dwd_sql.py`、`gen_dwd_domain_sql.py`、`add_dim_columns.py`、`run_dwd.sh` |
| `dws/` | 汇总层、应用层、调度 | `gen_meta_metric_sql.py`、`run_dws.sh`、`sync_doris.py`、`create_ds_dag.py` |
| `dim/` | 维度表生成、装载与 HBase 落地 | `gen_dim_tables.py`、`gen_real_dims.py`、`load_dims.py` |
| `realtime/` | Flink 实时链路 | `check_realtime.py`、`redeploy_realtime.py`、`flink_admin.py` |
| `quality/` | 对账、校验、探针 | `check_dws_consistency.py`、`ground_truth_independent.py`、`probe_*.py` |
| `ops/` | 运维、压测、工具 | `collect_ops_metrics.py`、`cluster_ctl.sh`、`bench_sample.py`、`run_sql.py` |
| `setup/` | 环境初始化 | `setup_hive_on_spark.sh`、`setup_offline_env.sh` |

## 路径约定

所有脚本都从**项目根**运行，例如：

```bash
python code/pipeline/ods/gen_events.py
bash code/pipeline/realtime/check_realtime.sh   # 若存在同名 .sh
```

脚本内部的 `BASE_DIR` 统一指向项目根，`sys.path` 统一指向 `code/`（为了 import
`code/db.py`、`code/conf.py` 这类公共模块）。移动目录后已按新层级修正，不要再按
脚本所在目录去拼相对路径。

## 旧路径对照

历史文档（`docs/`）里仍然写着 `code/xxx.py` 的旧路径。对应关系是：

```
code/<name>  →  code/pipeline/<阶段>/<name>
```

按文件名在上表里找阶段即可；不确定时用：

```bash
find code/pipeline -name "<name>"
```

另外，历史规划文档里还有三类**从未按那个名字落地**的路径，不要照着去找：

| 文档里的旧名 | 实际位置 |
|---|---|
| `code/gen_ddl.py` | `code/pipeline/dws/gen_dev_ddl.py` |
| `code/refresh_pipeline.py` | `code/experiment/refresh_batch_pipeline.py` |
| `code/platform/contracts.py` | `code/governance/contracts.py` |

## 部署脚本的例外

`run_dwd.sh`、`run_dws.sh`、`dag_t1.sh`、`run_gen_*.sh`、`run_dim.sh`、
`verify_v9.sh` 是**打包到集群 `/root/offline/` 平铺执行**的，彼此按同目录
引用。本地分目录只是为了好找，不要把它们之间的调用改成 `../xxx/`，
否则部署包会断。
