# 15 · Hive on Spark 落地记录（11-03）

> 这份文档记的是"怎么把一个跑不起来的组合调通"，不是"怎么装 Hive on Spark"。
> 八个坑全部是实际踩到的，每个都有现象、根因、证据、修法四段——
> **答辩时能讲的是这四段，不是"我配了 spark.home"。**

## 一、结论

| 项 | 结论 |
|---|---|
| 组合 | **Hive 3.1.3 + Spark 2.4.8（hadoop2.7 prebuilt）+ JDK 1.8.0_281 + Hadoop 3.1.4** |
| 为什么必须 2.4.8 | Hive 3.1.3 的 Spark 执行器用旧接口（`SparkContext`），Spark 3.x 改成了 `SparkSession`，Hive 要到 4.0 才适配。**接口不兼容，调参绕不过去** |
| 并存安排 | `spark.home` 指向 2.4.8（只给 Hive 用）；PATH 里的 `spark-submit` 仍是 3.3.1（ad-hoc 用）。各管一摊 |
| 验证标准 | `insert into ... values` 走 YARN、`Stage-x: 1/1 Finished`、HDFS 上出现 `part-00000-*.snappy.orc` |
| 已知代价 | 2.4.8 生态陈旧；161 内存紧张时实时与离线不能并行；classpath 需要人工精细调教（见下文八个坑） |

**重要认知**：这个组合**没有被官方验证过**。Hive 3.1 的 pom 里锁的是 Spark 2.3.0，2.4.x 是社区实践出来的。
所以它不是"配一下就能用"，而是"要逐个解决 jar 冲突才能用"。

---

## 二、八个坑（按出现顺序）

### 坑 1：`SPARK_HOME` 劫持——装的是 2.4.8，跑的是 3.3.1

**现象**：`/opt/module/spark-2.4.8/bin/spark-submit --version` 报 `version 3.3.1`。

**根因**：`spark-submit` 脚本开头是
```bash
if [ -z "${SPARK_HOME}" ]; then source "$(dirname "$0")"/find-spark-home; fi
```
**环境变量一旦有值，就不再按自身路径推导**。`/etc/profile.d/my_env.sh` 里 `export SPARK_HOME=/opt/module/spark` 把它带偏了。

**证据**：`RELEASE` 文件写着 `Spark 2.4.8`、`jars/` 有 226 个包——包是对的；加前缀 `SPARK_HOME=/opt/module/spark-2.4.8` 就报 2.4.8。

**修法**：注释掉 profile 里的 `export SPARK_HOME`，PATH 里的 `$SPARK_HOME/bin` 换成绝对路径。
> **顺序不能反**：先注释会让 `$SPARK_HOME` 变空、PATH 退化成 `/bin`。

**环境变量的四层继承链**（改一层不够）：
① spark-submit 只看变量是否为空 → ② profile 改了但已开终端仍有旧值 →
③ `bash -l` 也会从父进程继承 → ④ Hive 拉起的子进程继承。
**只有真正新开 SSH 连接才干净**，所以最终在 `hive-env.sh` 里 `export SPARK_HOME=/opt/module/spark-2.4.8`，与调用者 shell 彻底解耦。

### 坑 2：Metastore 起错机器——`Unknown database 'metastore'`

**现象**：在 161 上起 metastore，报 `java.sql.SQLSyntaxErrorException: Unknown database 'metastore'`。

**根因**：161 的 `hive-site.xml` 停留在清创前状态（`ConnectionURL` 指向本机 MySQL 的 `metastore` 库，那个库早被删了）。
而**真正的 Metastore 一直在 160**（MySQL 5.7 的 `hive` 库，9083 常开）。

**证据**：`160:3306 OPEN`、`160:9083 OPEN`——服务本来就活着，是 161 在造第二个 metastore。

**修法**：`hive.metastore.uris` 改成 `thrift://WWC160:9083`，161 只当客户端。
`cluster_ctl.sh` 也补了：Metastore 归 160（先 `systemctl start mysqld` 再等 9083），status 加 MySQL/9083 两行。
> 之前这个脚本只覆盖 Hadoop/ZK/Kafka/Flink/HBase/Doris 六个组件，**漏了 MySQL 和 Metastore**——
> 二进制链路不依赖它们所以一直没暴露，一进离线就卡在"什么都没改就是起不来"。

### 坑 3：`echo >>` 粘坏最后一行（同类坑第二次踩）

**现象**：`Invalid maximum heap size: -Xmx2048unset`，JVM 直接起不来。

**根因**：`hive-env.sh` 末尾**没有换行符**，`echo 'unset SPARK_HOME' >>` 把
`export HADOOP_HEAPSIZE=2048` 粘成了 `2048unset SPARK_HOME`。

**证据**：`tail -6 hive-env.sh | cat -A`，行尾 `$` 能立刻看出缺没缺换行。

**修法**：安全写法是先补换行再写
```bash
[ -n "$(tail -c1 file)" ] && echo >> file
echo "新内容" >> file
```
> `docs/00-决策记录.md` 的"清创"第 6 条早就记过这个坑（`be.conf` 踩过），
> **同一个坑踩两次，说明它只被记在文档里、没被固化进脚本**。改 XML/配置一律用 Python 结构化改，不用 sed。

### 坑 4：Hive 1.2.1 遮挡 Hive 3.1.3——`NoSuchFieldError: SPARK_RPC_SERVER_ADDRESS`

**现象**：
```
Exception in thread "main" java.lang.NoSuchFieldError: SPARK_RPC_SERVER_ADDRESS
    at org.apache.hive.spark.client.rpc.RpcConfiguration.<clinit>(RpcConfiguration.java:48)
```

**根因**：Spark 2.4.8 的 `jars/` 里捆了 **Hive 1.2.1** 的五个包（`hive-exec-1.2.1.spark2.jar` 等），
它们在 classpath 前面，把 Hive 3.1.3 的 `HiveConf$ConfVars` 挡住了——1.2.1 没有这个枚举常量。

**证据**（决定性）：`javap -c` 读出字节码引用
```
// Field org/apache/hadoop/hive/conf/HiveConf$ConfVars.SPARK_RPC_SERVER_ADDRESS
```
字段宿主是 **Hive 自己的类**，不是 Spark 的。再确认 Hive 3.1.3 那边**有**这个枚举 → 只能是旧版遮挡。

**修法**：把 Spark 自带的 Hive 1.2.1 挪走（本地 `jars-disabled/` + HDFS `/spark-jars` 删除）。
> **判断规则**：`NoSuchFieldError` 报的是枚举常量时，几乎一定是"同名类的旧版本被先加载"。
> 不能靠调配置解决，只能调整 classpath 顺序或清除重复 jar。

### 坑 5：`--dist-cache-conf` 不被识别——客户端 3.x / 服务端 2.4

**现象**：
```
Unknown/unsupported param List(--dist-cache-conf, .../__spark_dist_cache__.properties)
```

**根因**：`--dist-cache-conf` 是 **Spark 3.x 的 Client 才拼进 AM 参数**的；2.4.8 的
`ApplicationMasterArguments` 不认识它。而 `spark.yarn.jars` 指向 HDFS 上 2.4.8 的 jar，**AM 恒为 2.4.8**。

**证据**：客户端栈里的 `SparkSubmit.scala` 行号（958/180/203 vs 855/161/184）能区分 3.3.1 与 2.4.8。

**修法**：就是坑 1 的最终形态——`hive-env.sh` 里显式 `export SPARK_HOME=2.4.8`。

### 坑 6：`NumberFormatException: "30s"`——默认值带单位，解析器不认

**现象**：
```
Caused by: java.lang.NumberFormatException: For input string: "30s"
    at org.apache.hadoop.conf.Configuration.getLong
    at org.apache.hadoop.hdfs.DFSClient$Conf.<init>(DFSClient.java:502)
```

**根因**：`hdfs-default.xml` 里 `dfs.client.datanode-restart.timeout` 默认值是 **`30s`**，
而 DFSClient 用 `getLong()` 读——**不认单位**。

**证据**：`hdfs-default.xml` 里默认值为 `30s` 的键只有两个，`dfs.namenode.decommission.interval`（NN 侧，客户端不读）
和这个（客户端侧，构造 DFSClient 必读）。**排除法定位**。

**修法**：四台 `hdfs-site.xml` 显式覆盖成数字。填 **`30000`** 而非 `30`——两种解析方式下都安全：
`getTimeDuration` → 30000ms = 30s（原语义）；`getLong` → 超时变长，不影响正确性。
> 日志会提示 `No unit for dfs.client.datanode-restart.timeout(30000) assuming SECONDS`，
> 说明它按秒解析 = 8.3 小时。**要还原原语义可改成 `30`。**

### 坑 7：ORC 裁剪版冲突——`NoSuchMethodError: createRowBatch`

**现象**：
```
java.lang.NoSuchMethodError: org.apache.orc.TypeDescription.createRowBatch(
    Lorg/apache/orc/TypeDescription$RowBatchVersion;I)
    Lorg/apache/hadoop/hive/ql/exec/vector/VectorizedRowBatch;
```

**根因**：Spark 2.4.8 带的是 **`orc-core-1.5.5-nohive.jar`**——`nohive` 表示编译时排除了 Hive 相关类，
所以没有那个返回 `VectorizedRowBatch` 的重载。Hive 3.1.3 写 ORC 必须用完整版（`orc-core-1.5.8.jar`）。

**修法**：三处替换——本地 Spark jars 挪走 `orc-*nohive*` 与 `orc-shims-1.5.5`；
auxlib 删 nohive 软链、链入 `$HIVE_HOME/lib/orc-*`；HDFS `/spark-jars` 同样删除并上传 1.5.8。

### 坑 8：executor 缺 Hive 类——`NoClassDefFoundError: ColumnVector`

**现象**：
```
java.lang.NoClassDefFoundError: org/apache/hadoop/hive/ql/exec/vector/ColumnVector
（在 executor 上，Error processing row）
```

**根因**：坑 4 删掉了 Hive 1.2.1，而 executor 跑 Hive 算子（`SparkRecordHandler`）需要 `hive-exec` 的向量化类——
**原来由 1.2.1 提供（版本不对但类在），删完两边都空了**。

**修法**：把 `$HIVE_HOME/lib/hive-*.jar` 全部上传到 `/spark-jars`，让 executor 拿到 3.1.3。

---

## 三、最终可用配置（hive-site.xml 片段）

```xml
<!-- Hive on Spark 配置块（由 setup_hive_on_spark.sh 写入） -->
<property><name>hive.execution.engine</name><value>spark</value></property>
<property><name>spark.home</name><value>/opt/module/spark-2.4.8</value></property>
<property><name>spark.master</name><value>yarn</value></property>
<property><name>spark.submit.deployMode</name><value>client</value></property>
<property><name>spark.yarn.jars</name><value>hdfs://WWC160:9820/spark-jars/*.jar</value></property>
<property><name>spark.eventLog.enabled</name><value>true</value></property>
<property><name>spark.eventLog.dir</name><value>hdfs://WWC160:9820/spark-events</value></property>
<property><name>spark.driver.memory</name><value>512m</value></property>
<property><name>spark.executor.memory</name><value>1g</value></property>
<property><name>spark.executor.cores</name><value>1</value></property>
<property><name>spark.dynamicAllocation.enabled</name><value>false</value></property>
<property><name>spark.sql.shuffle.partitions</name><value>8</value></property>
```

`hive-env.sh` 末尾（**必须有换行**）：
```bash
export SPARK_HOME=/opt/module/spark-2.4.8
```

## 四、验证方法（三步，缺一不可）

```bash
# 1. 只证明 JVM 能起，不证明 Spark 能用（fetch task，不提交作业）
hive -e "select 1;"

# 2. 证明 Spark 作业能跑（会看到 Stage-x: 1/1 Finished + application_xxx）
hive --hiveconf hive.root.logger=ERROR,console -e "
create table if not exists tmp_smoke.t1(id int) stored as orc;
insert into tmp_smoke.t1 values (1),(2),(3);"

# 3. 证明 executor 真写了 HDFS（唯一无法作弊的证据）
hdfs dfs -ls /user/hive/warehouse/tmp_smoke.db/t1 | grep part
```

> **`select 1` 永远不能证明 Hive on Spark 可用**。日志里会有
> `Not eligible for results caching - no mr/tez/spark jobs`——常量查询走 fetch task，压根不启动 Spark 客户端。
> 这一步在调试中骗了两次。

## 五、回滚

```bash
bash code/pipeline/setup/setup_hive_on_spark.sh --rollback   # 恢复 hive-site / profile / auxlib
mv /opt/module/spark-2.4.8/jars-disabled/* /opt/module/spark-2.4.8/jars/   # 恢复被挪走的 jar
# HDFS 上的 jar 需重新上传（见 setup 脚本第 5 步）
```

## 六、复盘：这一小时买到了什么

**买到的不是"Hive on Spark"，是三样东西：**

1. **一条稳定的定位套路**——现象 → 确认跑在哪个进程/哪台机器 → 用字节码或配置证据锁死 → 改一处 → 重跑。
   八次里八次都是这么定位的，没有一次靠猜。
2. **一组错误类型的判断表**：

   | 错误 | 含义 | 方向 |
   |---|---|---|
   | `ClassNotFound` | 类根本没有 | 补 jar |
   | `NoSuchMethod` | 类对了，方法没有 | 版本冲突/重复 jar |
   | `NoSuchField` | 类对了，字段没有（枚举常量尤甚） | **旧版类被先加载** |
   | `NumberFormat` | 配置值格式与解析器不匹配 | 找配置来源 |
   | `Unknown/unsupported param` | 客户端与服务端版本不一致 | 对齐两端版本 |

3. **一个架构判断**：**Hive 3.1.3 + Spark 2.4.8 是脆弱组合**，官方未验证，classpath 需人工调教。
   如果重来一次，会更倾向 `spark-sql` 直读 Metastore——同样的表、同样的 SQL，少一层 jar 冲突。

**代价也说清楚**：上午 11:50 到 13:04，一个多小时全花在环境上，二期建模没有推进。
这个取舍在毕设阶段是值得的（配置一次、收益长期），但如果答辩临近，应该直接选简单方案。

---

## 七、11-07 追加：第九个坑 —— `hive-druid-handler` fat jar 内嵌旧版 lz4

> 触发场景：v9 重造 31 天 ODS 之后，第一次跑 `SELECT count(*), count(DISTINCT dt) FROM ods_music_event`。
> 它与 11-03 的八个坑不同：**不是 Hive 自己的表/Orc 依赖冲突，而是 executor 侧被一个用不到的 fat jar 抢先加载了旧类。**

### 7.1 现象

Hive CLI 返回 `return code 3`：

```
Job failed with java.lang.NoSuchMethodError:
  net.jpountz.lz4.LZ4BlockInputStream.<init>(Ljava/io/InputStream;Z)V
FAILED: Execution Error, return code 3 from org.apache.hadoop.hive.ql.exec.spark.SparkTask
```

关键在堆栈第一行（从 `/tmp/ods_cnt.log` 里 grep `NoSuchMethodError` 的上下文拿到）：

```
org.apache.spark.io.LZ4CompressionCodec.compressedInputStream(CompressionCodec.scala:122)
org.apache.spark.broadcast.TorrentBroadcast$.unBlockifyObject(TorrentBroadcast.scala:312)
org.apache.spark.broadcast.TorrentBroadcast.readBroadcastBlock(TorrentBroadcast.scala:215)
org.apache.spark.scheduler.ShuffleMapTask.runTask(ShuffleMapTask.scala:89)
```

即 **Spark 2.4.8 解 `TorrentBroadcast` 时**要调 `LZ4BlockInputStream(InputStream, boolean)`，
失败任务全部落在 `WWC163, executor 1`，driver 侧反而是好的——所以先怀疑 executor classpath，而不是数据。

### 7.2 定位（不猜，用字节码证据）

`/spark-jars/*.jar` 会被 YARN 按字典序下发到 executor；`hive-*.jar` 是 11-03 为让 executor
能跑 Hive 算子整批传上去的，其中混进了一个 52MB 的 fat jar：

```bash
hdfs dfs -ls /spark-jars | grep hive-druid
# -rw-r--r--  52256800  /spark-jars/hive-druid-handler-3.1.3.jar

hdfs dfs -get -f /spark-jars/hive-druid-handler-3.1.3.jar /tmp/hdh.jar
javap -classpath /tmp/hdh.jar net.jpountz.lz4.LZ4BlockInputStream
# public LZ4BlockInputStream(InputStream, LZ4FastDecompressor, Checksum);
# public LZ4BlockInputStream(InputStream, LZ4FastDecompressor);
# public LZ4BlockInputStream(InputStream);          ← 只有单参，没有 (InputStream, boolean)

javap -classpath /opt/module/spark-2.4.8/jars/lz4-java-1.4.0.jar net.jpountz.lz4.LZ4BlockInputStream
# public LZ4BlockInputStream(InputStream, boolean);  ← 两参在这里
```

`hive-druid-handler...` 首字母 `h` < `lz4-java...` 的 `l`，executor 先加载了 fat jar 里
打包进去的 **lz4-java 1.3**，于是 `NoSuchMethodError`。
Druid 存储句柄在这个项目里完全不用，属于「整批上传 hive-\*.jar」带进来的副作用。

> 为什么 11-03 之后到 18:00 一直没炸：那段时间 `nm-local-dir` 里已有本地化缓存，
> jar 生效顺序恰好让 Spark 自带的 1.4.0 在前。19:30 为腾磁盘清掉三台的
> `nm-local-dir/usercache/*/filecache|appcache` 后重新本地化，顺序变化才把旧类顶到前面。
> **清理缓存会改变 classpath 顺序**，这是本次最反直觉的一点。

### 7.3 修复（可回滚，不删文件）

```bash
hdfs dfs -mkdir -p /spark-jars-disabled
hdfs dfs -mv /spark-jars/hive-druid-handler-3.1.3.jar /spark-jars-disabled/
```

复测：

```bash
hive -S -e 'SELECT count(*) AS c, count(DISTINCT dt) AS d FROM music_dw.ods_music_event;'
# 30997836  31        ← RC=0，与重造日志 29,997,980 + 999,856 一致
```

已固化到 `code/pipeline/setup/fix_hive_on_spark_classpath.sh` 的 **4b 步**：每次执行都会把
`hive-druid-handler-*` 移出 `/spark-jars`，且上传 `hive-*.jar` 时显式跳过它，
避免以后重跑修复脚本把旧类再带回来。回滚只需把 `/spark-jars-disabled/` 里的 jar 移回去。

### 7.4 判断表补一行

| 错误 | 含义 | 方向 |
|---|---|---|
| `NoSuchMethod`（类路径存在但方法消失） | **fat jar 内嵌旧版依赖被优先加载** | 找出「谁还打了这个类」，用 `javap` 比构造器，移走冲突 jar |

与 11-03 那次 `NoSuchFieldError: SPARK_RPC_SERVER_ADDRESS` 是同一类病（旧类先加载），
只是这次的宿主从一个普通 jar 变成了 shaded fat jar，排查时要多搜一层 `jar tf`。
