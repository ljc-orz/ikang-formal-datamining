# 体检指标 Parquet 提取与 MySQL 导入

本项目把原始体检明细按 `items.csv` 中的项目拆分，再按照参考队列中的
`(uid, id)` 精确筛选，最后可将任意一个筛选前或筛选后的 Parquet 流式导入
MySQL。三个步骤都按批处理数据，不需要把大型明细文件整体载入内存。

## 项目结构

```text
ikang-formal-datamining/
├── src/
│   ├── export_items.py
│   ├── export_split_to_parquet_extra.py
│   ├── filter_parquets_by_ids.py
│   └── import_parquet_to_mysql.py
├── tests/
│   ├── test_export_items.py
│   ├── test_export_split_to_parquet_extra.py
│   ├── test_filter_parquets_by_ids.py
│   └── test_import_parquet_to_mysql.py
├── sqls/
│   ├── check_itemresult_numeric.sql
│   ├── check_normal_values_numeric.sql
│   ├── migrate_itemindexresultunit_to_text.sql
│   ├── migrate_itemresult_to_double.sql
│   ├── migrate_normal_values_to_double.sql
│   └── migrate_lab_item_uid_to_itemname.sql
├── items.csv
└── README.md
```

## 环境

已有脚本以 `ikang` Conda 环境中的 Python 3.9、PyArrow 21 和 Rich 为基准。
MySQL 导入额外需要 PyMySQL；当前环境尚未安装时执行：

```bash
conda run -n ikang python -m pip install PyMySQL
```

使用 `conda run` 时建议增加 `--no-capture-output`，以便实时显示 Rich 进度条。

## 1. 按指标拆分原始 Parquet

`src/export_items.py` 扫描输入目录中的所有 `.parq` 文件，按 `items.csv` 的
`itemcode` 生成独立 Parquet。bytes 列解码为 UTF-8，`rn` 被删除，三个结果字段
保持为 nullable string。并行提取会先写 Snappy 临时分片，再合并为 Zstandard
文件，因此临时目录需要容纳一份筛选后的数据。

```bash
conda run --no-capture-output -n ikang python src/export_items.py \
  --input-dir /DaTa/20231129/zsyk2zhibiao20231128 \
  --items-csv items.csv \
  --output-dir /DaTa/20231129/zsyk2zhibiao20231128_by_item \
  --workers 8
```

磁盘空间不足时可用 `--staging-dir` 把临时分片放到其他磁盘。输出目录包含每个
项目的 Parquet 和 `export_summary.csv`；无匹配记录的项目仍会生成零行文件。

## 2. 按参考患者筛选

`src/filter_parquets_by_ids.py` 从参考文件加载唯一的非空 `(uid, id)` 组合，并行过滤
上一步的每个 Parquet。uid 和 id 作为复合键匹配，不会把分别出现但组合错误的
两列误认为同一患者。

```bash
conda run --no-capture-output -n ikang python src/filter_parquets_by_ids.py \
  --source-dir /DaTa/20231129/zsyk2zhibiao20231128_by_item \
  --reference-parquet /DaTa/ljc_codes/ikang-formal/prepare_data/result_merged_wide_split_50000.parquet \
  --output-dir /DaTa/20231129/zsyk2zhibiao20231128_by_item_filtered \
  --workers 8
```

输出文件保持源文件名、schema 和行序。`filter_summary.csv` 包含源行数与保留行数，
并按照 `retained_rows` 降序排列。

## 3. 导入单个 Parquet 到 MySQL

`src/import_parquet_to_mysql.py` 使用 PyMySQL 连接以下数据库：

```python
DB_CONFIG = {
    "host": "localhost",
    "port": 3306,
    "user": "root",
    "password": "root",
    "database": "datas_in_progress",
    "charset": "utf8mb4",
    "unix_socket": "/DaTa/mysql/mysql.sock",
    "local_infile": True,
    "autocommit": False,
}
```

选择第二步输出中的一个文件导入：

```bash
conda run --no-capture-output -n ikang python src/import_parquet_to_mysql.py \
  --parquet /DaTa/20231129/zsyk2zhibiao20231128_by_item_filtered/血清镁__2.1.4.81.parquet \
  --table serum_magnesium \
  --batch-size 5000
```

不指定 `--table` 时，程序从 Parquet 文件名生成表名。程序根据 Arrow schema 自动
建表，逐批执行参数化 `INSERT`，每批提交一次并显示导入进度。常用类型映射为：

| Arrow 类型 | MySQL 类型 |
| --- | --- |
| string / large_string | LONGTEXT |
| binary / large_binary | LONGBLOB |
| int8 / int16 / int32 / int64 | TINYINT / SMALLINT / INT / BIGINT |
| float32 / float64 | FLOAT / DOUBLE |
| boolean | TINYINT(1) |
| decimal | DECIMAL |
| date / timestamp / time | DATE / DATETIME(6) / TIME(6) |

list、struct、map 等嵌套类型不会被隐式序列化，遇到时直接报错。`None` 写为 SQL
`NULL`，非有限浮点值也写为 `NULL`。脚本不会自动创建索引或主键，因此源文件中的
重复行会原样导入。

同名表的默认行为是拒绝写入：

- `--if-exists fail`：默认值，表已存在时退出。
- `--if-exists append`：验证列名和顺序一致后追加。
- `--if-exists replace`：删除同名表，按当前 Parquet schema 重建后导入。

每批数据独立提交；如果中途失败，已经提交的批次会保留，错误批次会回滚。再次
导入前应根据实际情况删除该表、使用 `replace`，或确认不会产生重复后再使用
`append`。

## 4. 规范化指标表结构与数据类型

第 3 步按 Parquet schema 自动建表，文本字段通常为 `LONGTEXT`，且尚未建立
`(uid, id)` 主键。本步骤使用 `sqls/` 中的六个脚本逐张处理已导入的指标表，
统一患者标识、基础字段、检验结果和正常范围的数据类型，为第 5 步的患者关联和
数值区间判定做好准备。

### 4.1 连接数据库与选择指标表

在终端进入 MySQL CLI：

```bash
mysql --socket=/DaTa/mysql/mysql.sock --user=root -p datas_in_progress
```

以下以 `lab_item_tc` 为例。在同一个 MySQL 会话中设置要处理的实际表名：

```sql
SET @item_table = 'lab_item_tc';
SELECT @@SESSION.sql_mode;
```

使用 MySQL 8 / InnoDB，并确保会话启用了严格 SQL 模式（`STRICT_TRANS_TABLES`
或 `STRICT_ALL_TABLES`），避免类型转换时非法值被静默截断或替换。迁移期间应暂停
对该指标表的写入。

六个脚本均使用 `datas_in_progress` 数据库，默认目标是 `lab_item_tc`，并在执行
结束时将 `@target_table` 清空。因此，下面的命令在每次 `SOURCE` 前都重新执行
`SET @target_table = @item_table;`，避免后续脚本意外操作默认表。
如需处理其他指标，只需修改 `@item_table` 为第 3 步实际导入的表名，例如
`lab_item_ldl_c`、`lab_item_plt`、`lab_item_ua` 或 `lab_item_urea`。

### 4.2 执行顺序

| 顺序 | SQL 脚本 | 目的及效果 |
| --- | --- | --- |
| 1 | `migrate_lab_item_uid_to_itemname.sql` | 规范化基础字段，建立复合主键和索引，保留原表备份 |
| 2 | `check_itemresult_numeric.sql` | 只读检查检验结果是否为非空数字 |
| 3 | `migrate_itemresult_to_double.sql` | 检查通过后，将检验结果转换为 `DOUBLE NOT NULL` |
| 4 | `check_normal_values_numeric.sql` | 只读检查正常范围的上下限是否为数字或 NULL |
| 5 | `migrate_normal_values_to_double.sql` | 检查通过后，将正常范围的上下限转换为 `DOUBLE NULL` |
| 6 | `migrate_itemindexresultunit_to_text.sql` | 将检验结果单位转换为 `TEXT NULL` |

按以下顺序逐项执行，确认当前步骤成功后再继续。第 2、4 项的检查结果需要人工确认，
转换脚本本身不会自动执行这些检查。以下 `SOURCE` 路径以堡垒机上的项目目录为准。

#### 1. 迁移基础字段并建立主键

```sql
SET @target_table = @item_table;
SOURCE /DaTa/ljc_codes/ikang-formal-datamining/sqls/migrate_lab_item_uid_to_itemname.sql;
```

该脚本完成 `uid` 到 `itemname` 的字段类型转换。

| 字段 | 目标类型 | 数据处理 |
| --- | --- | --- |
| `uid` | `CHAR(32) NOT NULL` | 去除首尾空格 |
| `id` | `CHAR(18) NOT NULL` | 去除首尾空格 |
| `hospid` | `BIGINT NULL` | 空字符串转换为 NULL |
| `regdate` | `DATE NULL` | 空字符串转换为 NULL |
| `examage` | `DOUBLE NOT NULL` | NULL 填充为 0.0 |
| `usex` | `ENUM('MAN','WOMAN','UNK') NOT NULL` | 男/MAN 转为 MAN，女/WOMAN 转为 WOMAN，其余值转为 UNK |
| `deptid` | `DOUBLE NULL` | 空字符串转换为 NULL |
| `hospname`、`dept`、`checkitemcode`、`checkitemname`、`itemcode`、`itemname` | `TEXT NULL` | 保留原有文本 |

同时建立 `(uid, id)` 复合主键，以及 `hospid`、`regdate`、`usex`、
`checkitemcode`、`itemcode` 的索引，其中两个编码字段采用长度为 32 的前缀索引。
该主键保证每张指标表中同一 `(uid, id)` 组合只有一条记录，避免第 5 步关联时产生重复行。

由于 MySQL DDL 会隐式提交，脚本先创建 `表名__new` 影子表，复制并转换数据、
核对行数，然后通过一条原子 `RENAME TABLE` 将原表改名为 `表名__backup`，并将
影子表改为原表名。成功时输出 `migrated_table`、`migrated_rows` 和 `original_backup`。
如果存在重复主键或非法数据导致迁移失败，正式表在切换前保持原状，可能留下影子表。
已有 `表名__backup` 时脚本会拒绝执行；重新尝试时会删除上次遗留的 `表名__new`。
此步骤适用于尚未完成基础结构迁移的表，
完成后保留备份，待全部步骤及导出结果确认正确后再决定是否删除。

#### 2. 检查检验结果是否为数字

```sql
SET @target_table = @item_table;
SOURCE /DaTa/ljc_codes/ikang-formal-datamining/sqls/check_itemresult_numeric.sql;
```

这是只读检查，支持整数、小数、正负号和科学计数法等数字格式。输出总行数
`total_rows`、NULL 行数 `null_rows`、空字符串行数 `blank_rows`、符合数字格式的
行数 `numeric_rows` 及不符合目标要求的行数 `non_convertible_rows`。

由于 `itemresult` 的目标类型为 `DOUBLE NOT NULL`，NULL、空字符串和非数字文本
均计入 `non_convertible_rows`。脚本还会列出最多 100 种异常值的频次和 100 条
对应的 `(uid, id, itemresult)` 记录，便于定位并核对源数据。

**通过条件**为 `non_convertible_rows = 0`，且 `numeric_rows = total_rows`。
如果有异常值，应根据源数据的实际含义处理后重新检查。正则表达式检查的是数字格式，
实际能否存入 DOUBLE 仍由下一步的类型转换决定。

#### 3. 转换检验结果类型

仅在第 2 项检查通过后执行。

```sql
SET @target_table = @item_table;
SOURCE /DaTa/ljc_codes/ikang-formal-datamining/sqls/migrate_itemresult_to_double.sql;
```

该脚本使用单条 `ALTER TABLE` 将 `itemresult` 转换为 `DOUBLE NOT NULL`，使其能够
参与数值比较。成功后输出字段定义，预期 `COLUMN_TYPE` 为 `double`、`IS_NULLABLE`
为 `NO`。

#### 4. 检查正常范围上下限

```sql
SET @target_table = @item_table;
SOURCE /DaTa/ljc_codes/ikang-formal-datamining/sqls/check_normal_values_numeric.sql;
```

这是只读检查，分别统计 `normallowvalue`（正常下限）与 `normalhighvalue`（正常上限）
的总行数、NULL、空字符串、数字格式和不可转换行数。两列的目标类型允许 NULL，
因此只有非 NULL 的空字符串和非数字文本会计入 `non_convertible_rows`。
脚本还会合并列出最多 200 种异常值的频次及 200 条对应记录。

**通过条件**为两列各自的 `non_convertible_rows` 都为 0。若存在异常值，先核对数据
并处理后重新检查。此处验证数字格式及空值规则，正常范围是否有效（例如下限是否大于
上限）需要结合数据含义判断。

#### 5. 转换正常范围上下限类型

仅在第 4 项检查通过后执行。

```sql
SET @target_table = @item_table;
SOURCE /DaTa/ljc_codes/ikang-formal-datamining/sqls/migrate_normal_values_to_double.sql;
```

该脚本通过同一条 `ALTER TABLE` 将 `normallowvalue` 和 `normalhighvalue` 同时改为
`DOUBLE NULL`，保留原有的 NULL。成功后输出两列定义，预期 `COLUMN_TYPE` 均为
`double`、`IS_NULLABLE` 均为 `YES`。

#### 6. 转换检验结果单位类型

```sql
SET @target_table = @item_table;
SOURCE /DaTa/ljc_codes/ikang-formal-datamining/sqls/migrate_itemindexresultunit_to_text.sql;
```

该脚本将 `itemindexresultunit` 改为 `TEXT NULL`，统一单位字段的存储类型。
成功后输出字段定义，预期 `COLUMN_TYPE` 为 `text`、`IS_NULLABLE` 为 `YES`。

第 3、5、6 项各自使用一条原子 DDL。在 MySQL 8 / InnoDB 严格模式下，若因数值
超出范围或文本超出容量等原因导致转换失败，该条 DDL 不会部分生效。六个脚本分别
执行，已经成功的步骤会保留，出现错误时应先处理当前步骤的问题，再继续后续步骤。

### 4.3 确认迁移结果

全部执行成功后，查看处理后的表结构和索引（其他指标需替换以下表名）：

```sql
DESC lab_item_tc;
SHOW INDEX FROM lab_item_tc;
```

确认 `(uid, id)` 为复合主键、基础字段与第 1 项的目标类型一致，并且最后四个字段
分别为 `itemresult DOUBLE NOT NULL`、`normalhighvalue DOUBLE NULL`、
`normallowvalue DOUBLE NULL` 和 `itemindexresultunit TEXT NULL`。
按相同顺序处理第 5 步要使用的每张指标表，即可使用数值上下限生成正常/异常标签，
并通过 `(uid, id)` 与原始患者划分表关联。各指标表的行数仍取决于第 2 步的筛选结果。

## 5. 合并额外指标并导出划分 Parquet

`src/export_split_to_parquet_extra.py` 以
`datas.result_merged_wide_split_50000` 为主表，通过 `(uid, id)` 左连接（`LEFT JOIN`）
`datas_in_progress` 中的额外指标表。即使部分指标缺少患者记录，也会保留主表的全部
50,000 行。两个导出程序的非结果字段完全一致，均为
`uid`、`id`、`hospid`、`usex`、`examage`、两列图像路径以及来自 `datas` 主表的
`split`。结果字段则不再导出主表原有的 `result_alt` 到 `result_wbc`，只导出
`--item` 配置的额外结果字段。各指标独立生成标签：

- `NULL`：指标表中不存在对应的 `(uid, id)` 记录，或 `itemresult`、`normallowvalue`、`normalhighvalue` 任一为 NULL。
- `0`：`normallowvalue <= itemresult <= normalhighvalue`，正常。
- `1`：三个数值均存在且检验结果超出正常范围，异常。

动态结果字段使用可空的 int8 类型并写在 `split` 之前。例如某指标只有 45,000 条匹配记录，
输出仍为 50,000 行，该指标剩余 5,000 行的标签为 `NULL`。每张指标表需完成第 4 步的
复合主键迁移，确保一次患者关联只匹配一条指标记录。

表名和输出字段名通过可重复的 `--item TABLE=OUTPUT_FIELD` 参数配置。导出当前五个
指标的命令为：

```bash
conda run --no-capture-output -n ikang python src/export_split_to_parquet_extra.py \
  --item lab_item_ldl_c=result_ldl_c \
  --item lab_item_plt=result_plt \
  --item lab_item_tc=result_tc \
  --item lab_item_ua=result_ua \
  --item lab_item_urea=result_urea \
  --output /DaTa/ljc_codes/ikang-formal/prepare_data/result_merged_wide_split_50000_extra.parquet \
  --expected-rows 50000 \
  --batch-size 5000
```

程序使用服务端游标流式读取并显示 Rich 进度条，按 `uid,id` 排序输出。只有导出行数
和 Parquet 元数据均通过检查后才会原子替换最终文件；默认拒绝覆盖，重新导出需增加
`--overwrite`。以后增加或更换指标时只需调整 `--item`，代码中没有硬编码这五个
字段。

### 5.1 原始数值导出模式

默认 `--label-mode binary` 导出前述二分类标签。需要原始检验数值时，使用
`--label-mode raw`，每次指定一张指标表并导出一个 Parquet。例如：

```bash
conda run --no-capture-output -n ikang python src/export_split_to_parquet_extra.py \
  --label-mode raw \
  --item lab_item_tc=result_tc \
  --output /DaTa/ljc_codes/ikang-formal/prepare_data/result_tc_raw.parquet \
  --expected-rows 50000
```

raw 模式沿用 `--item TABLE=OUTPUT_FIELD` 参数格式，等号右侧的名称仅用于参数配置，
输出固定为以下五列：

| 字段 | Parquet 类型 |
| --- | --- |
| `uid` | string |
| `id` | string |
| `itemresult` | float64 |
| `normallowvalue` | float64 |
| `normalhighvalue` | float64 |

仍通过 `(uid, id)` 左连接保留划分主表的全部行，无法匹配的患者三个数值字段均为
NULL。已经匹配的记录保留各字段的原始数值和 NULL，包括仅部分字段为空的记录。
导出多个指标的原始数值时，分别指定指标表和输出文件运行即可。

## 测试

测试会在临时目录动态生成小型 Parquet。MySQL 测试使用假连接验证建表 SQL、批量
参数和事务调用，不会连接或修改真实数据库：

```bash
PYTHONPATH=src conda run -n ikang python -m unittest discover -s tests -v
```

真实数据和 MySQL 的连通性可先选择一个零行或很小的筛选结果做 smoke test；确认
表结构和字符编码无误后再导入大文件。
