"""按指标独立划分训练、内部验证和外部验证集，导出标签及原始值。"""

from __future__ import annotations

import argparse
import json
from contextlib import closing, contextmanager
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from rich.console import Console
from scipy.optimize import Bounds, LinearConstraint, milp
from scipy.sparse import coo_matrix

from export_split_to_parquet_extra import (
    BASE_FIELDS,
    RAW_VALUE_FIELDS,
    _connect_mysql,
    _validate_identifier,
    build_parquet_schema,
    iter_mysql_batches,
    parse_item_mapping,
)

ZONES = ("东部", "中部", "西部", "东北")
SPLITS = ("train", "internal_validation", "external_validation")
console = Console()


def allocate(counts):
    """每家医院决定外部分组、内部验证正例数和三个集合的负例数。"""
    pos = counts[1].to_numpy(dtype=int)
    neg = counts[0].to_numpy(dtype=int)
    zones = counts.index.get_level_values("economic_zone")
    n = len(counts)
    # x: 外部医院，y: 训练和内部验证共用医院。允许纯正常医院未被抽中。
    x, y, internal, train_neg, internal_neg, external_neg = np.arange(6 * n).reshape(
        6, n
    )
    # 每区和全局各两个连续变量，记录外部、内部正例数与目标的绝对偏差。
    size = 6 * n + 2 * (len(ZONES) + 1)
    cost = np.zeros(size)
    rows, cols, data, lower, upper = [], [], [], [], []

    def constraint(terms, lo=-np.inf, hi=np.inf):
        for indices, values in terms:
            indices = np.atleast_1d(indices)
            rows.extend([len(lower)] * len(indices))
            cols.extend(indices)
            data.extend(np.broadcast_to(values, indices.shape))
        lower.append(lo)
        upper.append(hi)

    for i in range(n):
        constraint([(x[i], 1), (y[i], 1)], int(pos[i] > 0), 1)
        constraint([(external_neg[i], 1), (x[i], -neg[i])], hi=0)
        constraint([(train_neg[i], 1), (internal_neg[i], 1), (y[i], -neg[i])], hi=0)
        # 每家入选医院在其所属集合至少出现一次。
        constraint([(external_neg[i], 1), (x[i], pos[i] - 1)], lo=0)
        constraint([(internal[i], 1), (internal_neg[i], 1), (y[i], -1)], lo=0)
        constraint([(internal[i], -1), (train_neg[i], 1), (y[i], pos[i] - 1)], lo=0)
        constraint([(internal[i], 1), (y[i], -pos[i])], hi=0)

    # 三个集合分别严格配平，所有异常记录恰好使用一次。
    constraint([(external_neg, 1), (x, -pos)], 0, 0)
    constraint([(internal_neg, 1), (internal, -1)], 0, 0)
    constraint([(train_neg, 1), (internal, 1), (x, pos)], pos.sum(), pos.sum())
    for j, zone in enumerate((*ZONES, None)):
        idx = np.arange(n) if zone is None else np.flatnonzero(zones == zone)
        if zone is not None:
            constraint([(x[idx], 1)], lo=1)
            constraint([(y[idx], 1)], lo=1)
        target = pos[idx].sum() / 5
        for k, (variables, weights) in enumerate(
            ((x[idx], pos[idx]), (internal[idx], 1))
        ):
            deviation = 6 * n + 2 * j + k
            cost[deviation] = 10 if zone is None else 1
            constraint([(variables, weights), (deviation, -1)], hi=target)
            constraint([(variables, weights), (deviation, 1)], lo=target)

    matrix = coo_matrix((data, (rows, cols)), shape=(len(lower), size)).tocsc()
    bounds = np.full(size, np.inf)
    bounds[: 2 * n] = 1
    result = milp(
        cost,
        integrality=np.arange(size) < 6 * n,
        bounds=Bounds(0, bounds),
        constraints=LinearConstraint(matrix, lower, upper),
        options={"time_limit": 60},
    )
    if result.x is None:
        raise ValueError(
            f"未找到满足医院隔离、四区覆盖及正负均衡的划分。{result.message}"
        )
    if not result.success:
        console.print("求解达到限制，使用已找到的可行划分。")
    values = np.rint(result.x).astype(int)
    external = pos * values[x]
    positives = np.column_stack(
        (pos - external - values[internal], values[internal], external)
    )
    negatives = np.column_stack(
        (values[train_neg], values[internal_neg], values[external_neg])
    )
    return positives, negatives


def proportional(total, capacities):
    if total == 0:
        return np.zeros_like(capacities)
    cumulative = np.rint(capacities.cumsum() * total / capacities.sum()).astype(int)
    return np.diff(cumulative, prepend=0)


def redistribute(positive, negative, capacity):
    """优先同院配平，固定求解器分给各集合的样本数。"""
    for columns in ([0, 1], [2]):
        active = (positive + negative)[:, columns].sum(axis=1) > 0
        p = positive[active][:, columns].sum(axis=1)
        cap = capacity[active]
        minimum = np.maximum(len(columns) - p, 0)
        q = np.clip(p, minimum, cap)
        delta = negative[active][:, columns].sum() - q.sum()
        q += np.sign(delta) * proportional(
            abs(delta), cap - q if delta > 0 else q - minimum
        )
        if len(columns) == 1:
            negative[active, 2] = q
            continue
        ip = proportional(positive[:, 1].sum(), p)
        iq = proportional(negative[:, 1].sum(), q)
        # 小医院取整后若无法同时覆盖两个集合，保留求解器的可行配额。
        if np.all((ip + iq > 0) & (ip + iq < p + q)):
            positive[active, :2] = np.column_stack((p - ip, ip))
            negative[active, :2] = np.column_stack((q - iq, iq))


def classify(frame):
    value, low, high = (frame[field].astype(float) for field in RAW_VALUE_FIELDS)
    abnormal = (value < low) | (value > high)
    valid = abnormal | value.between(low, high)
    return abnormal, valid


@contextmanager
def atomic_output(path):
    """只在写入完成后发布文件，中断留下的 .part 不参与恢复。"""
    partial = path.with_name(path.name + ".part")
    yield partial
    partial.replace(path)


def save_frame(frame, path):
    with atomic_output(path) as partial:
        frame.to_parquet(partial, engine="pyarrow", index=False, compression="zstd")
    console.print(f"已保存 {path.name}，{len(frame):,} 行")


def split_rows(frame, seed, checkpoint=None):
    abnormal, valid = classify(frame)
    console.print(f"无法判定的记录 {len(frame)-valid.sum():,} 行")
    if not abnormal.any():
        raise ValueError("没有可判定的异常记录，无法配平")
    samples = frame.loc[valid].copy()
    samples["label"] = abnormal[valid].astype("int8")
    groups = samples.groupby(["economic_zone", "hospid"], sort=True)
    counts = (
        groups["label"]
        .value_counts()
        .unstack(fill_value=0)
        .reindex(columns=[0, 1], fill_value=0)
    )
    for zone in ZONES:
        part = counts[counts.index.get_level_values(0) == zone]
        console.print(
            f"{zone} {len(part)} 家医院，异常 {part[1].sum():,}，正常 {part[0].sum():,}"
        )
    if counts[0].sum() < counts[1].sum():
        raise ValueError("正常样本不足，无法保留全部异常并按 1:1 无放回配平")
    if any((counts.index.get_level_values(0) == z).sum() < 2 for z in ZONES):
        raise ValueError("每个经济区至少需要两家有可判定记录的医院")
    quotas = checkpoint / "quotas.npz" if checkpoint else None
    if quotas and quotas.exists():
        console.print("复用医院划分和抽样配额")
        with np.load(quotas) as saved:
            positives, negatives = saved["positive"], saved["negative"]
    else:
        positives, negatives = allocate(counts)
        redistribute(positives, negatives, counts[0].to_numpy())
        if quotas:
            with atomic_output(quotas) as partial, partial.open("wb") as handle:
                np.savez(handle, positive=positives, negative=negatives)
    rng = np.random.default_rng(seed)
    labels = samples["label"].to_numpy()
    assignment = np.full(len(samples), -1, dtype=int)
    for i, key in enumerate(counts.index):
        indices = groups.indices[key]
        for label, quotas in ((1, positives[i]), (0, negatives[i])):
            pool = indices[labels[indices] == label]
            rng.shuffle(pool)
            assignment[pool[: quotas.sum()]] = np.repeat(np.arange(3), quotas)
    selected = assignment >= 0
    output = samples.iloc[selected].copy()
    output["split"] = np.asarray(SPLITS)[assignment[selected]]
    if output["label"].sum() != abnormal.sum():
        raise RuntimeError("划分后异常样本数量不一致")
    for name in SPLITS:
        subset = output[output.split == name]
        npos = int(subset.label.sum())
        if set(subset.economic_zone) != set(ZONES) or 2 * npos != len(subset):
            raise RuntimeError(f"{name} 经济区覆盖或正负配平失败")
        console.print(
            f"{name} 异常 {npos:,}，正常 {len(subset)-npos:,}，占比 {len(subset)/len(output):.2%}"
        )
    train, internal, external = (
        set(output.loc[output.split == s, "hospid"]) for s in SPLITS
    )
    if train != internal or train & external:
        raise RuntimeError("训练、内部验证和外部验证医院分组不符合要求")
    return output


def read_batches(conn, sql):
    batches = [
        pd.DataFrame.from_records(rows) for rows in iter_mysql_batches(conn, sql, 10000)
    ]
    return pd.concat(batches, ignore_index=True) if batches else pd.DataFrame()


def read_lab(conn, database, item):
    source = f"`{database}`.`{item.table}`"
    check = f"""
        SELECT a.hospid, MIN(a.hospname) AS hospname, COUNT(*) AS affected_rows
        FROM {source} a LEFT JOIN datas.hospital h ON h.hospid = a.hospid
        WHERE h.economic_zone IS NULL OR h.economic_zone = ''
        GROUP BY a.hospid ORDER BY affected_rows DESC
    """
    with conn.cursor() as cursor:
        cursor.execute(check)
        missing = cursor.fetchall()
    if missing:
        for row in missing:
            console.print(row)
        raise ValueError(
            "请先补充 datas.hospital 中的医院及经济区，空 hospid 请在指标表中修正"
        )

    sql = f"""
        SELECT TRIM(a.uid) AS uid, TRIM(a.id) AS id, a.hospid, a.usex, a.examage, h.economic_zone,
               a.itemresult, a.normallowvalue, a.normalhighvalue
        FROM {source} a
        LEFT JOIN datas.hospital h ON h.hospid = a.hospid
        ORDER BY TRIM(a.uid), TRIM(a.id)
    """
    frame = read_batches(conn, sql)
    if frame.empty:
        raise ValueError(f"{item.table} 为空")
    return frame


def attach_images(conn, frame, image_table):
    image_db, image_name = image_table.split(".")
    # 分别读取两个库，避免跨库字符集或排序规则影响复合键匹配。
    images = read_batches(
        conn,
        f"""
        SELECT TRIM(uid) AS uid, TRIM(id) AS id, image_path_1, image_path_2
        FROM `{image_db}`.`{image_name}`
    """,
    )
    if images.empty:
        images = pd.DataFrame(columns=["uid", "id", "image_path_1", "image_path_2"])
    return frame.merge(
        images,
        on=["uid", "id"],
        how="left",
        validate="one_to_one",
        indicator="image_match",
        sort=False,
    )


def prepare_images(frame, directory, ignore_missing_images=False):
    paths = frame[["image_path_1", "image_path_2"]]
    empty = paths.apply(lambda col: col.astype("string").fillna("").str.strip().eq(""))
    missing = empty.any(axis=1)
    path = directory.with_name(f"{directory.name}_missing_images.csv")
    if missing.any():
        abnormal, valid = classify(frame.loc[missing])
        report = frame.loc[missing, ["uid", "id", "hospid"]].copy()
        report["reason"] = np.select(
            [
                frame.loc[missing, "image_match"].eq("left_only"),
                empty.loc[missing].all(axis=1),
                empty.loc[missing, "image_path_1"].to_numpy(dtype=bool),
            ],
            ["unmatched", "both_paths_empty", "image_path_1_empty"],
            default="image_path_2_empty",
        )
        report["label"] = abnormal.astype("Int8").where(valid)
        stop = abnormal.any() and not ignore_missing_images
        report["action"] = "stopped" if stop else "excluded"
        with atomic_output(path) as partial:
            report.to_csv(partial, index=False)
        console.print(
            f"图像缺失 {len(report):,}/{len(frame):,} 行，异常 {abnormal.sum():,} 行，明细 {path}"
        )
        console.print(report.reason.value_counts().to_dict())
        if stop:
            raise ValueError("异常记录缺少双眼路径，请补齐图像表后重试")
        console.print(
            f"已排除全部 {len(report):,} 条缺图记录，剩余 {len(frame)-len(report):,} 条参与后续筛选"
        )
        frame = frame.loc[~missing]
    elif path.exists():
        with atomic_output(path) as partial:
            pd.DataFrame(
                columns=["uid", "id", "hospid", "reason", "label", "action"]
            ).to_csv(partial, index=False)
        console.print(f"图像缺失 0 行，已更新 {path}")
    return frame


def run_item(database, item, image_table, directory, seed, ignore_missing_images=False):
    work = directory.parent / ".checkpoints" / directory.name
    config = dict(
        database=database,
        table=item.table,
        image_table=image_table,
        output_field=item.output_field,
        seed=seed,
    )
    settings = work / "config.json"
    ready = work / "ready.parquet"
    mode_changed = False
    if settings.exists():
        saved = json.loads(settings.read_text(encoding="utf-8"))
        # 图像检查未通过时，已有的指标数据与缺图策略无关。
        mode_changed = (
            saved.pop("ignore_missing_images", False) != ignore_missing_images
        )
        if saved != config or (mode_changed and ready.exists()):
            raise ValueError(f"{work} 的参数与本次不同，请指定新的输出目录")
        if all((directory / f"{mode}.parquet").is_file() for mode in ("binary", "raw")):
            console.print(f"已完成，跳过 {directory}")
            return
    if directory.exists():
        raise FileExistsError(f"{directory} 已存在，请指定新的输出目录")
    if not settings.exists() or mode_changed:
        config["ignore_missing_images"] = ignore_missing_images
        work.mkdir(parents=True, exist_ok=True)
        with atomic_output(settings) as partial:
            partial.write_text(json.dumps(config, indent=2), encoding="utf-8")

    lab = work / "lab.parquet"
    split = work / "selected.parquet"
    if split.exists():
        console.print("复用已划分样本")
        selected = pd.read_parquet(split)
    else:
        if ready.exists():
            console.print("复用已关联并检查图像的样本")
            frame = pd.read_parquet(ready)
        else:
            with closing(_connect_mysql()) as conn:
                if lab.exists():
                    console.print("复用指标和医院数据，重新读取图像表")
                    frame = pd.read_parquet(lab)
                else:
                    frame = read_lab(conn, database, item)
                    save_frame(frame, lab)
                frame = attach_images(conn, frame, image_table)
            frame = prepare_images(frame, directory, ignore_missing_images)
            save_frame(frame, ready)
        selected = split_rows(frame, seed, work).rename(
            columns={"label": item.output_field}
        )
        save_frame(selected, split)

    pending = work / "pending"
    pending.mkdir(exist_ok=True)
    for mode in ("binary", "raw"):
        path = pending / f"{mode}.parquet"
        if path.exists():
            console.print(f"复用 {path.name}")
            continue
        schema = build_parquet_schema([item], mode)
        table = pa.Table.from_pandas(
            selected[schema.names], schema=schema, preserve_index=False
        ).replace_schema_metadata()
        with atomic_output(path) as partial:
            pq.write_table(table, partial, compression="zstd")
    pending.rename(directory)
    console.print(f"已导出 {directory}，每个文件 {len(selected):,} 行")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default="datas_900k")
    parser.add_argument(
        "--item",
        type=parse_item_mapping,
        action="append",
        required=True,
        help="指标表=标签列，可重复指定",
    )
    parser.add_argument(
        "--image-table",
        required=True,
        action="append",
        help="库名.表名，多个图像表按 --item 的顺序重复传入，单个表供所有指标共用",
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument(
        "--ignore-missing-images",
        action="store_true",
        help="排除任一眼图像路径缺失的记录（含异常样本），保留控制台统计和 CSV 明细",
    )
    args = parser.parse_args()
    _validate_identifier(args.database, "数据库名")
    if len(args.image_table) == 1:
        args.image_table *= len(args.item)
    if len(args.image_table) != len(args.item):
        parser.error("--image-table 数量应为 1 或与 --item 数量相同")
    for image_table in args.image_table:
        if image_table.count(".") != 1:
            parser.error("--image-table 需要库名.表名")
        for name in image_table.split("."):
            _validate_identifier(name, "图像库表名")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    failed = False
    for item, image_table in zip(args.item, args.image_table):
        directory = args.output_dir / item.output_field
        console.print(f"处理 {args.database}.{item.table}，图像表 {image_table}")
        try:
            if item.output_field in BASE_FIELDS + RAW_VALUE_FIELDS + [
                "split",
                "economic_zone",
            ]:
                raise ValueError("标签列与基础字段冲突")
            run_item(
                args.database,
                item,
                image_table,
                directory,
                args.seed,
                args.ignore_missing_images,
            )
        except Exception as exc:
            console.print(f"{item.table} 导出失败，{exc}", style="red", markup=False)
            failed = True
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
