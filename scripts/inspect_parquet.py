"""巡检工具：直接读取某个街道的现行 Parquet，打印明细与 schema。

用法：
  python -I scripts/inspect_parquet.py <parquet_dir> <street.parquet 文件名>
示例：
  python -I scripts/inspect_parquet.py /data/parquet 朝阳门街道__v3.parquet
"""
import sys

import pyarrow.parquet as pq


def main() -> int:
    if len(sys.argv) != 3:
        print(__doc__)
        return 2
    path = f"{sys.argv[1].rstrip('/')}/{sys.argv[2]}"
    table = pq.read_table(path)
    print(f"文件: {path}")
    print(f"行数: {table.num_rows}")
    print("schema:")
    for field in table.schema:
        print(f"  - {field.name}: {field.type}")
    print("明细:")
    for row in table.to_pylist():
        print(" ", row)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
