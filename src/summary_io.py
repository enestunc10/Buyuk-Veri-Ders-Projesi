"""Yerel, küçük SQL ve graf sonuçlarını Windows'ta atomik yayımla."""
from pathlib import Path
import os
import tempfile


def write_summary(frame, path):
    if os.name != "nt":
        frame.coalesce(1).write.mode("overwrite").parquet(str(path))
        return
    import pyarrow as pa
    import pyarrow.parquet as pq
    from pyspark.sql.pandas.types import to_arrow_schema

    rows = frame.limit(100001).collect()
    if len(rows) > 100000:
        raise ValueError("Yalnızca küçük özet tabloları için kullanın.")
    table = pa.Table.from_pylist([row.asDict() for row in rows], schema=to_arrow_schema(frame.schema))
    folder = Path(path)
    folder.mkdir(exist_ok=True, parents=True)
    parts = list(folder.glob("part-*.parquet"))
    if len(parts) > 1:
        raise ValueError(f"Beklenmeyen çok parçalı sonuç klasörü: {folder}")
    target = parts[0] if parts else folder / "part-00000.parquet"
    with tempfile.NamedTemporaryFile(dir=folder, suffix=".tmp", delete=False) as stream:
        tmp = Path(stream.name)
    try:
        pq.write_table(table, tmp)
        if not pq.read_table(tmp).equals(table):
            raise ValueError(f"Parquet doğrulanamadı: {target}")
        tmp.replace(target)
        target.with_name("." + target.name + ".crc").unlink(missing_ok=True)
    finally:
        tmp.unlink(missing_ok=True)
