"""Chặn fixture quá lớn, cột thiếu hoặc thời gian đảo trước khi staging A."""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timedelta, timezone
from pathlib import Path

FIELDS = ["event_time", "event_type", "product_id", "category_id",
          "category_code", "brand", "price", "user_id", "user_session"]
MAX_BYTES = 16 * 1024 * 1024
MAX_ROWS = 10_000


def validate(path: Path) -> int:
    if path.suffix.lower() != ".csv" or not path.is_file() or not 0 < path.stat().st_size <= MAX_BYTES:
        raise ValueError("SMOKE_CSV phải là một tệp .csv không rỗng, tối đa 16 MiB")
    first = old = None
    with path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames != FIELDS:
            raise ValueError("header fixture phải có đúng 9 cột, đúng thứ tự REES46")
        count = 0
        for count, row in enumerate(reader, start=1):
            if count > MAX_ROWS or None in row or None in row.values():
                raise ValueError(f"fixture tối đa {MAX_ROWS} dòng và phải đủ cột; dòng {count}")
            raw = row["event_time"]
            try:
                seen = datetime.strptime(raw, "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)
            except ValueError as exc:
                raise ValueError(f"event_time phải đúng định dạng REES46 UTC; dòng {count}") from exc
            if old is not None and seen < old:
                raise ValueError(f"fixture phải sắp theo event_time tăng dần; dòng {count}")
            if first is None:
                first = seen
            if seen - first > timedelta(hours=2):
                raise ValueError("fixture chỉ được phủ tối đa 2 giờ cho smoke Kafka")
            old = seen
    if count == 0:
        raise ValueError("fixture không có dòng dữ liệu")
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    args = parser.parse_args()
    try:
        count = validate(args.file)
    except (OSError, ValueError, csv.Error) as exc:
        parser.error(str(exc))
    print(f"Fixture A: {count} dòng đã qua kiểm tra header/thời gian/kích thước.")


if __name__ == "__main__":
    main()
