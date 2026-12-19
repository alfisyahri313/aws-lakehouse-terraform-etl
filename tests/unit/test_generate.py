from __future__ import annotations

from datetime import date
from pathlib import Path

from lakehouse.generate import generate_dataset


def test_generator_is_deterministic(tmp_path: Path) -> None:
    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"

    stats_a = generate_dataset(output_dir=dir_a, end_date=date(2026, 3, 10), days=3, seed=123)
    stats_b = generate_dataset(output_dir=dir_b, end_date=date(2026, 3, 10), days=3, seed=123)

    assert stats_a == stats_b

    files_a = sorted(p.relative_to(dir_a) for p in dir_a.rglob("*") if p.is_file())
    files_b = sorted(p.relative_to(dir_b) for p in dir_b.rglob("*") if p.is_file())
    assert files_a == files_b

    for rel in files_a:
        assert (dir_a / rel).read_bytes() == (dir_b / rel).read_bytes()


def test_generator_injects_all_edge_cases(tmp_path: Path) -> None:
    stats = generate_dataset(
        output_dir=tmp_path,
        end_date=date(2026, 3, 10),
        days=4,
        seed=42,
        events_per_day=50,
        orders_per_day=20,
    )

    assert stats.partitions == ["2026-03-07", "2026-03-08", "2026-03-09", "2026-03-10"]
    assert stats.event_duplicates_injected > 0
    assert stats.order_duplicates_injected > 0
    assert stats.late_events_injected > 0
    assert stats.late_orders_injected > 0
    assert stats.invalid_events_injected == 8
    assert stats.invalid_orders_injected == 8

    for dt in stats.partitions:
        assert (tmp_path / "events" / f"dt={dt}" / "events.jsonl").is_file()
        assert (tmp_path / "orders" / f"dt={dt}" / "orders.csv").is_file()
