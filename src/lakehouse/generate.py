"""Deterministic synthetic e-commerce generator with intentional data edge cases."""

from __future__ import annotations

import argparse
import csv
import json
import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

PRODUCTS: tuple[tuple[str, str, float], ...] = (
    ("prod_001", "electronics", 299.99),
    ("prod_002", "electronics", 79.50),
    ("prod_003", "electronics", 149.00),
    ("prod_004", "apparel", 45.00),
    ("prod_005", "apparel", 89.90),
    ("prod_006", "apparel", 32.50),
    ("prod_007", "home", 120.00),
    ("prod_008", "home", 54.00),
    ("prod_009", "home", 210.00),
    ("prod_010", "beauty", 28.00),
    ("prod_011", "beauty", 64.50),
    ("prod_012", "beauty", 19.99),
)

EVENT_TYPES = ("page_view", "add_to_cart", "checkout_start", "purchase")
DEVICES = ("desktop", "mobile", "tablet")
COUNTRIES = ("US", "GB", "DE", "SG", "ID", "AU")
PROMO_CODES = ("WELCOME10", "SPRING15", "SAVE20", "LOYALTY5")

ORDER_CSV_FIELDS = [
    "order_id",
    "order_ts",
    "updated_at",
    "user_id",
    "product_id",
    "quantity",
    "unit_price",
    "currency",
    "status",
    "promo_code",
    "customer_email",
    "shipping_country",
]


@dataclass(frozen=True)
class GenerationStats:
    partitions: list[str]
    event_rows_written: int
    order_rows_written: int
    event_duplicates_injected: int
    order_duplicates_injected: int
    late_events_injected: int
    late_orders_injected: int
    invalid_events_injected: int
    invalid_orders_injected: int


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _random_ts_on_date(rng: random.Random, target_date: date) -> datetime:
    second = rng.randint(0, 86399)
    return datetime.combine(target_date, time.min, tzinfo=UTC) + timedelta(seconds=second)


def generate_dataset(
    *,
    output_dir: Path,
    end_date: date = date(2026, 3, 10),
    days: int = 5,
    seed: int = 42,
    events_per_day: int = 120,
    orders_per_day: int = 35,
) -> GenerationStats:
    """Generate seeded JSONL events and CSV orders partitioned by ingestion date dt=YYYY-MM-DD."""
    if days < 1:
        raise ValueError("days must be >= 1")

    rng = random.Random(seed)
    users = [f"user_{i:04d}" for i in range(1, 61)]
    user_countries = {u: rng.choice(COUNTRIES) for u in users}

    start_date = end_date - timedelta(days=days - 1)
    dates = [start_date + timedelta(days=i) for i in range(days)]

    prior_events: list[dict[str, object]] = []
    prior_orders: list[dict[str, object]] = []

    event_seq = 1
    order_seq = 1
    event_rows_written = 0
    order_rows_written = 0
    event_dups = 0
    order_dups = 0
    late_events = 0
    late_orders = 0
    invalid_events = 0
    invalid_orders = 0

    for day_idx, ingest_date in enumerate(dates):
        dt_str = ingest_date.isoformat()
        events_path = output_dir / "events" / f"dt={dt_str}" / "events.jsonl"
        orders_path = output_dir / "orders" / f"dt={dt_str}" / "orders.csv"
        events_path.parent.mkdir(parents=True, exist_ok=True)
        orders_path.parent.mkdir(parents=True, exist_ok=True)

        daily_events: list[dict[str, object]] = []
        daily_orders: list[dict[str, object]] = []

        # Base valid events with realistic funnel skew.
        for _ in range(events_per_day):
            user_id = rng.choice(users)
            product_id, category, _ = rng.choice(PRODUCTS)
            event_type = rng.choices(EVENT_TYPES, weights=[50, 25, 15, 10], k=1)[0]
            event_ts = _random_ts_on_date(rng, ingest_date)
            ingested_ts = event_ts + timedelta(seconds=rng.randint(5, 300))
            country = None if rng.random() < 0.08 else user_countries[user_id]
            event = {
                "event_id": f"evt_{event_seq:06d}",
                "event_ts": _iso_utc(event_ts),
                "ingested_at": _iso_utc(ingested_ts),
                "user_id": user_id,
                "session_id": f"sess_{day_idx}_{rng.randint(1, 40):03d}",
                "event_type": event_type,
                "product_id": product_id,
                "category": category,
                "device": rng.choices(DEVICES, weights=[45, 45, 10], k=1)[0],
                "country": country,
                "page_url": f"https://shop.example.com/{category}/{product_id}",
            }
            event_seq += 1
            daily_events.append(event)

        # Base valid orders.
        for _ in range(orders_per_day):
            user_id = rng.choice(users)
            product_id, _, base_price = rng.choice(PRODUCTS)
            order_ts = _random_ts_on_date(rng, ingest_date)
            updated_ts = order_ts + timedelta(seconds=rng.randint(10, 600))
            price = round(base_price * rng.uniform(0.95, 1.05), 2)
            status = rng.choices(["completed", "cancelled", "refunded"], weights=[80, 12, 8], k=1)[
                0
            ]
            promo = rng.choice(PROMO_CODES) if rng.random() < 0.25 else None
            email = None if rng.random() < 0.10 else f"{user_id}@example.com"
            ship_country = None if rng.random() < 0.05 else user_countries[user_id]
            order = {
                "order_id": f"ord_{order_seq:06d}",
                "order_ts": _iso_utc(order_ts),
                "updated_at": _iso_utc(updated_ts),
                "user_id": user_id,
                "product_id": product_id,
                "quantity": rng.randint(1, 4),
                "unit_price": f"{price:.2f}",
                "currency": "usd" if rng.random() < 0.15 else "USD",
                "status": status,
                "promo_code": promo,
                "customer_email": email,
                "shipping_country": ship_country,
            }
            order_seq += 1
            daily_orders.append(order)

        # Edge case 1: Late-arriving records (business date 1-3 days before ingestion partition).
        if day_idx > 0:
            max_lag = min(3, day_idx)
            for _ in range(4):
                lag = rng.randint(1, max_lag)
                event_ts = _random_ts_on_date(rng, ingest_date - timedelta(days=lag))
                ingested_ts = _random_ts_on_date(rng, ingest_date)
                user_id = rng.choice(users)
                product_id, category, _ = rng.choice(PRODUCTS)
                daily_events.append(
                    {
                        "event_id": f"evt_{event_seq:06d}",
                        "event_ts": _iso_utc(event_ts),
                        "ingested_at": _iso_utc(ingested_ts),
                        "user_id": user_id,
                        "session_id": f"sess_late_{day_idx}_{rng.randint(1, 10):02d}",
                        "event_type": rng.choice(EVENT_TYPES),
                        "product_id": product_id,
                        "category": category,
                        "device": rng.choice(DEVICES),
                        "country": user_countries[user_id],
                        "page_url": f"https://shop.example.com/{category}/{product_id}",
                    }
                )
                event_seq += 1
                late_events += 1

            for _ in range(2):
                lag = rng.randint(1, max_lag)
                order_ts = _random_ts_on_date(rng, ingest_date - timedelta(days=lag))
                updated_ts = _random_ts_on_date(rng, ingest_date)
                user_id = rng.choice(users)
                product_id, _, base_price = rng.choice(PRODUCTS)
                daily_orders.append(
                    {
                        "order_id": f"ord_{order_seq:06d}",
                        "order_ts": _iso_utc(order_ts),
                        "updated_at": _iso_utc(updated_ts),
                        "user_id": user_id,
                        "product_id": product_id,
                        "quantity": rng.randint(1, 2),
                        "unit_price": f"{base_price:.2f}",
                        "currency": "USD",
                        "status": "completed",
                        "promo_code": None,
                        "customer_email": f"{user_id}@example.com",
                        "shipping_country": user_countries[user_id],
                    }
                )
                order_seq += 1
                late_orders += 1

        # Edge case 2: Duplicates (replayed events & order status updates with newer updated_at).
        dup_event_pool = daily_events[:3] + (prior_events[-3:] if prior_events else [])
        for src in dup_event_pool:
            replay = dict(src)
            replay_ts = datetime.fromisoformat(str(src["ingested_at"]).replace("Z", "+00:00"))
            replay["ingested_at"] = _iso_utc(replay_ts + timedelta(hours=rng.randint(1, 12)))
            daily_events.append(replay)
            event_dups += 1

        dup_order_pool = daily_orders[:2] + (prior_orders[-2:] if prior_orders else [])
        for src in dup_order_pool:
            updated = dict(src)
            orig_updated = datetime.fromisoformat(str(src["updated_at"]).replace("Z", "+00:00"))
            updated["updated_at"] = _iso_utc(orig_updated + timedelta(hours=rng.randint(2, 24)))
            if src["status"] == "completed":
                updated["status"] = "refunded"
            daily_orders.append(updated)
            order_dups += 1

        # Save valid rows before injecting malformed records.
        prior_events.extend(daily_events[:events_per_day])
        prior_orders.extend(daily_orders[:orders_per_day])

        # Edge case 3: Malformed / invalid rows routed to quarantine during ETL.
        sample_ts = _iso_utc(_random_ts_on_date(rng, ingest_date))
        daily_events.extend(
            [
                {
                    "event_id": None,
                    "event_ts": sample_ts,
                    "ingested_at": sample_ts,
                    "user_id": "user_0001",
                    "session_id": "sess_bad",
                    "event_type": "page_view",
                    "product_id": "prod_001",
                    "category": "electronics",
                    "device": "desktop",
                    "country": "US",
                    "page_url": "https://shop.example.com/bad",
                },
                {
                    "event_id": f"evt_bad_{day_idx:02d}",
                    "event_ts": sample_ts,
                    "ingested_at": sample_ts,
                    "user_id": "user_0002",
                    "session_id": "sess_bad",
                    "event_type": "unknown_action",
                    "product_id": "prod_001",
                    "category": "electronics",
                    "device": "mobile",
                    "country": "US",
                    "page_url": "https://shop.example.com/bad",
                },
            ]
        )
        invalid_events += 2

        daily_orders.extend(
            [
                {
                    "order_id": "",
                    "order_ts": sample_ts,
                    "updated_at": sample_ts,
                    "user_id": "user_0001",
                    "product_id": "prod_001",
                    "quantity": "1",
                    "unit_price": "25.00",
                    "currency": "USD",
                    "status": "completed",
                    "promo_code": "",
                    "customer_email": "",
                    "shipping_country": "US",
                },
                {
                    "order_id": f"ord_bad_{day_idx:02d}",
                    "order_ts": sample_ts,
                    "updated_at": sample_ts,
                    "user_id": "user_0002",
                    "product_id": "prod_002",
                    "quantity": "-2",
                    "unit_price": "40.00",
                    "currency": "USD",
                    "status": "completed",
                    "promo_code": "",
                    "customer_email": "bad@example.com",
                    "shipping_country": "US",
                },
            ]
        )
        invalid_orders += 2

        rng.shuffle(daily_events)
        rng.shuffle(daily_orders)

        with events_path.open("w", encoding="utf-8", newline="\n") as f:
            for row in daily_events:
                f.write(json.dumps(row, sort_keys=True) + "\n")
        event_rows_written += len(daily_events)

        with orders_path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=ORDER_CSV_FIELDS)
            writer.writeheader()
            for row in daily_orders:
                writer.writerow({k: ("" if v is None else v) for k, v in row.items()})
        order_rows_written += len(daily_orders)

    return GenerationStats(
        partitions=[d.isoformat() for d in dates],
        event_rows_written=event_rows_written,
        order_rows_written=order_rows_written,
        event_duplicates_injected=event_dups,
        order_duplicates_injected=order_dups,
        late_events_injected=late_events,
        late_orders_injected=late_orders,
        invalid_events_injected=invalid_events,
        invalid_orders_injected=invalid_orders,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic e-commerce raw data.")
    parser.add_argument("--output-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--end-date", type=date.fromisoformat, default=date(2026, 3, 10))
    parser.add_argument("--days", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--events-per-day", type=int, default=120)
    parser.add_argument("--orders-per-day", type=int, default=35)
    args = parser.parse_args()

    stats = generate_dataset(
        output_dir=args.output_dir,
        end_date=args.end_date,
        days=args.days,
        seed=args.seed,
        events_per_day=args.events_per_day,
        orders_per_day=args.orders_per_day,
    )
    print(json.dumps(stats.__dict__, indent=2))


if __name__ == "__main__":
    main()
