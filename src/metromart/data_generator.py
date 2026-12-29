"""Synthetic data generator for MetroMart (100% fake data, zero real PII or credentials)."""

from __future__ import annotations

import csv
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


CITIES = [
    "Bengaluru", "Mumbai", "Delhi", "Hyderabad", "Pune",
    "Chennai", "Kolkata", "Ahmedabad", "Jaipur", "Kochi",
]
SEGMENTS_RAW = ["BRONZE", "bronze", "Standard", "SILVER", "silver", "GOLD", "vip", "PLATINUM", "Enterprise"]
CHANNELS_RAW = [
    "WEB", "web", "Website", "online",
    "MOBILE_APP", "mobile", "Mobile App", "app", "ios", "android",
    "STORE", "store", "POS", "Physical Store",
    "PARTNER", "delivery_partner", "marketplace",
]
ORDER_STATUSES_RAW = ["PLACED", "new", "CONFIRMED", "paid", "SHIPPED", "dispatched", "DELIVERED", "complete", "CANCELLED", "canceled", "RETURNED"]
PAYMENT_STATUSES_RAW = ["CAPTURED", "success", "paid", "PENDING", "processing", "FAILED", "declined", "REFUNDED"]
PAYMENT_METHODS_RAW = ["CARD", "credit_card", "debit_card", "UPI", "upi", "NET_BANKING", "netbanking", "WALLET", "COD", "cash"]
INVENTORY_TYPES_RAW = ["RESTOCK", "inbound", "SALE", "sold", "RETURN", "ADJUSTMENT", "adj", "DAMAGE", "shrinkage"]
DELIVERY_STATUSES_RAW = ["PICKED_UP", "picked up", "IN_TRANSIT", "transit", "OUT_FOR_DELIVERY", "ofd", "DELIVERED", "DELAYED", "FAILED_ATTEMPT", "RTO"]
LOCATIONS = [f"LOC-{c[:3].upper()}-{i:02d}" for c in CITIES[:6] for i in (1, 2)]

PRODUCT_CATALOG = [
    {"product_id": f"PRD-{i:04d}", "base_price": round(random.Random(1000 + i).uniform(12.0, 480.0), 2)}
    for i in range(1, 121)
]


def _format_mixed_timestamp(dt: datetime, rng: random.Random) -> str:
    """Emit inconsistent timestamp formats simulating heterogeneous retail source systems."""
    choice = rng.random()
    if choice < 0.45:
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    if choice < 0.70:
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    if choice < 0.85:
        return dt.strftime("%d/%m/%Y %H:%M")
    return dt.strftime("%Y/%m/%d %H:%M:%S")


def generate_all_synthetic_data(landing_dir: Path, cfg: dict[str, Any]) -> dict[str, Any]:
    """Generate all 6 required synthetic datasets deterministically."""
    landing_dir.mkdir(parents=True, exist_ok=True)
    sc = cfg["synthetic_data"]
    rng = random.Random(int(sc.get("seed", 42)))

    ref_date = datetime.fromisoformat(sc["reference_date"]).replace(tzinfo=timezone.utc)
    days_span = int(sc["days_span"])
    num_customers = int(sc["num_customers"])
    num_products = int(sc["num_products"])
    num_orders = int(sc["num_orders"])
    num_stream = int(sc["num_stream_events"])
    dup_rate = float(sc["duplicate_rate"])
    bad_rate = float(sc["bad_record_rate"])
    late_rate = float(sc["late_event_rate"])

    products = PRODUCT_CATALOG[:num_products]

    # 1. customer_master.csv (sensitive synthetic email @example.com)
    customers_path = landing_dir / "customer_master.csv"
    customer_ids: list[str] = []
    with customers_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["customer_id", "city", "customer_segment", "email"])
        for i in range(1, num_customers + 1):
            cid = f"CUST-{i:05d}"
            customer_ids.append(cid)
            city = rng.choice(CITIES)
            seg = rng.choice(SEGMENTS_RAW)
            email = f"synthetic.user.{i:05d}@example.com"
            if rng.random() < 0.004:
                # Bad record: blank customer_id
                writer.writerow(["", city, seg, email])
            else:
                writer.writerow([cid, city, seg, email])
        # Duplicate rows
        for i in range(1, 26):
            writer.writerow([f"CUST-{i:05d}", rng.choice(CITIES), "GOLD", f"synthetic.user.{i:05d}@example.com"])

    # 2. orders_batch.csv (target 20,000+ rows; generating 25,000 base + dupes + bad records)
    orders_path = landing_dir / "orders_batch.csv"
    valid_orders_ref: list[dict[str, Any]] = []
    order_rows: list[list[Any]] = []
    start_dt = ref_date - timedelta(days=days_span)

    for i in range(1, num_orders + 1):
        oid = f"ORD-{i:06d}"
        cid = rng.choice(customer_ids)
        prod = rng.choice(products)
        pid = prod["product_id"]
        channel = rng.choice(CHANNELS_RAW)
        order_dt = start_dt + timedelta(seconds=rng.randint(0, days_span * 86400 - 1))
        qty = rng.choices([1, 2, 3, 4, 5, 8], weights=[40, 28, 15, 8, 6, 3])[0]
        unit_price = round(prod["base_price"] * rng.uniform(0.92, 1.08), 2)
        gross = round(qty * unit_price, 2)
        discount = round(gross * rng.choice([0.0, 0.0, 0.05, 0.10, 0.15, 0.20]), 2)
        status = rng.choices(
            ORDER_STATUSES_RAW,
            weights=[8, 5, 10, 8, 10, 6, 28, 12, 5, 3, 5],
        )[0]
        ts_str = _format_mixed_timestamp(order_dt, rng)
        order_rows.append([oid, cid, pid, channel, ts_str, qty, unit_price, discount, status])
        valid_orders_ref.append({
            "order_id": oid,
            "customer_id": cid,
            "product_id": pid,
            "order_dt": order_dt,
            "gross": gross,
            "net": round(gross - discount, 2),
            "status": status.upper(),
        })

    # Inject duplicate deliveries (same order_id, some updated later timestamp/status)
    num_dups = int(num_orders * dup_rate)
    for row in rng.sample(order_rows, num_dups):
        dup = row.copy()
        if rng.random() < 0.5:
            dup[8] = "DELIVERED"
            dup[4] = ref_date.strftime("%Y-%m-%dT%H:%M:%SZ")
        order_rows.append(dup)

    # Inject bad records (missing keys, invalid timestamps, negative qty, negative price, discount > gross, invalid status)
    num_bad = int(num_orders * bad_rate)
    for i in range(num_bad):
        kind = i % 6
        base_id = f"ORD-BAD-{i:05d}"
        ts_ok = ref_date.strftime("%Y-%m-%dT%H:%M:%SZ")
        if kind == 0:
            order_rows.append(["", "CUST-00001", "PRD-0001", "WEB", ts_ok, 2, 50.0, 0.0, "PLACED"])
        elif kind == 1:
            order_rows.append([base_id, "CUST-00001", "PRD-0001", "WEB", "not-a-date", 2, 50.0, 0.0, "PLACED"])
        elif kind == 2:
            order_rows.append([base_id, "CUST-00001", "PRD-0001", "WEB", ts_ok, -3, 50.0, 0.0, "PLACED"])
        elif kind == 3:
            order_rows.append([base_id, "CUST-00001", "PRD-0001", "WEB", ts_ok, 2, -25.0, 0.0, "PLACED"])
        elif kind == 4:
            order_rows.append([base_id, "CUST-00001", "PRD-0001", "WEB", ts_ok, 1, 20.0, 99.0, "PLACED"])
        else:
            order_rows.append([base_id, "CUST-00001", "PRD-0001", "UNKNOWN_CH", ts_ok, 2, 50.0, 5.0, "WEIRD_STATUS"])

    rng.shuffle(order_rows)
    with orders_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["order_id", "customer_id", "product_id", "channel", "order_timestamp", "quantity", "unit_price", "discount", "order_status"])
        writer.writerows(order_rows)

    # 3. payments_batch.csv (with intentional unpaid orders, unmatched payments, amount mismatches, dupes & bad rows)
    payments_path = landing_dir / "payments_batch.csv"
    payment_rows: list[list[Any]] = []
    pay_idx = 1
    for o in valid_orders_ref:
        # Leave ~5% of orders unpaid for reconciliation reporting
        if rng.random() < 0.05:
            continue
        pid = f"PAY-{pay_idx:06d}"
        pay_idx += 1
        pay_dt = o["order_dt"] + timedelta(minutes=rng.randint(1, 180))
        amount = o["net"]
        # Inject ~3% amount mismatches
        if rng.random() < 0.03:
            amount = round(max(amount + rng.uniform(-25.0, 25.0), 1.0), 2)
        p_status = rng.choices(PAYMENT_STATUSES_RAW, weights=[45, 18, 12, 6, 4, 5, 4, 6])[0]
        p_method = rng.choice(PAYMENT_METHODS_RAW)
        payment_rows.append([pid, o["order_id"], _format_mixed_timestamp(pay_dt, rng), amount, p_status, p_method])

    # Unmatched payments (orders that don't exist)
    for k in range(1, 201):
        pid = f"PAY-{pay_idx:06d}"
        pay_idx += 1
        dt = start_dt + timedelta(days=rng.randint(0, days_span - 1))
        payment_rows.append([pid, f"ORD-GHOST-{k:04d}", _format_mixed_timestamp(dt, rng), round(rng.uniform(20, 450), 2), "CAPTURED", "UPI"])

    # Duplicate payments
    for row in rng.sample(payment_rows, int(len(payment_rows) * 0.025)):
        payment_rows.append(row.copy())

    # Bad payment rows
    for i in range(180):
        kind = i % 3
        if kind == 0:
            payment_rows.append(["", "ORD-000001", ref_date.strftime("%Y-%m-%dT%H:%M:%SZ"), 100.0, "CAPTURED", "CARD"])
        elif kind == 1:
            payment_rows.append([f"PAY-BAD-{i:04d}", "ORD-000001", "invalid-ts", 100.0, "CAPTURED", "CARD"])
        else:
            payment_rows.append([f"PAY-BAD-{i:04d}", "ORD-000001", ref_date.strftime("%Y-%m-%dT%H:%M:%SZ"), -50.0, "CAPTURED", "CARD"])

    rng.shuffle(payment_rows)
    with payments_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["payment_id", "order_id", "payment_timestamp", "payment_amount", "payment_status", "payment_method"])
        writer.writerows(payment_rows)

    # 4. inventory_events.csv
    inventory_path = landing_dir / "inventory_events.csv"
    inv_rows: list[list[Any]] = []
    for i in range(1, 6001):
        eid = f"INV-{i:06d}"
        prod = rng.choice(products)["product_id"]
        loc = rng.choice(LOCATIONS)
        etype = rng.choices(INVENTORY_TYPES_RAW, weights=[20, 10, 28, 12, 10, 7, 5, 5, 3])[0]
        dt = start_dt + timedelta(seconds=rng.randint(0, days_span * 86400 - 1))
        if etype.upper() in ("RESTOCK", "INBOUND", "RETURN"):
            delta = rng.randint(5, 120)
        elif etype.upper() in ("SALE", "SOLD", "DAMAGE", "SHRINKAGE"):
            delta = -rng.randint(1, 45)
        else:
            delta = rng.randint(-10, 10)
        inv_rows.append([eid, prod, _format_mixed_timestamp(dt, rng), loc, delta, etype])
    # Duplicates + bad records
    inv_rows.extend([r.copy() for r in rng.sample(inv_rows, 150)])
    for i in range(60):
        inv_rows.append(["" if i % 2 == 0 else f"INV-BAD-{i}", "PRD-0001", "bad-date" if i % 2 else ref_date.strftime("%Y-%m-%dT%H:%M:%SZ"), "LOC-BEN-01", 5, "BOGUS_TYPE"])
    rng.shuffle(inv_rows)
    with inventory_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["event_id", "product_id", "event_timestamp", "location_id", "stock_change", "event_type"])
        writer.writerows(inv_rows)

    # 5. delivery_events.csv (leave ~12% of orders with no delivery event for ageing analysis)
    delivery_path = landing_dir / "delivery_events.csv"
    del_rows: list[list[Any]] = []
    del_idx = 1
    for o in rng.sample(valid_orders_ref, int(len(valid_orders_ref) * 0.88)):
        eid = f"DEL-{del_idx:06d}"
        del_idx += 1
        d_status = rng.choices(DELIVERY_STATUSES_RAW, weights=[6, 4, 8, 5, 8, 4, 48, 8, 5, 4])[0]
        delay_hours = rng.randint(2, 192) if d_status.upper() in ("DELAYED", "FAILED_ATTEMPT", "IN_TRANSIT", "TRANSIT") else rng.randint(1, 72)
        dt = min(o["order_dt"] + timedelta(hours=delay_hours), ref_date)
        del_rows.append([eid, o["order_id"], _format_mixed_timestamp(dt, rng), d_status, rng.choice(LOCATIONS)])
    del_rows.extend([r.copy() for r in rng.sample(del_rows, 250)])
    for i in range(80):
        del_rows.append([f"DEL-BAD-{i}" if i % 2 else "", "ORD-000001", "bad-ts" if i % 2 else ref_date.strftime("%Y-%m-%dT%H:%M:%SZ"), "LOST_IN_SPACE", "LOC-MUM-01"])
    rng.shuffle(del_rows)
    with delivery_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["event_id", "order_id", "event_timestamp", "delivery_status", "location_id"])
        writer.writerows(del_rows)

    # 6. stream_events.json (NDJSON Kinesis-style events: 6,000+ records with replays, late arrivals & bad JSON)
    stream_path = landing_dir / "stream_events.json"
    event_types = ["ORDER_CREATED", "ORDER_UPDATED", "ORDER_CANCELLED", "PAYMENT_CAPTURED", "PAYMENT_FAILED"]
    stream_base_dt = ref_date - timedelta(hours=6)
    lines: list[str] = []
    good_events: list[dict[str, Any]] = []

    for i in range(1, num_stream + 1):
        eid = f"EVT-{i:06d}"
        etype = rng.choices(event_types, weights=[36, 18, 6, 32, 8])[0]
        event_dt = stream_base_dt + timedelta(seconds=rng.randint(0, 6 * 3600 - 1))
        if rng.random() < late_rate:
            # Late-arriving event: arrived 3 to 14 hours after event_time
            ingest_dt = event_dt + timedelta(minutes=rng.randint(180, 840))
        else:
            ingest_dt = event_dt + timedelta(seconds=rng.randint(1, 120))
        order_ref = f"ORD-{rng.randint(1, num_orders):06d}"
        payload = {
            "order_id": order_ref,
            "customer_id": rng.choice(customer_ids),
            "channel": rng.choice(["WEB", "MOBILE_APP", "STORE", "PARTNER"]),
            "amount": round(rng.uniform(25.0, 950.0), 2),
            "currency": "INR",
            "payment_method": rng.choice(["CARD", "UPI", "NET_BANKING", "WALLET", "COD"]),
        }
        rec = {
            "event_id": eid,
            "event_type": etype,
            "event_time": event_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "ingestion_time": ingest_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "payload": payload,
        }
        good_events.append(rec)
        lines.append(json.dumps(rec))

    # Replay duplicates
    for rec in rng.sample(good_events, int(num_stream * 0.04)):
        lines.append(json.dumps(rec))

    # Malformed JSON, missing identifiers, invalid timestamps, unknown event types
    for i in range(120):
        kind = i % 4
        if kind == 0:
            lines.append(f'{{"event_id": "EVT-MAL-{i}", "broken_json": ')
        elif kind == 1:
            lines.append(json.dumps({
                "event_id": "",
                "event_type": "ORDER_CREATED",
                "event_time": ref_date.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "ingestion_time": ref_date.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "payload": {"order_id": "ORD-000001", "amount": 100.0},
            }))
        elif kind == 2:
            lines.append(json.dumps({
                "event_id": f"EVT-BADTS-{i}",
                "event_type": "PAYMENT_CAPTURED",
                "event_time": "2026-99-99T25:61:00Z",
                "ingestion_time": ref_date.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "payload": {"order_id": "ORD-000001", "amount": 100.0},
            }))
        else:
            lines.append(json.dumps({
                "event_id": f"EVT-UNK-{i}",
                "event_type": "CRYPTO_AIRDROP_UNKNOWN",
                "event_time": ref_date.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "ingestion_time": ref_date.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "payload": {"order_id": "ORD-000001", "amount": 100.0},
            }))

    rng.shuffle(lines)
    stream_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    return {
        "customer_master.csv": {"path": str(customers_path), "rows": num_customers + 25 + int(num_customers * 0.004)},
        "orders_batch.csv": {"path": str(orders_path), "rows": len(order_rows)},
        "payments_batch.csv": {"path": str(payments_path), "rows": len(payment_rows)},
        "inventory_events.csv": {"path": str(inventory_path), "rows": len(inv_rows)},
        "delivery_events.csv": {"path": str(delivery_path), "rows": len(del_rows)},
        "stream_events.json": {"path": str(stream_path), "rows": len(lines)},
    }
