import os
import random
from datetime import datetime, timedelta

import pandas as pd


random.seed(42)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data")

PRODUCTS = {
    "PROD001": 19.99,
    "PROD002": 29.99,
    "PROD003": 49.99,
    "PROD004": 79.99,
    "PROD005": 129.99,
    "PROD006": 199.99,
    "PROD007": 349.99,
    "PROD008": 499.99,
}

STORES = ["STORE01", "STORE02", "STORE03", "STORE04", "STORE05"]

PAYMENT_METHODS = [
    "Credit Card",
    "Debit Card",
    "PayPal",
    "Gift Card",
]

ORDER_STATUSES = [
    "Completed",
    "Completed",
    "Completed",
    "Completed",
    "Cancelled",
]


def random_timestamp(date_value):
    hour = random.randint(8, 21)
    minute = random.randint(0, 59)
    second = random.randint(0, 59)

    return datetime.combine(
        date_value,
        datetime.min.time()
    ) + timedelta(
        hours=hour,
        minutes=minute,
        seconds=second
    )


def generate_order(order_number, order_date, ingestion_date):
    product_id = random.choice(list(PRODUCTS.keys()))
    unit_price = PRODUCTS[product_id]

    quantity = random.randint(1, 5)
    discount_pct = random.choice([0, 0, 0, 0.05, 0.10, 0.15])

    return {
        "order_id": f"ORD{order_number:06d}",
        "order_date": order_date.strftime("%Y-%m-%d"),
        "customer_id": f"CUST{random.randint(1, 500):04d}",
        "product_id": product_id,
        "store_id": random.choice(STORES),
        "quantity": quantity,
        "unit_price": unit_price,
        "discount_pct": discount_pct,
        "payment_method": random.choice(PAYMENT_METHODS),
        "order_status": random.choice(ORDER_STATUSES),
        "updated_at": random_timestamp(ingestion_date).strftime(
            "%Y-%m-%d %H:%M:%S"
        ),
    }


def save_batch(batch_number, date_value, records):
    batch_dir = os.path.join(DATA_DIR, f"batch_{batch_number:02d}")
    os.makedirs(batch_dir, exist_ok=True)

    filename = f"sales_{date_value.strftime('%Y%m%d')}.csv"
    filepath = os.path.join(batch_dir, filename)

    pd.DataFrame(records).to_csv(filepath, index=False)

    print(
        f"Batch {batch_number}: "
        f"{len(records)} rows -> {filepath}"
    )


def generate_data():
    all_previous_orders = []

    # -------------------------
    # Day 1 - Initial Load
    # -------------------------
    day1 = datetime(2026, 8, 1).date()

    batch1 = [
        generate_order(i, day1, day1)
        for i in range(1, 1001)
    ]

    save_batch(1, day1, batch1)
    all_previous_orders.extend(batch1)

    # -------------------------
    # Day 2 - Normal Incremental Load
    # -------------------------
    day2 = datetime(2026, 8, 2).date()

    batch2 = [
        generate_order(i, day2, day2)
        for i in range(1001, 1801)
    ]

    save_batch(2, day2, batch2)
    all_previous_orders.extend(batch2)

    # -------------------------
    # Day 3 - New Orders + Updates
    # -------------------------
    day3 = datetime(2026, 8, 3).date()

    new_orders_day3 = [
        generate_order(i, day3, day3)
        for i in range(1801, 2501)
    ]

    update_candidates = random.sample(
        all_previous_orders,
        30
    )

    updated_orders = []

    for original in update_candidates:
        updated = original.copy()

        updated["quantity"] = random.randint(1, 5)
        updated["order_status"] = random.choice(
            ["Completed", "Cancelled"]
        )
        updated["updated_at"] = random_timestamp(day3).strftime(
            "%Y-%m-%d %H:%M:%S"
        )

        updated_orders.append(updated)

    batch3 = new_orders_day3 + updated_orders

    save_batch(3, day3, batch3)
    all_previous_orders.extend(new_orders_day3)

    # -------------------------
    # Day 4 - New + Duplicates + Invalid
    # -------------------------
    day4 = datetime(2026, 8, 4).date()

    new_orders_day4 = [
        generate_order(i, day4, day4)
        for i in range(2501, 3401)
    ]

    duplicate_rows = random.sample(
        new_orders_day4,
        10
    )

    invalid_rows = [
        {
            "order_id": None,
            "order_date": "2026-08-04",
            "customer_id": "CUST9999",
            "product_id": "PROD001",
            "store_id": "STORE01",
            "quantity": 2,
            "unit_price": 19.99,
            "discount_pct": 0,
            "payment_method": "Credit Card",
            "order_status": "Completed",
            "updated_at": "2026-08-04 10:00:00",
        },
        {
            "order_id": "ORD999901",
            "order_date": "2026-08-04",
            "customer_id": "CUST9998",
            "product_id": "PROD002",
            "store_id": "STORE02",
            "quantity": -3,
            "unit_price": 29.99,
            "discount_pct": 0,
            "payment_method": "Debit Card",
            "order_status": "Completed",
            "updated_at": "2026-08-04 11:00:00",
        },
        {
            "order_id": "ORD999902",
            "order_date": "2026-08-04",
            "customer_id": "CUST9997",
            "product_id": None,
            "store_id": "STORE03",
            "quantity": 1,
            "unit_price": 49.99,
            "discount_pct": 0.10,
            "payment_method": "PayPal",
            "order_status": "Completed",
            "updated_at": "2026-08-04 12:00:00",
        },
        {
            "order_id": "ORD999903",
            "order_date": "2026-08-04",
            "customer_id": "CUST9996",
            "product_id": "PROD004",
            "store_id": "STORE04",
            "quantity": 1,
            "unit_price": -79.99,
            "discount_pct": 0,
            "payment_method": "Credit Card",
            "order_status": "Completed",
            "updated_at": "2026-08-04 13:00:00",
        },
    ]

    batch4 = (
        new_orders_day4
        + duplicate_rows
        + invalid_rows
    )

    save_batch(4, day4, batch4)
    all_previous_orders.extend(new_orders_day4)

    # -------------------------
    # Day 5 - Late Arriving Data
    # -------------------------
    day5 = datetime(2026, 8, 5).date()

    new_orders_day5 = [
        generate_order(i, day5, day5)
        for i in range(3401, 4151)
    ]

    late_arriving_orders = []

    for i in range(4151, 4171):
        late_order_date = random.choice([
            datetime(2026, 8, 1).date(),
            datetime(2026, 8, 2).date(),
            datetime(2026, 8, 3).date(),
        ])

        late_arriving_orders.append(
            generate_order(
                i,
                late_order_date,
                day5
            )
        )

    batch5 = new_orders_day5 + late_arriving_orders

    save_batch(5, day5, batch5)

    all_previous_orders.extend(new_orders_day5)
    all_previous_orders.extend(late_arriving_orders)

    # -------------------------
    # Day 6 - New Orders + Updates
    # -------------------------
    day6 = datetime(2026, 8, 6).date()

    # 500 new orders
    new_orders_day6 = [
        generate_order(i, day6, day6)
        for i in range(4171, 4671)
    ]

    # Select 20 existing orders to simulate updates
    update_candidates_day6 = random.sample(
        all_previous_orders,
        20
    )

    updated_orders_day6 = []

    for original in update_candidates_day6:
        updated = original.copy()

        # Change business values
        updated["quantity"] = random.randint(1, 5)
        updated["order_status"] = random.choice(
            ["Completed", "Cancelled"]
        )

        # Important:
        # updated_at must be later than the existing Silver record
        updated["updated_at"] = random_timestamp(day6).strftime(
            "%Y-%m-%d %H:%M:%S"
        )

        updated_orders_day6.append(updated)

    batch6 = (
        new_orders_day6
        + updated_orders_day6
    )

    save_batch(6, day6, batch6)

    all_previous_orders.extend(new_orders_day6)

    # -------------------------
    # Day 7 - Audit / Pipeline Validation
    # -------------------------
    day7 = datetime(2026, 8, 7).date()

    # 400 new orders
    new_orders_day7 = [
        generate_order(i, day7, day7)
        for i in range(4671, 5071)
    ]

    # 15 updates to existing orders
    update_candidates_day7 = random.sample(
        all_previous_orders,
        15
    )

    updated_orders_day7 = []

    for original in update_candidates_day7:
        updated = original.copy()

        updated["quantity"] = random.randint(1, 5)
        updated["order_status"] = random.choice(
            ["Completed", "Cancelled"]
        )

        updated["updated_at"] = random_timestamp(day7).strftime(
            "%Y-%m-%d %H:%M:%S"
        )

        updated_orders_day7.append(updated)

    batch7 = (
        new_orders_day7
        + updated_orders_day7
    )

    save_batch(7, day7, batch7)

    all_previous_orders.extend(new_orders_day7)

    # -------------------------
    # Day 8 - Retry / Idempotency Test
    # -------------------------
    day8 = datetime(2026, 8, 8).date()

    new_orders_day8 = [
        generate_order(i, day8, day8)
        for i in range(5071, 5371)
    ]

    batch8 = new_orders_day8

    save_batch(8, day8, batch8)

    all_previous_orders.extend(new_orders_day8)



    print("\nSynthetic retail dataset generated successfully.")


if __name__ == "__main__":
    generate_data()