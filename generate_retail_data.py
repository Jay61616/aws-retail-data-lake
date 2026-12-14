import csv
import random
from collections import Counter
from datetime import date, timedelta
from pathlib import Path

"""Generate deterministic synthetic source data for the AWS Retail Data Lake.

Output: ./aws_retail_lake_data/
- batch_001: initial historical data (upload in the first ingestion)
- batch_002: later-arriving data (keep locally until the incremental demo)

Only the Python standard library is required.
"""

SEED = 20261208
OUTPUT_DIR = Path(__file__).resolve().parent / "aws_retail_lake_data"

CUSTOMER_FIELDS = [
    "customer_id", "first_name", "last_name", "email",
    "city", "state", "region", "signup_date", "is_active"
]
PRODUCT_FIELDS = [
    "product_id", "product_name", "category",
    "brand", "unit_price", "is_active"
]
ORDER_FIELDS = [
    "order_id", "customer_id", "order_date",
    "order_status", "payment_method", "shipping_fee"
]
ORDER_ITEM_FIELDS = [
    "order_item_id", "order_id", "product_id",
    "quantity", "unit_price", "discount_percent"
]

FIRST_NAMES = [
    "Ava", "Liam", "Noah", "Mia", "Ethan", "Sophia", "Lucas",
    "Amelia", "Oliver", "Isabella", "James", "Harper", "Elijah",
    "Evelyn", "Aria", "Mateo", "Charlotte", "Aiden", "Grace", "Leo"
]
LAST_NAMES = [
    "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia",
    "Miller", "Davis", "Wilson", "Anderson", "Thomas", "Taylor",
    "Moore", "Martin"
]
LOCATIONS = [
    ("Los Angeles", "CA", "West"),
    ("San Francisco", "CA", "West"),
    ("Seattle", "WA", "West"),
    ("Portland", "OR", "West"),
    ("New York", "NY", "East"),
    ("Boston", "MA", "East"),
    ("Philadelphia", "PA", "East"),
    ("Miami", "FL", "South"),
    ("Austin", "TX", "South"),
    ("Dallas", "TX", "South"),
    ("Chicago", "IL", "Midwest"),
    ("Columbus", "OH", "Midwest"),
    ("Detroit", "MI", "Midwest"),
]
PRODUCT_TEMPLATES = [
    ("Electronics", "NovaTech", "Wireless Mouse", 12, 65),
    ("Electronics", "NovaTech", "Bluetooth Speaker", 22, 140),
    ("Electronics", "Orbit", "USB-C Hub", 18, 95),
    ("Home", "Hearth & Co", "Desk Lamp", 15, 90),
    ("Home", "Hearth & Co", "Storage Organizer", 8, 48),
    ("Sports", "PeakWorks", "Yoga Mat", 14, 70),
    ("Sports", "PeakWorks", "Water Bottle", 9, 42),
    ("Books", "Northstar Press", "Data Analytics Handbook", 18, 55),
    ("Beauty", "Luma", "Skincare Set", 16, 85),
    ("Apparel", "Threadline", "Everyday Backpack", 24, 110),
]


def write_csv(path, fieldnames, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def read_csv(path):
    with path.open("r", newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def random_date(rng, start_date, end_date):
    day_span = (end_date - start_date).days
    return start_date + timedelta(days=rng.randint(0, day_span))


def make_customers(rng, count=300):
    rows = []
    for number in range(1, count + 1):
        city, state, region = rng.choice(LOCATIONS)
        signup = random_date(rng, date(2024, 1, 1), date(2025, 12, 31))
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        rows.append({
            "customer_id": f"C{number:05d}",
            "first_name": first,
            "last_name": last,
            "email": f"{first.lower()}.{last.lower()}.{number}@example.com",
            "city": city,
            "state": state,
            "region": region,
            "signup_date": signup.isoformat(),
            "is_active": str(rng.random() < 0.92).lower(),
        })
    return rows


def make_products(rng, count=80):
    rows = []
    for number in range(1, count + 1):
        category, brand, name, low_price, high_price = rng.choice(PRODUCT_TEMPLATES)
        rows.append({
            "product_id": f"P{number:04d}",
            "product_name": f"{name} {number:03d}",
            "category": category,
            "brand": brand,
            "unit_price": f"{rng.uniform(low_price, high_price):.2f}",
            "is_active": str(rng.random() < 0.95).lower(),
        })
    return rows


def make_batch(
    rng, batch_number, first_order_number, order_count,
    start_date, end_date, customers, products, add_bad_records=False
):
    orders = []
    items = []
    item_number = 1
    customer_ids = [row["customer_id"] for row in customers]

    for offset in range(order_count):
        order_number = first_order_number + offset
        order_id = f"ORD-{order_number:06d}"
        order_date = random_date(rng, start_date, end_date)
        customer_id = rng.choice(customer_ids)

        # One deliberately invalid customer reference in the initial batch.
        if add_bad_records and offset == 0:
            customer_id = "C99999"

        status = rng.choices(
            ["DELIVERED", "SHIPPED", "PROCESSING", "CANCELLED"],
            weights=[55, 20, 15, 10],
            k=1,
        )[0]

        orders.append({
            "order_id": order_id,
            "customer_id": customer_id,
            "order_date": order_date.isoformat(),
            "order_status": status,
            "payment_method": rng.choice([
                "CARD", "WALLET", "BANK_TRANSFER", "CASH_ON_DELIVERY"
            ]),
            "shipping_fee": f"{rng.uniform(0, 18):.2f}",
        })

        for _ in range(rng.randint(1, 4)):
            product = rng.choice(products)
            items.append({
                "order_item_id": f"OI-{batch_number}-{item_number:06d}",
                "order_id": order_id,
                "product_id": product["product_id"],
                "quantity": rng.randint(1, 5),
                "unit_price": product["unit_price"],
                "discount_percent": rng.choice([0, 5, 10, 15, 20]),
            })
            item_number += 1

    if add_bad_records:
        # Duplicate an existing row exactly, including its ID.
        items.append(dict(items[10]))
        sample_order = orders[1]["order_id"]
        sample_product = products[0]
        items.extend([
            {
                "order_item_id": f"OI-{batch_number}-BAD-QTY0",
                "order_id": sample_order,
                "product_id": sample_product["product_id"],
                "quantity": 0,
                "unit_price": sample_product["unit_price"],
                "discount_percent": 0,
            },
            {
                "order_item_id": f"OI-{batch_number}-BAD-NEGQTY",
                "order_id": sample_order,
                "product_id": sample_product["product_id"],
                "quantity": -2,
                "unit_price": sample_product["unit_price"],
                "discount_percent": 0,
            },
            {
                "order_item_id": f"OI-{batch_number}-BAD-PRODUCT",
                "order_id": sample_order,
                "product_id": "P99999",
                "quantity": 2,
                "unit_price": "25.00",
                "discount_percent": 0,
            },
            {
                "order_item_id": f"OI-{batch_number}-BAD-DISCOUNT",
                "order_id": sample_order,
                "product_id": sample_product["product_id"],
                "quantity": 1,
                "unit_price": sample_product["unit_price"],
                "discount_percent": 125,
            },
            {
                "order_item_id": f"OI-{batch_number}-BAD-ORPHAN",
                "order_id": "ORD-999999",
                "product_id": sample_product["product_id"],
                "quantity": 1,
                "unit_price": sample_product["unit_price"],
                "discount_percent": 0,
            },
        ])

    return orders, items


def write_readme():
    content = """AWS RETAIL DATA LAKE - SYNTHETIC SOURCE DATA

All records are fictional and generated locally. The generator is deterministic.

UPLOAD FIRST (initial historical load):
  batch_001/customers/customers.csv -> raw/customers/
  batch_001/products/products.csv -> raw/products/
  batch_001/orders/orders_001.csv -> raw/orders/
  batch_001/order_items/order_items_001.csv -> raw/order_items/

KEEP FOR LATER (incremental-load demonstration):
  batch_002/orders/orders_002.csv -> raw/orders/
  batch_002/order_items/order_items_002.csv -> raw/order_items/

The initial batch intentionally contains data-quality issues:
  - One order references an unknown customer.
  - One order-item row is duplicated exactly.
  - One order-item has quantity zero.
  - One order-item has a negative quantity.
  - One order-item references an unknown product.
  - One order-item has a discount above 100 percent.
  - One order-item references an unknown order.

Product net revenue per valid order item:
  quantity * unit_price * (1 - discount_percent / 100)

Cancelled orders contribute zero product sales revenue.
Shipping fees are excluded from product sales revenue.

Dates:
  Batch 001: 2026-01-01 through 2026-03-31
  Batch 002: 2026-04-01 through 2026-04-15
"""
    (OUTPUT_DIR / "README.txt").write_text(content, encoding="utf-8")


def validate_output(customers, products, batch_001_orders, batch_001_items,
                    batch_002_orders, batch_002_items):
    """Read the written files back and perform basic integrity checks."""
    files = {
        "customers": OUTPUT_DIR / "batch_001/customers/customers.csv",
        "products": OUTPUT_DIR / "batch_001/products/products.csv",
        "orders_001": OUTPUT_DIR / "batch_001/orders/orders_001.csv",
        "items_001": OUTPUT_DIR / "batch_001/order_items/order_items_001.csv",
        "orders_002": OUTPUT_DIR / "batch_002/orders/orders_002.csv",
        "items_002": OUTPUT_DIR / "batch_002/order_items/order_items_002.csv",
    }
    loaded = {name: read_csv(path) for name, path in files.items()}

    expected_headers = {
        "customers": CUSTOMER_FIELDS,
        "products": PRODUCT_FIELDS,
        "orders_001": ORDER_FIELDS,
        "items_001": ORDER_ITEM_FIELDS,
        "orders_002": ORDER_FIELDS,
        "items_002": ORDER_ITEM_FIELDS,
    }
    for name, path in files.items():
        with path.open("r", newline="", encoding="utf-8") as file:
            header = next(csv.reader(file))
        if header != expected_headers[name]:
            raise ValueError(f"Unexpected CSV header in {path}")

    if len(loaded["customers"]) != 300 or len(loaded["products"]) != 80:
        raise ValueError("Customer/product row counts do not match expectations")
    if len(loaded["orders_001"]) != 600 or len(loaded["orders_002"]) != 120:
        raise ValueError("Order row counts do not match expectations")

    customer_ids = {row["customer_id"] for row in loaded["customers"]}
    product_ids = {row["product_id"] for row in loaded["products"]}
    order_ids_001 = {row["order_id"] for row in loaded["orders_001"]}

    invalid_customer_orders = sum(
        row["customer_id"] not in customer_ids for row in loaded["orders_001"]
    )
    duplicate_item_ids = [
        item_id for item_id, count in Counter(
            row["order_item_id"] for row in loaded["items_001"]
        ).items() if count > 1
    ]
    nonpositive_quantities = sum(
        int(row["quantity"]) <= 0 for row in loaded["items_001"]
    )
    invalid_product_refs = sum(
        row["product_id"] not in product_ids for row in loaded["items_001"]
    )
    invalid_discount_values = sum(
        not 0 <= float(row["discount_percent"]) <= 100
        for row in loaded["items_001"]
    )
    orphan_order_refs = sum(
        row["order_id"] not in order_ids_001 for row in loaded["items_001"]
    )

    if invalid_customer_orders != 1:
        raise ValueError("Expected exactly one deliberately invalid customer reference")
    if len(duplicate_item_ids) != 1:
        raise ValueError("Expected exactly one duplicated order-item ID")
    if nonpositive_quantities != 2:
        raise ValueError("Expected two deliberately invalid quantities")
    if invalid_product_refs != 1:
        raise ValueError("Expected exactly one invalid product reference")
    if invalid_discount_values != 1:
        raise ValueError("Expected exactly one invalid discount")
    if orphan_order_refs != 1:
        raise ValueError("Expected exactly one orphan order reference")

    return loaded


def main():
    rng = random.Random(SEED)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    customers = make_customers(rng)
    products = make_products(rng)

    batch_001_orders, batch_001_items = make_batch(
        rng=rng,
        batch_number="001",
        first_order_number=1,
        order_count=600,
        start_date=date(2026, 1, 1),
        end_date=date(2026, 3, 31),
        customers=customers,
        products=products,
        add_bad_records=True,
    )
    batch_002_orders, batch_002_items = make_batch(
        rng=rng,
        batch_number="002",
        first_order_number=601,
        order_count=120,
        start_date=date(2026, 4, 1),
        end_date=date(2026, 4, 15),
        customers=customers,
        products=products,
        add_bad_records=False,
    )

    write_csv(OUTPUT_DIR / "batch_001/customers/customers.csv", CUSTOMER_FIELDS, customers)
    write_csv(OUTPUT_DIR / "batch_001/products/products.csv", PRODUCT_FIELDS, products)
    write_csv(OUTPUT_DIR / "batch_001/orders/orders_001.csv", ORDER_FIELDS, batch_001_orders)
    write_csv(OUTPUT_DIR / "batch_001/order_items/order_items_001.csv", ORDER_ITEM_FIELDS, batch_001_items)
    write_csv(OUTPUT_DIR / "batch_002/orders/orders_002.csv", ORDER_FIELDS, batch_002_orders)
    write_csv(OUTPUT_DIR / "batch_002/order_items/order_items_002.csv", ORDER_ITEM_FIELDS, batch_002_items)
    write_readme()

    loaded = validate_output(
        customers, products, batch_001_orders, batch_001_items,
        batch_002_orders, batch_002_items
    )

    print("\nDATASET GENERATED AND VALIDATED SUCCESSFULLY")
    print(f"Output folder:                 {OUTPUT_DIR}")
    print(f"Customers (batch_001):         {len(loaded['customers']):,}")
    print(f"Products (batch_001):          {len(loaded['products']):,}")
    print(f"Orders (batch_001):            {len(loaded['orders_001']):,}")
    print(f"Order items (batch_001):       {len(loaded['items_001']):,}")
    print(f"Orders (batch_002):            {len(loaded['orders_002']):,}")
    print(f"Order items (batch_002):       {len(loaded['items_002']):,}")
    print("\nDeliberate data-quality issues verified in batch_001:")
    print("  - 1 invalid customer reference")
    print("  - 1 duplicated order-item ID / exact duplicate row")
    print("  - 2 nonpositive quantities")
    print("  - 1 invalid product reference")
    print("  - 1 invalid discount")
    print("  - 1 orphan order reference")
    print("\nUpload batch_001 first. Keep batch_002 local for the incremental demo.")


if __name__ == "__main__":
    main()
