"""
OmniFlow Batch Data Seeder (MySQL 8.0)

Loads the Olist Brazilian E-Commerce dataset if CSVs are present in /app/raw_data,
or generates a realistic synthetic fallback (~10k customers, ~2k products, ~50k orders)
with intentional data quality anomalies (orphan FKs, zero/negative payments) for
downstream reconciliation. On subsequent runs, simulates incremental customer profile
changes (SCD Type 2) and new orders.
"""

import os
import random
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import mysql.connector
import pandas as pd
from faker import Faker

fake = Faker()
Faker.seed(42)
random.seed(42)

RAW_DATA_DIR = Path("/app/raw_data")
BATCH_SIZE = 2000

CATEGORIES = [
    "electronics",
    "home_appliances",
    "fashion_apparel",
    "health_beauty",
    "sports_leisure",
    "books_media",
    "office_supplies",
    "pet_supplies",
    "toys_games",
    "auto_accessories",
]

PLAN_TIERS = ["Free", "Pro", "Enterprise"]
PLAN_WEIGHTS = [0.65, 0.25, 0.10]

ORDER_STATUSES = ["delivered", "shipped", "processing", "canceled", "invoiced"]
ORDER_STATUS_WEIGHTS = [0.82, 0.08, 0.04, 0.04, 0.02]

PAYMENT_TYPES = ["credit_card", "debit_card", "upi_pix", "boleto", "voucher"]
PAYMENT_WEIGHTS = [0.55, 0.15, 0.18, 0.07, 0.05]


def get_mysql_connection(retries: int = 15, delay: int = 3):
    """Connect to MySQL with retry logic for container startup."""
    for attempt in range(1, retries + 1):
        try:
            return mysql.connector.connect(
                host=os.getenv("MYSQL_HOST", "mysql"),
                port=int(os.getenv("MYSQL_PORT", "3306")),
                database=os.getenv("MYSQL_DATABASE", "omniflow_oltp"),
                user=os.getenv("MYSQL_USER", "omniflow"),
                password=os.getenv("MYSQL_PASSWORD", "omniflow_pass"),
                autocommit=False,
            )
        except mysql.connector.Error as err:
            print(f"[seed_mysql] Waiting for MySQL ({attempt}/{retries}): {err}")
            time.sleep(delay)
    raise RuntimeError("Could not connect to MySQL after retries.")


def executemany_batched(cursor, sql: str, rows: list[tuple], batch_size: int = BATCH_SIZE):
    """Insert rows in memory-friendly batches."""
    for i in range(0, len(rows), batch_size):
        cursor.executemany(sql, rows[i : i + batch_size])


def olist_files_present() -> bool:
    """Check whether all required Olist CSV files exist in raw_data."""
    required = [
        "olist_customers_dataset.csv",
        "olist_products_dataset.csv",
        "olist_orders_dataset.csv",
        "olist_order_items_dataset.csv",
        "olist_order_payments_dataset.csv",
    ]
    return all((RAW_DATA_DIR / f).exists() for f in required)


def load_olist_dataset(conn, anomaly_rate: float):
    """Load Olist CSVs into MySQL operational schema."""
    print("[seed_mysql] Detected Olist CSVs in /app/raw_data. Loading...")
    cur = conn.cursor()

    cust_df = pd.read_csv(RAW_DATA_DIR / "olist_customers_dataset.csv").drop_duplicates(
        subset=["customer_id"]
    )
    now = datetime.utcnow()
    cust_rows = []
    for row in cust_df.itertuples(index=False):
        created = now - timedelta(days=random.randint(30, 365))
        tier = random.choices(PLAN_TIERS, weights=PLAN_WEIGHTS, k=1)[0]
        cust_rows.append(
            (
                str(row.customer_id),
                f"{str(row.customer_id)[:10]}@example.com",
                str(row.customer_city)[:120],
                str(row.customer_state)[:60],
                tier,
                created.strftime("%Y-%m-%d %H:%M:%S"),
                created.strftime("%Y-%m-%d %H:%M:%S"),
            )
        )
    executemany_batched(
        cur,
        """INSERT IGNORE INTO customers
           (customer_id, email, city, state, plan_tier, created_at, updated_at)
           VALUES (%s, %s, %s, %s, %s, %s, %s)""",
        cust_rows,
    )

    prod_df = pd.read_csv(RAW_DATA_DIR / "olist_products_dataset.csv").drop_duplicates(
        subset=["product_id"]
    )
    prod_rows = []
    for row in prod_df.itertuples(index=False):
        cat = str(getattr(row, "product_category_name", "general") or "general")[:120]
        weight = int(getattr(row, "product_weight_g", 500) or 500)
        price = round(random.uniform(12.0, 450.0), 2)
        prod_rows.append((str(row.product_id), cat, price, max(weight, 10)))
    executemany_batched(
        cur,
        """INSERT IGNORE INTO products (product_id, category_name, price, weight_g)
           VALUES (%s, %s, %s, %s)""",
        prod_rows,
    )

    orders_df = pd.read_csv(RAW_DATA_DIR / "olist_orders_dataset.csv").drop_duplicates(
        subset=["order_id"]
    )
    order_rows = []
    for row in orders_df.itertuples(index=False):
        cust_id = str(row.customer_id)
        if random.random() < anomaly_rate * 0.25:
            cust_id = f"orphan_cust_{uuid.uuid4().hex[:8]}"
        delivered = (
            str(row.order_delivered_customer_date)[:19]
            if pd.notna(row.order_delivered_customer_date)
            else None
        )
        order_rows.append(
            (
                str(row.order_id),
                cust_id,
                str(row.order_status)[:30],
                str(row.order_purchase_timestamp)[:19],
                delivered,
            )
        )
    executemany_batched(
        cur,
        """INSERT IGNORE INTO orders
           (order_id, customer_id, order_status, order_purchase_ts, order_delivered_ts)
           VALUES (%s, %s, %s, %s, %s)""",
        order_rows,
    )

    items_df = pd.read_csv(RAW_DATA_DIR / "olist_order_items_dataset.csv")
    item_rows = [
        (
            str(row.order_id),
            str(row.product_id),
            1,
            float(row.price),
        )
        for row in items_df.itertuples(index=False)
    ]
    executemany_batched(
        cur,
        """INSERT INTO order_items (order_id, product_id, quantity, item_price)
           VALUES (%s, %s, %s, %s)""",
        item_rows,
    )

    pay_df = pd.read_csv(RAW_DATA_DIR / "olist_order_payments_dataset.csv")
    pay_rows = []
    for idx, row in enumerate(pay_df.itertuples(index=False)):
        val = float(row.payment_value)
        if random.random() < anomaly_rate * 0.5:
            val = random.choice([0.0, -round(random.uniform(5.0, 99.0), 2)])
        pay_rows.append(
            (
                f"{row.order_id}_{row.payment_sequential}_{idx}",
                str(row.order_id),
                str(row.payment_type)[:30],
                val,
                "approved" if val > 0 else "flagged_anomaly",
            )
        )
    executemany_batched(
        cur,
        """INSERT IGNORE INTO payments
           (payment_id, order_id, payment_type, payment_value, payment_status)
           VALUES (%s, %s, %s, %s, %s)""",
        pay_rows,
    )

    conn.commit()
    cur.close()
    print("[seed_mysql] Olist dataset loaded successfully.")


def generate_synthetic_dataset(
    conn, num_customers: int, num_products: int, num_orders: int, anomaly_rate: float
):
    """Generate realistic synthetic e-commerce + subscription data."""
    print(
        f"[seed_mysql] Generating synthetic dataset: "
        f"{num_customers} customers, {num_products} products, {num_orders} orders..."
    )
    cur = conn.cursor()
    now = datetime.utcnow()

    # 1. Customers
    customer_ids = [f"cust_{i:06d}" for i in range(1, num_customers + 1)]
    cust_rows = []
    for cid in customer_ids:
        created = now - timedelta(days=random.randint(15, 365), hours=random.randint(0, 23))
        tier = random.choices(PLAN_TIERS, weights=PLAN_WEIGHTS, k=1)[0]
        cust_rows.append(
            (
                cid,
                fake.unique.email() if len(cust_rows) < 10000 else f"{cid}@omniflow.io",
                fake.city()[:120],
                fake.state_abbr(),
                tier,
                created.strftime("%Y-%m-%d %H:%M:%S"),
                created.strftime("%Y-%m-%d %H:%M:%S"),
            )
        )
    executemany_batched(
        cur,
        """INSERT INTO customers
           (customer_id, email, city, state, plan_tier, created_at, updated_at)
           VALUES (%s, %s, %s, %s, %s, %s, %s)""",
        cust_rows,
    )
    conn.commit()

    # 2. Products
    product_ids = [f"prod_{i:05d}" for i in range(1, num_products + 1)]
    product_prices = {}
    prod_rows = []
    for pid in product_ids:
        price = round(random.uniform(9.99, 599.99), 2)
        product_prices[pid] = price
        prod_rows.append(
            (
                pid,
                random.choice(CATEGORIES),
                price,
                random.randint(50, 8000),
            )
        )
    executemany_batched(
        cur,
        """INSERT INTO products (product_id, category_name, price, weight_g)
           VALUES (%s, %s, %s, %s)""",
        prod_rows,
    )
    conn.commit()

    # 3. Orders, Order Items, and Payments
    order_rows = []
    item_rows = []
    payment_rows = []

    for i in range(1, num_orders + 1):
        oid = f"ord_{i:07d}"
        # Inject intentional orphan customer_id anomalies
        if random.random() < anomaly_rate * 0.3:
            cid = f"orphan_cust_{random.randint(1, 999):04d}"
        else:
            cid = random.choice(customer_ids)

        status = random.choices(ORDER_STATUSES, weights=ORDER_STATUS_WEIGHTS, k=1)[0]
        purchase_ts = now - timedelta(
            days=random.randint(0, 180),
            hours=random.randint(0, 23),
            minutes=random.randint(0, 59),
        )
        delivered_ts = (
            (purchase_ts + timedelta(days=random.randint(2, 10))).strftime("%Y-%m-%d %H:%M:%S")
            if status == "delivered"
            else None
        )
        order_rows.append(
            (oid, cid, status, purchase_ts.strftime("%Y-%m-%d %H:%M:%S"), delivered_ts)
        )

        # 1 to 3 items per order
        num_items = random.choices([1, 2, 3], weights=[0.70, 0.22, 0.08], k=1)[0]
        order_total = 0.0
        for _ in range(num_items):
            if random.random() < anomaly_rate * 0.2:
                pid = f"orphan_prod_{random.randint(1, 99):03d}"
                unit_price = round(random.uniform(15.0, 120.0), 2)
            else:
                pid = random.choice(product_ids)
                unit_price = product_prices[pid]
            qty = random.choices([1, 2, 3], weights=[0.8, 0.15, 0.05], k=1)[0]
            order_total += unit_price * qty
            item_rows.append((oid, pid, qty, unit_price))

        # Payment (with intentional zero/negative anomalies)
        pay_val = round(order_total, 2)
        if random.random() < anomaly_rate * 0.5:
            pay_val = random.choice([0.0, -round(random.uniform(5.0, 150.0), 2)])
            pay_status = "failed"
        elif status == "canceled":
            pay_status = "refunded"
        else:
            pay_status = "approved"

        payment_rows.append(
            (
                f"pay_{i:07d}",
                oid,
                random.choices(PAYMENT_TYPES, weights=PAYMENT_WEIGHTS, k=1)[0],
                pay_val,
                pay_status,
            )
        )

        # Flush periodically to keep memory flat on 8 GB machines
        if len(order_rows) >= 10000:
            executemany_batched(
                cur,
                """INSERT INTO orders
                   (order_id, customer_id, order_status, order_purchase_ts, order_delivered_ts)
                   VALUES (%s, %s, %s, %s, %s)""",
                order_rows,
            )
            executemany_batched(
                cur,
                """INSERT INTO order_items (order_id, product_id, quantity, item_price)
                   VALUES (%s, %s, %s, %s)""",
                item_rows,
            )
            executemany_batched(
                cur,
                """INSERT INTO payments
                   (payment_id, order_id, payment_type, payment_value, payment_status)
                   VALUES (%s, %s, %s, %s, %s)""",
                payment_rows,
            )
            conn.commit()
            order_rows.clear()
            item_rows.clear()
            payment_rows.clear()

    if order_rows:
        executemany_batched(
            cur,
            """INSERT INTO orders
               (order_id, customer_id, order_status, order_purchase_ts, order_delivered_ts)
               VALUES (%s, %s, %s, %s, %s)""",
            order_rows,
        )
        executemany_batched(
            cur,
            """INSERT INTO order_items (order_id, product_id, quantity, item_price)
               VALUES (%s, %s, %s, %s)""",
            item_rows,
        )
        executemany_batched(
            cur,
            """INSERT INTO payments
               (payment_id, order_id, payment_type, payment_value, payment_status)
               VALUES (%s, %s, %s, %s, %s)""",
            payment_rows,
        )
        conn.commit()

    cur.close()
    print("[seed_mysql] Synthetic dataset generation complete.")


def simulate_scd2_updates(conn, sample_size: int = 50):
    """Simulate customer plan_tier upgrades and city moves for SCD Type 2 testing."""
    cur = conn.cursor()
    cur.execute(
        "SELECT customer_id, plan_tier FROM customers ORDER BY RAND() LIMIT %s",
        (sample_size,),
    )
    rows = cur.fetchall()
    now_str = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    updates = []
    for cid, current_tier in rows:
        next_tier = "Pro" if current_tier == "Free" else "Enterprise"
        updates.append((next_tier, fake.city()[:120], now_str, cid))
    cur.executemany(
        """UPDATE customers
           SET plan_tier = %s, city = %s, updated_at = %s
           WHERE customer_id = %s""",
        updates,
    )
    conn.commit()
    cur.close()
    print(f"[seed_mysql] Applied {len(updates)} incremental customer profile updates (SCD2).")


def main():
    conn = get_mysql_connection()
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM customers")
    existing_count = cur.fetchone()[0]
    cur.close()

    anomaly_rate = float(os.getenv("ANOMALY_RATE", "0.02"))

    if existing_count > 0:
        print(f"[seed_mysql] MySQL already seeded ({existing_count} customers).")
        simulate_scd2_updates(conn, sample_size=50)
    elif olist_files_present():
        load_olist_dataset(conn, anomaly_rate=anomaly_rate)
    else:
        generate_synthetic_dataset(
            conn,
            num_customers=int(os.getenv("SYNTHETIC_CUSTOMERS", "10000")),
            num_products=int(os.getenv("SYNTHETIC_PRODUCTS", "2000")),
            num_orders=int(os.getenv("SYNTHETIC_ORDERS", "50000")),
            anomaly_rate=anomaly_rate,
        )

    conn.close()


if __name__ == "__main__":
    main()
