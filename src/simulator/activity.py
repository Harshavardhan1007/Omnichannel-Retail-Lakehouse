"""Data simulator: makes the source Postgres DB behave like a live shop.

The Kaggle data is static, so every scheduled incremental run finds 0 new rows.
Each run of this script does one "batch of business activity" in a single
transaction:

  1. new orders      -> INSERT customers, orders, order_items, order_payments
  2. order lifecycle -> UPDATE orders: created -> approved -> invoiced ->
                        processing -> shipped -> delivered (or canceled)
  3. reviews         -> INSERT order_reviews for some delivered orders
  4. master data     -> UPDATE a few customers/sellers (they move city)

Inserts get updated_at = now() from the column default; updates get it from
the set_updated_at() trigger. So the ingestion watermark sees every change.

Run it:
    python -m src.simulator.activity                 # default batch
    python -m src.simulator.activity --orders 50 --seed 42
"""
import argparse
import os
import random
import uuid

import psycopg2
from dotenv import load_dotenv

# Kaggle orders end in 2018. Anything purchased after this date was made by us,
# so the lifecycle step only moves simulated orders, never the historic ones.
SIM_EPOCH = "2020-01-01"

# Next status in the order lifecycle (Olist's own status values).
NEXT_STATUS = {
    "created": "approved",
    "approved": "invoiced",
    "invoiced": "processing",
    "processing": "shipped",
    "shipped": "delivered",
}
# The timestamp column that gets stamped when an order reaches that status.
STATUS_TIMESTAMP = {
    "approved": "order_approved_at",
    "shipped": "order_delivered_carrier_date",
    "delivered": "order_delivered_customer_date",
}

# Weights roughly match the real Olist distributions.
PAYMENT_TYPES = (["credit_card", "boleto", "voucher", "debit_card"], [74, 19, 5, 2])
REVIEW_SCORES = ([5, 4, 3, 2, 1], [57, 19, 8, 3, 13])

# Short Portuguese comments like the real dataset (useful later for RAG / sentiment).
REVIEW_COMMENTS = {
    "good": [
        "Produto chegou antes do prazo, muito bom!",            # arrived early, very good
        "Excelente qualidade, recomendo.",                       # excellent quality
        "Tudo certo, entrega rápida e bem embalado.",            # fast, well packed
        "Gostei muito, igual ao anúncio.",                       # same as advertised
    ],
    "neutral": [
        "Produto ok, mas a entrega demorou um pouco.",           # ok, delivery a bit slow
        "Atendeu as expectativas, nada demais.",                 # met expectations
    ],
    "bad": [
        "Produto não chegou até agora.",                         # still not arrived
        "Veio com defeito, quero devolver.",                     # defective, want refund
        "Recebi o produto errado.",                              # wrong product
        "Entrega muito atrasada, péssimo atendimento.",          # very late, bad service
    ],
}


def connect():
    # Same convention as the ingestion code: localhost on the Mac,
    # the Docker service name (postgres-oltp) inside the Airflow container.
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"), port=5432,
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def new_id():
    """32-char hex id, the same shape as Olist's ids."""
    return uuid.uuid4().hex


# ---------------------------------------------------------------- 1. new orders
def create_customer(cur, rng):
    """In Olist every order gets its own customer_id; customer_unique_id is the
    real person. So: 70% of orders come from an existing person, 30% from a new one."""
    cur.execute(
        "SELECT customer_unique_id, customer_zip_code_prefix, customer_city, customer_state "
        "FROM customers ORDER BY random() LIMIT 1"
    )
    unique_id, zip_prefix, city, state = cur.fetchone()
    if rng.random() < 0.3:
        unique_id = new_id()          # brand-new shopper (location borrowed from the sample)

    customer_id = new_id()
    cur.execute(
        "INSERT INTO customers (customer_id, customer_unique_id, customer_zip_code_prefix, "
        "customer_city, customer_state) VALUES (%s, %s, %s, %s, %s)",
        (customer_id, unique_id, zip_prefix, city, state),
    )
    return customer_id


def create_order(cur, rng):
    customer_id = create_customer(cur, rng)
    order_id = new_id()
    cur.execute(
        "INSERT INTO orders (order_id, customer_id, order_status, order_purchase_timestamp, "
        "order_estimated_delivery_date) "
        "VALUES (%s, %s, 'created', now(), now() + make_interval(days => %s))",
        (order_id, customer_id, rng.randint(10, 30)),
    )

    # Items: copy real (product, seller, price) combos so the data stays realistic.
    n_items = 1 if rng.random() < 0.9 else rng.randint(2, 3)
    cur.execute(
        "SELECT product_id, seller_id, price, freight_value "
        "FROM order_items ORDER BY random() LIMIT %s",
        (n_items,),
    )
    total = 0.0
    for item_no, (product_id, seller_id, price, freight) in enumerate(cur.fetchall(), start=1):
        price = round(float(price) * rng.uniform(0.9, 1.1), 2)       # small price drift
        freight = round(float(freight), 2)
        total += price + freight
        cur.execute(
            "INSERT INTO order_items (order_id, order_item_id, product_id, seller_id, "
            "shipping_limit_date, price, freight_value) "
            "VALUES (%s, %s, %s, %s, now() + interval '6 days', %s, %s)",
            (order_id, item_no, product_id, seller_id, price, freight),
        )

    pay_type = rng.choices(*PAYMENT_TYPES)[0]
    installments = rng.randint(1, 10) if pay_type == "credit_card" else 1
    cur.execute(
        "INSERT INTO order_payments (order_id, payment_sequential, payment_type, "
        "payment_installments, payment_value) VALUES (%s, 1, %s, %s, %s)",
        (order_id, pay_type, installments, round(total, 2)),
    )


# ---------------------------------------------------------- 2. order lifecycle
def advance_orders(cur, rng, move_prob, cancel_prob):
    """Each open simulated order moves one step forward with probability move_prob."""
    cur.execute(
        "SELECT order_id, order_status FROM orders "
        "WHERE order_purchase_timestamp >= %s AND order_status = ANY(%s)",
        (SIM_EPOCH, list(NEXT_STATUS)),
    )
    moved = canceled = 0
    for order_id, status in cur.fetchall():
        if status in ("created", "approved") and rng.random() < cancel_prob:
            cur.execute("UPDATE orders SET order_status = 'canceled' WHERE order_id = %s", (order_id,))
            canceled += 1
            continue
        if rng.random() >= move_prob:
            continue
        nxt = NEXT_STATUS[status]
        ts_col = STATUS_TIMESTAMP.get(nxt)
        if ts_col:   # column name comes from our own dict above, never from user input
            cur.execute(
                f"UPDATE orders SET order_status = %s, {ts_col} = now() WHERE order_id = %s",
                (nxt, order_id),
            )
        else:
            cur.execute("UPDATE orders SET order_status = %s WHERE order_id = %s", (nxt, order_id))
        moved += 1
    return moved, canceled


# ------------------------------------------------------------------ 3. reviews
def write_reviews(cur, rng, review_prob):
    """Some delivered (simulated) orders that have no review yet get one."""
    cur.execute(
        "SELECT o.order_id FROM orders o "
        "WHERE o.order_purchase_timestamp >= %s AND o.order_status = 'delivered' "
        "AND NOT EXISTS (SELECT 1 FROM order_reviews r WHERE r.order_id = o.order_id)",
        (SIM_EPOCH,),
    )
    written = 0
    for (order_id,) in cur.fetchall():
        if rng.random() >= review_prob:
            continue
        score = rng.choices(*REVIEW_SCORES)[0]
        mood = "good" if score >= 4 else "neutral" if score == 3 else "bad"
        # Like the real data, most reviews have a score but no text.
        message = rng.choice(REVIEW_COMMENTS[mood]) if rng.random() < 0.45 else None
        cur.execute(
            "INSERT INTO order_reviews (review_id, order_id, review_score, review_comment_message, "
            "review_creation_date, review_answer_timestamp) VALUES (%s, %s, %s, %s, now(), now())",
            (new_id(), order_id, score, message),
        )
        written += 1
    return written


# -------------------------------------------------------------- 4. master data
def move_people(cur, n):
    """A few customers and one seller change city -> UPDATEs on dimension tables
    (this is what SCD2 in the Silver layer will track later)."""
    cur.execute(
        """
        WITH movers AS (
            SELECT customer_id, row_number() OVER () AS rn
            FROM (SELECT customer_id FROM customers ORDER BY random() LIMIT %(n)s) x
        ), places AS (
            SELECT geolocation_zip_code_prefix AS zip, geolocation_city AS city,
                   geolocation_state AS state, row_number() OVER () AS rn
            FROM (SELECT * FROM geolocation ORDER BY random() LIMIT %(n)s) y
        )
        UPDATE customers c
        SET customer_zip_code_prefix = p.zip, customer_city = p.city, customer_state = p.state
        FROM movers m JOIN places p USING (rn)
        WHERE c.customer_id = m.customer_id
        """,
        {"n": n},
    )
    customers_moved = cur.rowcount
    cur.execute(
        """
        UPDATE sellers SET seller_zip_code_prefix = g.geolocation_zip_code_prefix,
                           seller_city = g.geolocation_city, seller_state = g.geolocation_state
        FROM (SELECT * FROM geolocation ORDER BY random() LIMIT 1) g
        WHERE seller_id = (SELECT seller_id FROM sellers ORDER BY random() LIMIT 1)
        """
    )
    return customers_moved, cur.rowcount


def main():
    load_dotenv()
    p = argparse.ArgumentParser(description="Simulate one batch of shop activity.")
    p.add_argument("--orders", type=int, default=20, help="new orders to create")
    p.add_argument("--move-prob", type=float, default=0.6, help="chance an open order advances")
    p.add_argument("--cancel-prob", type=float, default=0.03, help="chance an early order cancels")
    p.add_argument("--review-prob", type=float, default=0.7, help="chance a delivered order gets reviewed")
    p.add_argument("--movers", type=int, default=3, help="customers who change city")
    p.add_argument("--seed", type=int, default=None, help="fix randomness (repeatable runs)")
    args = p.parse_args()

    rng = random.Random(args.seed)
    conn = connect()
    try:
        # One transaction: either the whole batch lands, or none of it does.
        with conn, conn.cursor() as cur:
            if args.seed is not None:
                cur.execute("SELECT setseed(%s)", ((args.seed % 1000) / 1000,))
            # Advance/review FIRST so orders created in this batch stay 'created' for now.
            moved, canceled = advance_orders(cur, rng, args.move_prob, args.cancel_prob)
            reviews = write_reviews(cur, rng, args.review_prob)
            for _ in range(args.orders):
                create_order(cur, rng)
            customers_moved, sellers_moved = move_people(cur, args.movers)
    finally:
        conn.close()

    print("✅ Simulated activity committed:")
    print(f"   new orders         {args.orders}")
    print(f"   orders advanced    {moved}")
    print(f"   orders canceled    {canceled}")
    print(f"   reviews written    {reviews}")
    print(f"   customers moved    {customers_moved}")
    print(f"   sellers moved      {sellers_moved}")


if __name__ == "__main__":
    main()
