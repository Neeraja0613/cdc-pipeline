import os
import json
import time
import psycopg2
from kafka import KafkaConsumer
from psycopg2.extras import execute_values

KAFKA_BROKER = os.getenv("KAFKA_BROKER")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC")
GROUP_ID = os.getenv("KAFKA_GROUP_ID")

DB_HOST = "target-db"
DB_NAME = os.getenv("TARGET_DB_NAME")
DB_USER = os.getenv("POSTGRES_USER")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD")


def get_db_connection():
    return psycopg2.connect(
        host=DB_HOST,
        database=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD
    )


def upsert_product(cursor, data):
    cursor.execute("""
        INSERT INTO products_replicated (id, name, price_dollars, source_created_at)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (id)
        DO UPDATE SET
            name = EXCLUDED.name,
            price_dollars = EXCLUDED.price_dollars,
            source_created_at = EXCLUDED.source_created_at;
    """, data)


def delete_product(cursor, product_id):
    cursor.execute("DELETE FROM products_replicated WHERE id = %s;", (product_id,))


def main():
    print("Starting consumer...")

    while True:
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                group_id=GROUP_ID,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')) if m else None,
                auto_offset_reset='earliest',
                enable_auto_commit=True
            )
            break
        except Exception as e:
            print("Kafka not ready, retrying...")
            time.sleep(5)

    while True:
        try:
            conn = get_db_connection()
            conn.autocommit = True
            break
        except Exception:
            print("DB not ready, retrying...")
            time.sleep(5)

    cursor = conn.cursor()

    for message in consumer:
        try:
            if message.value is None:
                print("Tombstone event received. Skipping.")
                continue

            payload = message.value.get("payload")
            if payload is None:
                continue

            op = payload.get("op")

            if op in ["c", "u"]:
                after = payload.get("after")
                if after:
                    product_id = after["id"]
                    name = after["name"]
                    price_dollars = after["price_cents"] / 100
                    created_at = after.get("created_at")

                    upsert_product(cursor, (
                        product_id,
                        name,
                        price_dollars,
                        created_at
                    ))
                    print(f"Upserted product {product_id}")

            elif op == "d":
                before = payload.get("before")
                if before:
                    delete_product(cursor, before["id"])
                    print(f"Deleted product {before['id']}")

        except Exception as e:
            print("Error processing message:", e)
            time.sleep(2)


if __name__ == "__main__":
    main()