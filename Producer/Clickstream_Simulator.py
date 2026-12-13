import json
import random
import time
import uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "clickstream-events"

CATEGORIES = ["Electronics", "Fashion", "Home & Kitchen", "Groceries", "Fitness"]
PRODUCTS = {
    "Electronics": [("Wireless Earbuds", 2499), ("Smartwatch", 4999), ("Mechanical Keyboard", 3499)],
    "Fashion": [("Running Shoes", 2999), ("Denim Jacket", 2199), ("Backpack", 1499)],
    "Home & Kitchen": [("Air Fryer", 5499), ("Coffee Maker", 3299), ("Desk Lamp", 899)],
    "Groceries": [("Organic Honey", 450), ("Almonds 1kg", 850), ("Olive Oil", 1100)],
    "Fitness": [("Yoga Mat", 799), ("Dumbbell Set", 2499), ("Whey Protein", 2899)],
}

def create_producer():
    return KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8")
    )

def main():
    producer = create_producer()
    active_sessions = {}
    print(f"Streaming clickstream events to Kafka topic '{TOPIC_NAME}'...")

    try:
        while True:
            # Maintain a pool of ~25 active user sessions
            if len(active_sessions) < 25 or random.random() < 0.3:
                sid = f"sess_{uuid.uuid4().hex[:8]}"
                uid = f"user_{random.randint(1000, 9999)}"
                cat = random.choice(CATEGORIES)
                active_sessions[sid] = {
                    "user_id": uid,
                    "category": cat,
                    "cart_items": 0,
                    "cart_value": 0.0,
                    "start_ts": time.time()
                }
                event_type = "page_view"
                price = 0.0
                product = random.choice(PRODUCTS[cat])[0]
            else:
                sid = random.choice(list(active_sessions.keys()))
                sess = active_sessions[sid]
                cat = sess["category"]
                product, price = random.choice(PRODUCTS[cat])

                if sess["cart_items"] == 0:
                    event_type = random.choices(["page_view", "add_to_cart"], weights=[0.5, 0.5])[0]
                else:
                    event_type = random.choices(
                        ["page_view", "add_to_cart", "remove_from_cart", "checkout", "idle_ping"],
                        weights=[0.25, 0.25, 0.10, 0.15, 0.25]
                    )[0]

                if event_type == "add_to_cart":
                    sess["cart_items"] += 1
                    sess["cart_value"] += price
                elif event_type == "remove_from_cart" and sess["cart_items"] > 0:
                    sess["cart_items"] -= 1
                    sess["cart_value"] = max(0.0, sess["cart_value"] - price)

            event = {
                "event_id": uuid.uuid4().hex[:10],
                "session_id": sid,
                "user_id": active_sessions[sid]["user_id"],
                "event_type": event_type,
                "category": active_sessions[sid]["category"],
                "product": product,
                "price": price,
                "timestamp": datetime.now(timezone.utc).isoformat()
            }

            producer.send(TOPIC_NAME, key=sid, value=event)
            print(f"[{event['event_type'].upper()}] {sid} | {event['category']} | ₹{price}")

            if event_type == "checkout":
                del active_sessions[sid]

            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nStopping clickstream simulator...")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
    main()