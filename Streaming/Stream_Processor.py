import json
import time
import joblib
import pandas as pd
import psycopg2
from kafka import KafkaConsumer

KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "clickstream-events"
MODEL_PATH = "ml/abandonment_model.pkl"

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "pulsestream",
    "user": "admin",
    "password": "password123"
}

def get_db_connection():
    return psycopg2.connect(**DB_CONFIG)

def main():
    model = joblib.load(MODEL_PATH)
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=[KAFKA_BROKER],
        auto_offset_reset="latest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8"))
    )
    conn = get_db_connection()
    conn.autocommit = True
    cur = conn.cursor()

    sessions = {}
    alerted_sessions = set()
    print("Stream processor listening for events and scoring carts in real time...")

    for message in consumer:
        ev = message.value
        sid = ev["session_id"]
        now = time.time()

        if sid not in sessions:
            sessions[sid] = {
                "user_id": ev["user_id"],
                "category": ev["category"],
                "page_views": 0,
                "cart_items": 0,
                "cart_value": 0.0,
                "start_time": now,
                "last_active_time": now,
                "status": "ACTIVE"
            }

        s = sessions[sid]
        idle_seconds = int(now - s["last_active_time"])
        if ev["event_type"] != "idle_ping":
            s["last_active_time"] = now

        if ev["event_type"] == "page_view":
            s["page_views"] += 1
        elif ev["event_type"] == "add_to_cart":
            s["cart_items"] += 1
            s["cart_value"] += float(ev["price"])
        elif ev["event_type"] == "remove_from_cart" and s["cart_items"] > 0:
            s["cart_items"] -= 1
            s["cart_value"] = max(0.0, s["cart_value"] - float(ev["price"]))
        elif ev["event_type"] == "checkout":
            s["status"] = "CONVERTED"

        duration_sec = max(1, int(now - s["start_time"]))

        # Predict abandonment probability for active carts with items
        if s["cart_items"] > 0 and s["status"] == "ACTIVE":
            features = pd.DataFrame([{
                "page_views": s["page_views"],
                "cart_items": s["cart_items"],
                "cart_value": s["cart_value"],
                "session_duration_sec": duration_sec,
                "idle_seconds": idle_seconds
            }])
            prob = float(model.predict_proba(features)[0][1])
            if prob >= 0.75:
                s["status"] = "AT_RISK"
        else:
            prob = 0.0

        # Upsert live session state into PostgreSQL
        cur.execute("""
            INSERT INTO session_metrics (
                session_id, user_id, category, page_views, cart_items,
                cart_value, session_duration_sec, abandonment_prob, status, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
            ON CONFLICT (session_id) DO UPDATE SET
                page_views = EXCLUDED.page_views,
                cart_items = EXCLUDED.cart_items,
                cart_value = EXCLUDED.cart_value,
                session_duration_sec = EXCLUDED.session_duration_sec,
                abandonment_prob = EXCLUDED.abandonment_prob,
                status = EXCLUDED.status,
                updated_at = CURRENT_TIMESTAMP;
        """, (
            sid, s["user_id"], s["category"], s["page_views"], s["cart_items"],
            round(s["cart_value"], 2), duration_sec, round(prob, 4), s["status"]
        ))

        # Trigger retention promo alert once per high-risk session
        if s["status"] == "AT_RISK" and sid not in alerted_sessions:
            alerted_sessions.add(sid)
            promo = "SAVE10NOW" if s["cart_value"] < 5000 else "VIP15OFF"
            cur.execute("""
                INSERT INTO promo_alerts (session_id, user_id, cart_value, abandonment_prob, promo_code)
                VALUES (%s, %s, %s, %s, %s);
            """, (sid, s["user_id"], round(s["cart_value"], 2), round(prob, 4), promo))
            print(f"[ALERT] High abandonment risk ({prob:.1%}) for {sid} (₹{s['cart_value']:.0f}) -> Sent {promo}")

if __name__ == "__main__":
    main()