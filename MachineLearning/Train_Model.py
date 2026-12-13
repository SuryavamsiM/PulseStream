import os
import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, roc_auc_score

def generate_training_data(n_samples: int = 5000) -> pd.DataFrame:
    np.random.seed(42)
    page_views = np.random.randint(1, 25, n_samples)
    cart_items = np.random.randint(1, 8, n_samples)
    cart_value = np.round(cart_items * np.random.uniform(250, 3500, n_samples), 2)
    session_duration = np.random.randint(15, 1800, n_samples)
    idle_seconds = np.random.randint(0, 600, n_samples)

    # Higher cart value + long idle time + fewer views per item increases abandonment odds
    risk_score = (
        0.00015 * cart_value
        + 0.004 * idle_seconds
        - 0.06 * page_views
        + np.random.normal(0, 0.4, n_samples)
    )
    abandoned = (risk_score > 0.65).astype(int)

    return pd.DataFrame({
        "page_views": page_views,
        "cart_items": cart_items,
        "cart_value": cart_value,
        "session_duration_sec": session_duration,
        "idle_seconds": idle_seconds,
        "abandoned": abandoned
    })

def main():
    df = generate_training_data()
    features = ["page_views", "cart_items", "cart_value", "session_duration_sec", "idle_seconds"]
    X = df[features]
    y = df["abandoned"]

    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

    model = RandomForestClassifier(n_estimators=120, max_depth=8, random_state=42)
    model.fit(X_train, y_train)

    preds = model.predict(X_test)
    probs = model.predict_proba(X_test)[:, 1]
    print(f"ROC-AUC Score: {roc_auc_score(y_test, probs):.4f}")
    print(classification_report(y_test, preds))

    os.makedirs("ml", exist_ok=True)
    model_path = os.path.join("ml", "abandonment_model.pkl")
    joblib.dump(model, model_path)
    print(f"Model saved to {model_path}")

if __name__ == "__main__":
    main()