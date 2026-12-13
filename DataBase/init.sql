CREATE TABLE IF NOT EXISTS session_metrics (
    session_id VARCHAR(50) PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    category VARCHAR(50),
    page_views INT DEFAULT 0,
    cart_items INT DEFAULT 0,
    cart_value NUMERIC(10, 2) DEFAULT 0.00,
    session_duration_sec INT DEFAULT 0,
    abandonment_prob NUMERIC(5, 4) DEFAULT 0.0000,
    status VARCHAR(20) DEFAULT 'ACTIVE',
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS promo_alerts (
    alert_id SERIAL PRIMARY KEY,
    session_id VARCHAR(50) NOT NULL,
    user_id VARCHAR(50) NOT NULL,
    cart_value NUMERIC(10, 2),
    abandonment_prob NUMERIC(5, 4),
    promo_code VARCHAR(30),
    triggered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_session_status ON session_metrics(status);
CREATE INDEX idx_alerts_time ON promo_alerts(triggered_at DESC);