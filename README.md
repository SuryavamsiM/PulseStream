# PulseStream — Real-Time E-Commerce Clickstream & Cart Abandonment Pipeline

An end-to-end streaming data engineering and machine learning pipeline built with **Apache Kafka**, **Python**, **PostgreSQL**, **Scikit-learn**, and **Streamlit** to detect high-risk cart abandonments in real time and trigger automated retention offers.

---

## System Architecture
```text
[Clickstream Simulator (Python)]
               │
               ▼ (JSON Events)
      [Apache Kafka Broker]
               │
               ▼
[Stateful Stream Processor + Random Forest ML]
       ┌───────┴───────┐
       ▼               ▼
 [PostgreSQL]    [Automated Promo Alerts]
       │
       ▼
[Streamlit Live Analytics Dashboard]