# Real-time Fraud Detection with Kafka

Two streaming exercises built with **Apache Kafka** (via Docker), **confluent-kafka** (Python) and **scikit-learn**. Both simulate card transactions in real time and classify them as fraud / not fraud with a Logistic Regression model.

| Folder | Exercise | Kafka topics |
|---|---|---|
| [`deteccion_fraude/`](deteccion_fraude) | Single-topic pipeline: the **consumer** runs the model | `transacciones` |
| [`multioptic/`](multioptic) | Multi-topic pipeline: the **producer** runs the model and routes each transaction | `fraude`, `no_fraude` |

---

## Common infrastructure

Both exercises use the same `docker-compose.yml`: one Zookeeper node and one Kafka broker exposed on `localhost:9092`. The topics are created at start-up through `KAFKA_CREATE_TOPICS`.

```mermaid
flowchart LR
    subgraph Docker
        ZK[Zookeeper<br/>:2181] --- K[Kafka broker<br/>localhost:9092]
    end
    P[producer.py] -->|produce| K
    K -->|poll| C[consumer.py]
```

### The model (`fraud_detection.py`)

1. Loads `transactions.csv` (`amount`, `customer_age`, `card_type`, `country`, `fraud`).
2. One-hot encodes `card_type` and `country`.
3. Trains `StandardScaler + LogisticRegression` with `class_weight="balanced"` (only ~4.5% of transactions are fraud; without balancing the model never predicts fraud).
4. Prints a classification report on a stratified 80/20 split and saves the model to `fraud_model.pkl`.

---

## Exercise 1: `deteccion_fraude` (single topic)

The producer generates synthetic transactions and publishes them to one topic. The consumer loads the trained model, predicts each transaction and stores the result.

```mermaid
flowchart LR
    CSV[(transactions.csv)] -->|distributions| P[producer.py<br/>1 tx every 3 s]
    P -->|JSON| T[[topic: transacciones]]
    subgraph Kafka broker
        T
    end
    T --> C[consumer.py<br/>group: fraud-detection-group]
    M[(fraud_model.pkl)] -->|predict| C
    C --> OUT[(fraud_predictions.csv)]
```

**Producer** (`producer.py`)
- Reads `transactions.csv` to get the real distributions (mean/std of `amount` and `customer_age`, list of card types and countries).
- Every 3 seconds sends a random transaction as JSON to `transacciones`:
  ```json
  {"transaction_id": "tx_0", "amount": 174.52, "customer_age": 54,
   "card_type": "debit", "country": "FR", "timestamp": "2026-12-10T07:17:42"}
  ```

**Consumer** (`consumer.py`)
- Subscribes to `transacciones` (`auto.offset.reset = earliest`).
- One-hot encodes each message and aligns its columns with `model.feature_names_in_`.
- Prints the prediction and appends a row to `fraud_predictions.csv` with the transaction, `fraud_prediction` (0/1) and the prediction timestamp.

---

## Exercise 2: `multioptic` (one topic per class)

Built on top of Exercise 1 with minimal changes. The prediction moves to the producer, which publishes each transaction to a different topic depending on the result. The consumer only reads both topics and splits them into two files. Every message also carries the model **accuracy** (computed on the test set after training and saved with the model).

```mermaid
flowchart LR
    M[(fraud_model.pkl<br/>+ accuracy)] -->|predict| P[producer.py]
    CSV[(transactions.csv)] -->|distributions| P
    subgraph Kafka broker
        TF[[topic: fraude]]
        TN[[topic: no_fraude]]
    end
    P -->|pred = 1| TF
    P -->|pred = 0| TN
    TF --> C[consumer.py<br/>subscribed to both]
    TN --> C
    C --> F[(fraude.csv)]
    C --> N[(no_fraude.csv)]
```

**Changes compared with Exercise 1**

| File | Change |
|---|---|
| `fraud_detection.py` | Computes the accuracy on the test set and saves it together with the model |
| `producer.py` | Loads the model, predicts, adds `accuracy` to the message and produces to `fraude` or `no_fraude` |
| `consumer.py` | Subscribes to `["fraude", "no_fraude"]` and writes to `fraude.csv` / `no_fraude.csv` depending on `msg.topic()` |
| `docker-compose.yml` | `KAFKA_CREATE_TOPICS: "fraude:1:1,no_fraude:1:1"` |

---

## How to run (both exercises)

Requirements: Docker and Python 3.

```bash
cd deteccion_fraude        # or: cd multioptic
pip install -r requirements.txt
docker compose up -d       # starts Zookeeper + Kafka and creates the topics
python fraud_detection.py  # trains and saves fraud_model.pkl

# Terminal 1
python consumer.py
# Terminal 2
python producer.py         # Ctrl+C to stop
```

Stop the broker with `docker compose down`.

## Tech stack

Apache Kafka · Zookeeper · Docker Compose · Python · confluent-kafka · pandas · scikit-learn · joblib
