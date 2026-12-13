import json
import time
import random
import pandas as pd
from confluent_kafka import Producer
from datetime import datetime
import joblib

# Cargar el modelo entrenado
model, ACC = joblib.load('fraud_model.pkl').values()
print("Modelo cargado desde 'fraud_model.pkl'")

# Cargar datos del CSV para obtener las columnas esperadas
df = pd.read_csv("transactions.csv")
df = df.drop("transaction_id", axis=1)
df = pd.get_dummies(df, columns=["card_type", "country"], drop_first=True)

# Obtener las columnas esperadas por el modelo
expected_columns = df.drop("fraud", axis=1).columns.tolist()
print(f"Columnas esperadas por el modelo: {expected_columns}")

def prepare_transaction(transaction_data):
    """Prepara la transacción para predicción"""
    df_temp = pd.DataFrame([transaction_data])
    df_temp = df_temp.drop("transaction_id", axis=1)
    
    # One-hot encoding
    df_temp = pd.get_dummies(df_temp, columns=["card_type", "country"])
    
    # Asegurar que tenga todas las columnas esperadas
    for col in expected_columns:
        if col not in df_temp.columns:
            df_temp[col] = 0
    
    # Reordenar columnas
    df_temp = df_temp[expected_columns]
    
    return df_temp

df = pd.read_csv("transactions.csv")

# Extraer distribuciones de los datos
card_types = df['card_type'].unique().tolist()
countries = df['country'].unique().tolist()

# Calcular estadísticas
amount_mean = df['amount'].mean()
amount_std = df['amount'].std()
age_mean = df['customer_age'].mean()
age_std = df['customer_age'].std()

print(f"Card types: {card_types}")
print(f"Countries: {countries}")
print(f"Amount mean: {amount_mean:.2f}, std: {amount_std:.2f}")
print(f"Age mean: {age_mean:.2f}, std: {age_std:.2f}")

# Configurar Kafka Producer
conf = {'bootstrap.servers': 'localhost:9092'}
producer = Producer(conf)

transaction_counter = 0

def delivery_report(err, msg):
    if err is not None:
        print(f'Delivery failed for record: {err}')
    else:
        print(f'Mensaje entregado al topic {msg.topic()}')

try:
    print("Producer iniciado. Generando transacciones cada segundo...")
    print("Publicando en topics 'fraude' y 'no_fraude'")
    print("-" * 60)
    
    while True:
        # Generar transacción sintética cada segundo
        transaction = {
            'transaction_id': f'tx_{transaction_counter}',
            'amount': round(random.gauss(amount_mean, amount_std), 2),
            'customer_age': max(18, min(100, int(random.gauss(age_mean, age_std)))),
            'card_type': random.choice(card_types),
            'country': random.choice(countries),
            'timestamp': datetime.now().isoformat()
        }
        
        transaction['accuracy'] = ACC
        
        # Enviar a Kafka cada segundo
        producer.produce(
            "fraude" if model.predict(prepare_transaction(transaction))[0] else "no_fraude",
            value=json.dumps(transaction).encode('utf-8'),
            callback=delivery_report
        )
        producer.poll(0)
        transaction_counter += 1
        
        # Mostrar cada 3 transacciones (cada 3 segundos)
        if transaction_counter % 3 == 0:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Transacción #{transaction_counter}:")
            print(f"  {json.dumps(transaction, indent=2)}")
            print("-" * 60)
        
        time.sleep(3)

except KeyboardInterrupt:
    print("\nProducer detenido.")
finally:
    producer.flush()
    print("Producer cerrado.")