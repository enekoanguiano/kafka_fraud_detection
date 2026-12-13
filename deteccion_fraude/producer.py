import json
import time
import random
import pandas as pd
from confluent_kafka import Producer
from datetime import datetime

# Cargar datos del CSV para obtener estadísticas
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
    print("Publicando en topic 'transacciones'")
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
        
        # Enviar a Kafka cada segundo
        producer.produce(
            'transacciones',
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