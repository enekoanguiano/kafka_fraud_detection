from confluent_kafka import Consumer
import csv
import json
import time
import pandas as pd
from datetime import datetime

conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'fraud-detection-group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)
consumer.subscribe(['fraude', 'no_fraude'])

if __name__ == "__main__":
    print("Consumer iniciado. Leyendo del topic 'transacciones'")
    print("-" * 80)
    try:
        # Abrir el fichero CSV para escribir resultados
        with open('fraud_predictions.csv', 'a', newline='', encoding='utf-8') as csv_file:
            writer = csv.writer(csv_file)
            writer.writerow(['transaction_id', 'timestamp', 'amount', 'customer_age', 'card_type', 'country', 'fraud_prediction', 'timestamp_prediccion'])
            
            while True:
                msg = consumer.poll(1.0)
                
                if msg is None:
                    continue
                if msg.error():
                    print(f"Consumer error: {msg.error()}")
                    continue
                
                # Leer el mensaje y decodificarlo
                try:
                    mensaje_json = msg.value().decode('utf-8')
                    transaction_data = json.loads(mensaje_json)
                                        
                    # Hacer la predicción
                    fraud_prediction = msg.topic()
                    prediction_timestamp = datetime.now().isoformat()
                    
                    print(f"Transacción: {transaction_data['transaction_id']}")
                    print(f"  - Monto: ${transaction_data['amount']:.2f}")
                    print(f"  - Edad: {transaction_data['customer_age']}")
                    print(f"  - Tipo tarjeta: {transaction_data['card_type']}")
                    print(f"  - País: {transaction_data['country']}")
                    print(f"  - Timestamp: {transaction_data['timestamp']}")
                    print(f"  - PREDICCIÓN FRAUDE: {'SI' if fraud_prediction == 1 else 'NO'}")
                    print("-" * 80)
                    
                    # Guardar en el CSV
                    writer = csv.writer(open(f"{msg.topic()}.csv", 'a', newline='', buffering=1))
                    writer.writerow([
                        transaction_data['transaction_id'],
                        transaction_data['timestamp'],
                        transaction_data['amount'],
                        transaction_data['customer_age'],
                        transaction_data['card_type'],
                        transaction_data['country'],
                        fraud_prediction,
                        prediction_timestamp,
                        transaction_data['accuracy']
                    ])
                    csv_file.flush()
                    
                except json.JSONDecodeError as e:
                    print(f"Error decodificando JSON: {e}")
                except Exception as e:
                    print(f"Error procesando transacción: {e}")
                
    except KeyboardInterrupt:
        print("\nConsumer detenido.")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        consumer.close()
        print("Consumer cerrado.")