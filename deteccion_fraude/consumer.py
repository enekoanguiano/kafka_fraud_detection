from confluent_kafka import Consumer
import csv
import json
import time
import pandas as pd
import joblib
from datetime import datetime

# Cargar el modelo entrenado
model = joblib.load('fraud_model.pkl')
print("Modelo cargado desde 'fraud_model.pkl'")

# Cargar datos del CSV para obtener las columnas esperadas
df_reference = pd.read_csv("transactions.csv")
df_reference = df_reference.drop("transaction_id", axis=1)
df_reference = pd.get_dummies(df_reference, columns=["card_type", "country"], drop_first=True)

# Obtener las columnas esperadas por el modelo
expected_columns = df_reference.drop("fraud", axis=1).columns.tolist()
print(f"Columnas esperadas por el modelo: {expected_columns}")

conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'fraud-detection-group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)
consumer.subscribe(['transacciones'])

def prepare_transaction(transaction_data):
    """Prepara la transacción para predicción"""
    df_temp = pd.DataFrame([transaction_data])
    df_temp = df_temp.drop("transaction_id", axis=1)
    
    # One-hot encoding
    df_temp = pd.get_dummies(df_temp, columns=["card_type", "country"], drop_first=True)
    
    # Asegurar que tenga todas las columnas esperadas
    for col in expected_columns:
        if col not in df_temp.columns:
            df_temp[col] = 0
    
    # Reordenar columnas
    df_temp = df_temp[expected_columns]
    
    return df_temp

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
                    
                    # Preparar los datos para la predicción
                    X_transaction = prepare_transaction(transaction_data)
                    
                    # Hacer la predicción
                    fraud_prediction = model.predict(X_transaction)[0]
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
                    writer.writerow([
                        transaction_data['transaction_id'],
                        transaction_data['timestamp'],
                        transaction_data['amount'],
                        transaction_data['customer_age'],
                        transaction_data['card_type'],
                        transaction_data['country'],
                        fraud_prediction,
                        prediction_timestamp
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