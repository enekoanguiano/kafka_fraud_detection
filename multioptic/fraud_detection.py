import joblib
import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import classification_report
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import accuracy_score


df = pd.read_csv("transactions.csv")

# ---------------------------------------------------------------------
# 2. Preprocesamiento
# ---------------------------------------------------------------------

# Descartar la columna de ID
df = df.drop(["transaction_id", "timestamp"], axis=1, errors="ignore")

# One-hot encoding
cat_cols = [c for c in ["card_type", "country"] if c in df.columns]
df_encoded = pd.get_dummies(df, columns=cat_cols, drop_first=True)

X = df_encoded.drop("fraud", axis=1)
y = df_encoded["fraud"]

# Split
X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42, stratify=y
)

# ---------------------------------------------------------------------
# 3. Entrenar modelo
# ---------------------------------------------------------------------
model = Pipeline([
    ("scaler", StandardScaler()),
    ("classifier", LogisticRegression(max_iter=1000, random_state=42, class_weight="balanced")),
])
model.fit(X_train, y_train)

# Añadir accuracy
acc = accuracy_score(y_test, model.predict(X_test))
joblib.dump({"model": model, "accuracy": acc}, "fraud_model.pkl")

# ---------------------------------------------------------------------
# 4. Evaluación
# ---------------------------------------------------------------------
y_pred = model.predict(X_test)
print("=== Classification Report ===")
print(classification_report(y_test, y_pred))

# ---------------------------------------------------------------------
# 5. Guardar modelo en .pkl
# ---------------------------------------------------------------------
print("Modelo guardado en 'fraud_model.pkl'")