import os
import pandas as pd
import joblib

from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestClassifier
from sklearn.preprocessing import OneHotEncoder
from sklearn.compose import ColumnTransformer
from sklearn.pipeline import Pipeline
from sklearn.metrics import accuracy_score, classification_report


DATASET = "data/cleaned/air_quality_cleaned.csv"
MODEL = "models/pollution_model.joblib"


# Load data
df = pd.read_csv(DATASET)
print("Rows:", len(df))

# Create target
def pollution_level(pm25):
    if pm25 < 60:
        return "Low"
    elif pm25 < 120:
        return "Moderate"
    elif pm25 <= 250:
        return "High"
    return "Critical"

df["pollution_level"] = df["pm25"].apply(pollution_level)

# Date features
df["date"] = pd.to_datetime(df["date"])
df["month"] = df["date"].dt.month

# Features
numeric = ["pm10","o3","no2","so2","co","month"]
categorical = ["city","location"]

X = df[numeric + categorical]
y = df["pollution_level"]

# Train/test split
X_train, X_test, y_train, y_test = train_test_split(X,y,test_size=0.20,random_state=42,stratify=y)

# Encode categorical columns
preprocessor = ColumnTransformer([
    ("categorical",OneHotEncoder(handle_unknown="ignore"),categorical)
], remainder="passthrough")

# Random Forest
model = Pipeline([
    ("preprocessor", preprocessor),
    (
        "classifier",
        RandomForestClassifier(
            n_estimators=150,
            max_depth=20,
            min_samples_leaf=2,
            random_state=42,
            n_jobs=2
        )
    )
])

# Train
print("Training model...")
model.fit(X_train, y_train)
print("Training completed!")

# Evaluate
predictions = model.predict(X_test)
accuracy = accuracy_score(y_test,predictions)

print()
print("MODEL PERFORMANCE")
print(f"Accuracy: {accuracy * 100:.2f}%")

print()
print("Classification Report:")
print(classification_report(y_test,predictions))

# Save
os.makedirs("models", exist_ok=True)

joblib.dump(model,MODEL)

print()
print("Model saved:")
print(MODEL)