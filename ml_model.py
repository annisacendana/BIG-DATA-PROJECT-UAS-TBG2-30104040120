from pyspark.sql import SparkSession
import pandas as pd
from sklearn.linear_model import LinearRegression
import joblib

# Membuat Spark Session
spark = SparkSession.builder \
    .appName("CampusML") \
    .getOrCreate()

# Baca parquet dataset AI
input_path = "/mnt/d/Tugas Kuliah Semester 6/uas_tbg_230104040120/output/ml_attendance"

df = spark.read.parquet(input_path)

# Convert ke pandas
pdf = df.toPandas()

# Feature dan target
X = pdf[["hour"]]
y = pdf["attendance_count"]

# Model Linear Regression
model = LinearRegression()
model.fit(X, y)

# Simpan model
joblib.dump(
    model,
    "/mnt/d/Tugas Kuliah Semester 6/uas_tbg_230104040120/campus_model.pkl"
)

print("Model AI berhasil dibuat!")

spark.stop()