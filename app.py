import streamlit as st
from pyspark.sql import SparkSession
import pandas as pd
import plotly.express as px
import joblib

# ====================================
# Spark Session
# ====================================
spark = SparkSession.builder \
    .appName("CampusDashboard") \
    .getOrCreate()

# ====================================
# Load Data
# ====================================
attendance_total = spark.read.parquet(
    "/mnt/d/Tugas Kuliah Semester 6/uas_tbg_230104040120/output/attendance_total"
)

attendance_time = spark.read.parquet(
    "/mnt/d/Tugas Kuliah Semester 6/uas_tbg_230104040120/output/attendance_time"
)

# Convert ke pandas
total_df = attendance_total.toPandas()
time_df = attendance_time.toPandas()

# Rapikan kolom waktu
time_df["start_time"] = time_df["window"].apply(
    lambda x: x["start"]
)

# ====================================
# Load Model AI
# ====================================
model = joblib.load(
    "/mnt/d/Tugas Kuliah Semester 6/uas_tbg_230104040120/campus_model.pkl"
)

# ====================================
# Dashboard Title
# ====================================
st.title("🎓 Smart Campus Attendance Analytics")

st.write("Dashboard Analisis Kepadatan Mahasiswa")

# ====================================
# Sidebar Filter Gedung
# ====================================
selected_building = st.sidebar.selectbox(
    "Pilih Gedung",
    total_df["building"].unique()
)

# Filter Data
filtered_total = total_df[
    total_df["building"] == selected_building
]

filtered_time = time_df[
    time_df["building"] == selected_building
]

# ====================================
# KPI Total Mahasiswa
# ====================================
total_attendance = filtered_total[
    "total_attendance"
].sum()

st.metric(
    "Total Mahasiswa",
    int(total_attendance)
)

# ====================================
# Grafik Tren Kehadiran
# ====================================
st.subheader("📈 Tren Kehadiran")

fig = px.line(
    filtered_time,
    x="start_time",
    y="attendance_total",
    title=f"Tren Kehadiran - {selected_building}"
)

st.plotly_chart(fig)

# ====================================
# Prediksi Kepadatan Kampus
# ====================================
st.subheader("🤖 Prediksi Kepadatan")

hour_input = st.slider(
    "Pilih Jam",
    0,
    23,
    12
)

prediction = model.predict([[hour_input]])

st.success(
    f"Prediksi jumlah mahasiswa jam {hour_input}: "
    f"{int(prediction[0])} mahasiswa"
)

spark.stop()