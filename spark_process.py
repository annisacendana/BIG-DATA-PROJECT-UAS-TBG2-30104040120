from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    sum,
    window,
    hour,
    col
)

# Membuat Spark Session
spark = SparkSession.builder \
    .appName("CampusAttendanceProcessing") \
    .getOrCreate()

# Path parquet input
input_path = "/mnt/d/Tugas Kuliah Semester 6/uas_tbg_230104040120/output/raw_attendance"

# Membaca parquet
df = spark.read.parquet(input_path)

# Ubah timestamp ke format timestamp Spark
df = df.withColumn(
    "timestamp",
    col("timestamp").cast("timestamp")
)

# ====================================
# 1. Total mahasiswa per gedung
# ====================================
attendance_total = df.groupBy("building") \
    .agg(sum("attendance_count")
    .alias("total_attendance"))

attendance_total.show()

# Simpan parquet
attendance_total.write.mode("overwrite").parquet(
    "/mnt/d/Tugas Kuliah Semester 6/uas_tbg_230104040120/output/attendance_total"
)

# ====================================
# 2. Tren kehadiran per 20 menit
# ====================================
attendance_time = df.groupBy(
    window("timestamp", "20 minutes"),
    "building"
).agg(
    sum("attendance_count")
    .alias("attendance_total")
)

attendance_time.show()

attendance_time.write.mode("overwrite").parquet(
    "/mnt/d/Tugas Kuliah Semester 6/uas_tbg_230104040120/output/attendance_time"
)

# ====================================
# 3. Dataset AI berdasarkan jam
# ====================================
ml_attendance = df.withColumn(
    "hour",
    hour("timestamp")
).select(
    "hour",
    "attendance_count"
)

ml_attendance.show()

ml_attendance.write.mode("overwrite").parquet(
    "/mnt/d/Tugas Kuliah Semester 6/uas_tbg_230104040120/output/ml_attendance"
)

print("Transformasi Spark berhasil!")

spark.stop()