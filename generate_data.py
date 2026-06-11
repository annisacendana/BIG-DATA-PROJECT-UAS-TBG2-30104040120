from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)
from datetime import datetime, timedelta
import random

# Membuat Spark Session
spark = SparkSession.builder \
.appName("CampusFlow") \
.getOrCreate()

# List Gedung
buildings = [
    "Fakultas Sains dan Teknologi",
    "Fakultas Tarbiyah",
    "Fakultas Ushuluddin dan Humainiora",
    "Fakultas Ekonomi dan Bisnis",
    "Fakultas Syariah",
    "Fakultas Dakwah dan Ilmu Komunikasi",
    "Perpustakaan",
    "Auditorium",
    "Rektorat", 
    "Kantin"
]

# Waktu Awal
start_time = datetime.now()

# Menyimpan Data
data = []

# Generate Data 100 Menit
for minute in range(100):
    current_time = start_time + timedelta(minutes=minute)

    for building in buildings:
        attendance_count = random.randint(20, 300)

        data.append((
            current_time.strftime("%Y-%m-%d %H:%M:%S"),
            building,
            attendance_count
        ))

       # Schema dataframe
schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("building", StringType(), True),
    StructField("attendance_count", IntegerType(), True)
])

# Membuat DataFrame
df = spark.createDataFrame(data, schema=schema)

# Menampilkan data
df.show(10)

# Simpan ke parquet
output_path = "/mnt/d/Tugas Kuliah Semester 6/uas_tbg_230104040120/output/raw_attendance"

df.write.mode("overwrite").parquet(output_path)

print("Data berhasil disimpan ke parquet!")

# Stop Spark
spark.stop()