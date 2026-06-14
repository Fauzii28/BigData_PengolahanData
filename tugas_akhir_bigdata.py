import os
import sys
import findspark

# 1. INISIALISASI (PENTING)
findspark.init(r"C:\spark") 

os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.19.10-hotspot"
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, hour, sum as _sum
import matplotlib.pyplot as plt

try:
    # Membuat Sesi Spark
    spark = SparkSession.builder \
        .appName("Analisis Penjualan Eatopia") \
        .master("local[*]") \
        .config("spark.sql.warehouse.dir", "file:///C:/tmp/hive") \
        .getOrCreate()

    print("\n[STEP 1] Ingestion: Membaca data CSV...")
    df = spark.read.csv("eatopia_50mb_identik.csv", header=True, inferSchema=True)

    print("[STEP 2] Processing: Membersihkan data dan format waktu...")
    df_cleaned = df.withColumn(
        "Created At", 
        to_timestamp(col("Created At"), "d/M/yyyy, HH.mm.ss")
    ).dropna()

    print("[STEP 3] Analysis: Menghitung total penjualan per produk...")
    top_products = df_cleaned.groupBy("Product Name") \
        .agg(_sum("Quantity").alias("Total_Terjual")) \
        .orderBy(col("Total_Terjual").desc()) \
        .limit(10)

    top_products.show()

    # --- ANALISIS TAMBAHAN ---
    print("[STEP 4] Analysis: Mencari jam sibuk pesanan...")
    busy_hours = df_cleaned.withColumn("Jam", hour(col("Created At"))) \
        .groupBy("Jam") \
        .count() \
        .orderBy("Jam")
    
    busy_hours.show(24)

    # --- TAHAP 5: VISUALIZATION (SCATTER PLOT) ---
    print("[STEP 5] Visualization: Menampilkan grafik scatter...")
    data_grafik = top_products.toPandas()

    plt.figure(figsize=(12, 7))
    
    # Membuat Scatter Plot
    # s = ukuran titik (dikalikan 0.5 agar tidak terlalu besar jika datanya 50MB)
    # c = warna titik berdasarkan jumlah terjual
    scatter = plt.scatter(
        data_grafik['Product Name'], 
        data_grafik['Total_Terjual'], 
        s=data_grafik['Total_Terjual'] * 0.1,  # Ukuran titik dinamis
        c=data_grafik['Total_Terjual'],       # Gradasi warna
        cmap='viridis',                       # Skema warna
        alpha=0.6,                            # Transparansi
        edgecolors="black", 
        linewidths=1
    )

    # Menambahkan Colorbar sebagai legenda warna
    plt.colorbar(scatter, label='Skala Volume Penjualan')

    # Pengaturan Label
    plt.xlabel('Nama Produk', fontweight='bold')
    plt.ylabel('Total Terjual (Quantity)', fontweight='bold')
    plt.title('Distribusi Penjualan 10 Produk Teratas Eatopia', fontsize=15, pad=15)
    
    # Memutar label sumbu X agar terbaca jelas
    plt.xticks(rotation=45, ha='right')
    
    # Menambahkan grid tipis agar posisi titik mudah dibaca
    plt.grid(True, linestyle='--', alpha=0.5)

    # Menambahkan angka di atas setiap titik
    for i in range(len(data_grafik)):
        plt.annotate(
            int(data_grafik['Total_Terjual'][i]), 
            (data_grafik['Product Name'][i], data_grafik['Total_Terjual'][i]),
            textcoords="offset points", 
            xytext=(0,10), 
            ha='center', 
            fontsize=10, 
            fontweight='bold'
        )

    print("[STEP 6] Visualization: Menampilkan grafik tren jam sibuk...")
    
    # 1. Konversi data jam dari Spark ke Pandas
    data_jam = busy_hours.toPandas()
    
    # 2. Pastikan datanya urut dari jam 0 sampai 23
    data_jam = data_jam.sort_values(by='Jam')

    # 3. Membuat jendela grafik baru (Figure ke-2)
    plt.figure(figsize=(10, 5))
    
    # 4. Menggambar grafik garis (Line Chart)
    plt.plot(
        data_jam['Jam'],           # Sumbu X (Jam)
        data_jam['count'],         # Sumbu Y (Jumlah pesanan)
        marker='o',                # Bentuk titik di setiap jam
        color='crimson',           # Warna garis merah gelap
        linewidth=2.5,             # Ketebalan garis
        markersize=8               # Ukuran titik
    )
    
    # Memberikan efek warna transparan di bawah garis (opsional agar cantik)
    plt.fill_between(data_jam['Jam'], data_jam['count'], color='crimson', alpha=0.1)

    # 5. Pengaturan Label dan Judul
    plt.title('Tren Waktu Pemesanan (Jam Sibuk) - Eatopia', fontsize=14, fontweight='bold', pad=15)
    plt.xlabel('Jam (00:00 - 23:00)', fontsize=12)
    plt.ylabel('Jumlah Transaksi', fontsize=12)
    
    # Memaksa sumbu X untuk menampilkan angka 0 sampai 23 secara lengkap
    plt.xticks(range(0, 24)) 
    
    plt.grid(True, linestyle='--', alpha=0.6)
    plt.tight_layout()
    # =======================================================

    print("\n[SUCCESS] Proses Selesai! Kedua grafik akan muncul.")
    
    # Perintah ini akan memunculkan KEDUA grafik sekaligus
    plt.show()

except Exception as e:
    print(f"\n[ERROR]: {e}")

finally:
    if 'spark' in locals():
        spark.stop()