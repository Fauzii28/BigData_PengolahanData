import pandas as pd
import os

# 1. Baca data asli yang sudah bersih
file_sumber = 'data_eatopia_bersih.csv'
df_asli = pd.read_csv(file_sumber)

# 2. Hitung ukuran file asli dalam Bytes
ukuran_asli = os.path.getsize(file_sumber)
target_ukuran = 50 * 1024 * 1024  # 50 MB dalam Bytes

# 3. Hitung berapa kali data harus dikali (duplikasi)
# Kita tambah sedikit (+5) untuk memastikan lebih dari 50MB
jumlah_kali = (target_ukuran // ukuran_asli) + 5

print(f"Ukuran file asli: {ukuran_asli / 1024:.2f} KB")
print(f"Data akan dikali sebanyak: {jumlah_kali} kali")

# 4. Proses penggandaan
# Kita tumpuk data yang sama berulang-ulang
df_raksasa = pd.concat([df_asli] * jumlah_kali, ignore_index=True)

# 5. Simpan ke file baru
file_output = 'eatopia_50mb_identik.csv'
df_raksasa.to_csv(file_output, index=False)

# Cek hasil akhir
ukuran_akhir = os.path.getsize(file_output) / (1024 * 1024)
print(f"\nSelesai! File '{file_output}' berhasil dibuat.")
print(f"Jumlah baris total: {len(df_raksasa):,}")
print(f"Ukuran file akhir: {ukuran_akhir:.2f} MB")