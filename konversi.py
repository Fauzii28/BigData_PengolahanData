import pandas as pd

# 1. Baca file Excel-nya
# Pastikan nama file .xlsx nya benar
file_excel = "data mentah eatopia.xlsx" 
df = pd.read_excel(file_excel)

# 2. Simpan menjadi CSV
# index=False agar tidak ada kolom angka tambahan di depan
df.to_csv("data_eatopia_bersih.csv", index=False)

print("Berhasil! File CSV baru telah dibuat dengan nama: data_eatopia_bersih.csv")