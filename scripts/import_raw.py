import pandas as pd
from sqlalchemy import create_engine
import urllib

# Chuỗi kết nối vào SQL Server
params = urllib.parse.quote_plus("DRIVER={ODBC Driver 17 for SQL Server};SERVER=localhost,1433;DATABASE=FlightBooking;UID=sa;PWD=Password123!;TrustServerCertificate=yes")
engine = create_engine(f"mssql+pyodbc:///?odbc_connect={params}", fast_executemany=True)

files_to_import = {
    'business': 'business.csv',
    'economy': 'economy.csv',
    'Clean_Dataset': 'Clean_Dataset.csv'
}

print("Bắt đầu import NGGUYÊN BẢN 3 file CSV vào SQL Server làm 3 bảng mới...")

for table_name, file_name in files_to_import.items():
    print(f"--- Đang đọc file {file_name} ---")
    try:
        # Đọc file CSV
        df = pd.read_csv(file_name)
        
        # Đẩy thẳng vào SQL thành một bảng hoàn toàn mới, y hệt file gốc
        print(f"Đang đẩy {len(df)} dòng vào bảng '{table_name}'...")
        df.to_sql(table_name, con=engine, if_exists='replace', index=False)
        
        print(f"✅ Đã tạo bảng {table_name} thành công, giống y hệt file Excel gốc!")
        
    except Exception as e:
        print(f"❌ Lỗi khi import {file_name}: {e}")

print("\nHoàn tất! Bạn có thể vào SSMS Refresh lại và sẽ thấy 3 bảng mới tinh xuất hiện.")
