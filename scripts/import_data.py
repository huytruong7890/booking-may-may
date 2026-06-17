import pandas as pd
from sqlalchemy import create_engine
import urllib

# Sử dụng đúng tên database là FlightBooking (đã được cấu hình CDC) thay vì FlightBookingDB
params = urllib.parse.quote_plus("DRIVER={ODBC Driver 17 for SQL Server};SERVER=localhost,1433;DATABASE=FlightBooking;UID=sa;PWD=Password123!;TrustServerCertificate=yes")
engine = create_engine(f"mssql+pyodbc:///?odbc_connect={params}")

files = {
    'pnr_records': 'pnr_records.csv',
    'passengers': 'passengers.csv',
    'flight_segments': 'flight_segments.csv',
    'tickets': 'tickets.csv',
    'payments': 'payments.csv',
    'booking_events': 'booking_events.csv'
}

print("Bắt đầu xử lý và import dữ liệu vào hệ thống...")

for table_name, file_name in files.items():
    print(f"--- Đang import {file_name} vào bảng {table_name} ---")
    try:
        df = pd.read_csv(file_name)
        
        # Xử lý mapping các cột từ CSV của bạn sang đúng schema của Database FlightBooking
        if table_name == 'pnr_records':
            df = df.rename(columns={'pnr_id': 'pnr_code'})
            
        elif table_name == 'passengers':
            df = df.rename(columns={'pnr_id': 'pnr_code'})
            # Tách full_name thành first_name và last_name
            df['first_name'] = df['full_name'].apply(lambda x: x.split(' ')[-1] if isinstance(x, str) else '')
            df['last_name'] = df['full_name'].apply(lambda x: ' '.join(x.split(' ')[:-1]) if isinstance(x, str) else '')
            df['title'] = 'Mr/Ms' # Default
            df['passenger_type'] = 'ADT'
            df['dob'] = '1990-01-01'
            df = df[['pnr_code', 'title', 'first_name', 'last_name', 'passenger_type', 'dob', 'passport_number']]
            
        elif table_name == 'flight_segments':
            df = df.rename(columns={'pnr_id': 'pnr_code', 'departure_airport': 'origin_airport', 'arrival_airport': 'dest_airport'})
            df['terminal_origin'] = 'T1'
            df['terminal_dest'] = 'T2'
            df['arrival_time'] = pd.to_datetime(df['departure_time']) + pd.Timedelta(hours=2)
            df['airline_code'] = df['flight_number'].apply(lambda x: x[:2] if isinstance(x, str) else 'VN')
            df = df[['pnr_code', 'origin_airport', 'terminal_origin', 'dest_airport', 'terminal_dest', 'departure_time', 'arrival_time', 'airline_code', 'flight_number']]
            
        elif table_name == 'tickets':
            df = df.rename(columns={'pnr_id': 'pnr_code'})
            df['fare_basis'] = 'YVNF0/VC'
            df['baggage'] = '1PC'
            df['special_services'] = ''
            df['issue_place'] = 'WEB'
            df['issued_at'] = pd.Timestamp.now()
            # Segment ID mapping is simplified
            df['segment_id'] = 1 
            df = df[['ticket_number', 'passenger_id', 'segment_id', 'fare_class', 'fare_basis', 'baggage', 'special_services', 'issue_place', 'ticket_status', 'issued_at']]
            
        elif table_name == 'payments':
            df = df.rename(columns={'pnr_id': 'pnr_code', 'status': 'payment_status'})
            df['payment_date'] = pd.Timestamp.now()
            df = df[['pnr_code', 'payment_method', 'amount', 'currency', 'payment_status', 'payment_date']]
            
        elif table_name == 'booking_events':
            df = df.rename(columns={'pnr_id': 'pnr_code'})
            df = df[['pnr_code', 'event_type', 'event_timestamp']]

        # Đẩy vào SQL Server
        # Lưu ý: Các bảng có cột IDENTITY (tự tăng) sẽ được tự sinh ID trong database
        df.to_sql(table_name, con=engine, if_exists='append', index=False)
        print(f"✅ Xong bảng {table_name}!")
        
    except Exception as e:
        print(f"❌ Lỗi khi import {table_name}: {e}")

print("\nHoàn tất! Dữ liệu đã được map đúng cấu trúc và đẩy vào SQL Server. Debezium CDC sẽ bắt đầu bắt các event này.")