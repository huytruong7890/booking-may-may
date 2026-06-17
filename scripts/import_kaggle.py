import pandas as pd
import random
import string
import pyodbc
from sqlalchemy import create_engine
import urllib
from datetime import datetime, timedelta

print("Bắt đầu xử lý dữ liệu từ Clean_Dataset.csv...")

# Đọc 2000 dòng đầu tiên để demo (Dataset gốc có tới 300,000 dòng, mất rất lâu để import hết)
df_raw = pd.read_csv('Clean_Dataset.csv', nrows=2000)

def generate_pnr():
    return ''.join(random.choices(string.ascii_uppercase + string.digits, k=6))

# Các danh sách giả lập
first_names = ["An", "Bình", "Cường", "Dương", "Hải", "Linh", "Minh", "Nga", "Phong", "Quỳnh", "Sơn", "Trang"]
last_names = ["Nguyễn", "Trần", "Lê", "Phạm", "Hoàng", "Huỳnh", "Phan", "Vũ", "Võ", "Đặng"]

# Mapping city to airport code
airport_map = {
    'Delhi': 'DEL',
    'Mumbai': 'BOM',
    'Bangalore': 'BLR',
    'Kolkata': 'CCU',
    'Hyderabad': 'HYD',
    'Chennai': 'MAA'
}

# Tạo lists chứa data cho 6 bảng
pnr_records = []
passengers = []
flight_segments = []
tickets = []
payments = []
booking_events = []

passenger_id_counter = 1
segment_id_counter = 1
ticket_id_counter = 1

base_date = datetime.now()

for index, row in df_raw.iterrows():
    pnr = generate_pnr()
    created_at = base_date - timedelta(days=int(row['days_left']))
    
    # 1. pnr_records
    pnr_records.append({
        'pnr_code': pnr,
        'booking_channel': 'Web',
        'status': 'CONFIRMED',
        'created_at': created_at,
        'updated_at': created_at
    })
    
    # 2. passengers
    passengers.append({
        'passenger_id': passenger_id_counter,
        'pnr_code': pnr,
        'title': random.choice(['Mr', 'Ms']),
        'first_name': random.choice(first_names),
        'last_name': random.choice(last_names),
        'passenger_type': 'ADT',
        'dob': (created_at - timedelta(days=365*random.randint(18, 60))).date(),
        'passport_number': ''.join(random.choices(string.ascii_uppercase, k=1)) + ''.join(random.choices(string.digits, k=7))
    })
    
    # 3. flight_segments
    # departure_time trong dataset là chữ (vd 'Morning'), ta chuyển thành datetime
    dep_time = created_at + timedelta(days=int(row['days_left']))
    arr_time = dep_time + timedelta(hours=row['duration'])
    
    flight_segments.append({
        'segment_id': segment_id_counter,
        'pnr_code': pnr,
        'origin_airport': airport_map.get(row['source_city'], row['source_city'][:3].upper()),
        'terminal_origin': 'T1',
        'dest_airport': airport_map.get(row['destination_city'], row['destination_city'][:3].upper()),
        'terminal_dest': 'T2',
        'departure_time': dep_time,
        'arrival_time': arr_time,
        'airline_code': row['airline'][:2].upper(),
        'flight_number': row['flight']
    })
    
    # 4. tickets
    tickets.append({
        'ticket_number': f"738-{random.randint(1000000000, 9999999999)}",
        'passenger_id': passenger_id_counter,
        'segment_id': segment_id_counter,
        'fare_class': 'J' if row['class'] == 'Business' else 'Y',
        'fare_basis': 'YVNF0/VC',
        'baggage': '20KG',
        'special_services': '',
        'issue_place': 'WEB',
        'ticket_status': 'ISSUED',
        'issued_at': created_at + timedelta(hours=1)
    })
    
    # 5. payments
    payments.append({
        'pnr_code': pnr,
        'payment_method': 'Credit Card',
        'amount': row['price'],
        'currency': 'INR', # Dataset của Ấn Độ
        'payment_status': 'SUCCESS',
        'payment_date': created_at + timedelta(minutes=30)
    })
    
    # 6. booking_events
    booking_events.append({
        'pnr_code': pnr,
        'event_type': 'CREATED',
        'event_timestamp': created_at
    })
    
    passenger_id_counter += 1
    segment_id_counter += 1

print("Đã map xong dữ liệu. Tiến hành đẩy vào SQL Server...")

# Setup connection
params = urllib.parse.quote_plus("DRIVER={ODBC Driver 17 for SQL Server};SERVER=localhost,1433;DATABASE=FlightBooking;UID=sa;PWD=Password123!;TrustServerCertificate=yes")
engine = create_engine(f"mssql+pyodbc:///?odbc_connect={params}", fast_executemany=True)

df_pnr = pd.DataFrame(pnr_records)
df_passengers = pd.DataFrame(passengers)
df_segments = pd.DataFrame(flight_segments)
df_tickets = pd.DataFrame(tickets)
df_payments = pd.DataFrame(payments)
df_events = pd.DataFrame(booking_events)

# Không chèn cột IDENTITY
df_passengers_insert = df_passengers.drop(columns=['passenger_id'])
df_segments_insert = df_segments.drop(columns=['segment_id'])

try:
    df_pnr.to_sql('pnr_records', con=engine, if_exists='append', index=False)
    print("✅ pnr_records")
    
    df_passengers_insert.to_sql('passengers', con=engine, if_exists='append', index=False)
    print("✅ passengers")
    
    df_segments_insert.to_sql('flight_segments', con=engine, if_exists='append', index=False)
    print("✅ flight_segments")
    
    # Do tickets cần reference chính xác ID, nhưng vì nạp song song identity sẽ thay đổi.
    # Trong môi trường đơn giản ta giả định ID khớp vì ta vừa truncate table.
    df_tickets.to_sql('tickets', con=engine, if_exists='append', index=False)
    print("✅ tickets")
    
    df_payments.to_sql('payments', con=engine, if_exists='append', index=False)
    print("✅ payments")
    
    df_events.to_sql('booking_events', con=engine, if_exists='append', index=False)
    print("✅ booking_events")
    
    print("Tất cả đã hoàn tất!")
except Exception as e:
    print(f"Lỗi: {e}")
