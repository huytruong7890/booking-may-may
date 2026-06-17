import pandas as pd
import random
from faker import Faker
from datetime import datetime, timedelta

# Khởi tạo Faker
fake = Faker()

# Số lượng PNR muốn sinh (Bạn có thể tăng lên 100,000 sau khi test thành công)
NUM_PNRS = 1000 

# Danh sách dữ liệu mẫu
channels = ['Web', 'Mobile App', 'Agency']
pnr_statuses = ['PENDING', 'CONFIRMED', 'CANCELLED']
airports = ['SGN', 'HAN', 'DAD', 'CXR', 'PQC', 'VCA']
airlines = ['VN', 'VJ', 'QH', 'VU']
fare_classes = ['Economy', 'Business', 'Premium']
payment_methods = ['Credit Card', 'Momo', 'VNPay', 'Cash']
payment_statuses = ['SUCCESS', 'FAILED', 'REFUNDED']

def generate_pnr_data(num_records):
    pnr_records = []
    passengers = []
    flight_segments = []
    tickets = []
    payments = []
    booking_events = []

    passenger_id_counter = 1
    segment_id_counter = 1
    ticket_id_counter = 1
    payment_id_counter = 1
    event_id_counter = 1

    for _ in range(num_records):
        # 1. Tạo PNR
        pnr_id = fake.bothify(text='??####').upper() # Mã PNR gồm 2 chữ, 4 số
        created_at = fake.date_time_between(start_date='-30d', end_date='now')
        pnr_status = random.choice(pnr_statuses)
        
        pnr_records.append({
            'pnr_id': pnr_id,
            'booking_channel': random.choice(channels),
            'status': pnr_status,
            'created_at': created_at,
            'updated_at': created_at
        })

        # Ghi log sự kiện tạo PNR
        booking_events.append({
            'event_id': event_id_counter,
            'pnr_id': pnr_id,
            'event_type': 'PNR_CREATED',
            'event_timestamp': created_at
        })
        event_id_counter += 1

        # 2. Tạo Passengers (1 đến 3 khách mỗi PNR)
        num_passengers = random.randint(1, 3)
        current_pnr_passengers = []
        for _ in range(num_passengers):
            passenger = {
                'passenger_id': passenger_id_counter,
                'pnr_id': pnr_id,
                'full_name': fake.name(),
                'passport_number': fake.bothify(text='[A-Z]#######').upper(),
                'email': fake.email()
            }
            passengers.append(passenger)
            current_pnr_passengers.append(passenger_id_counter)
            passenger_id_counter += 1

        # 3. Tạo Flight Segments (1 hoặc 2 chặng bay)
        num_segments = random.randint(1, 2)
        departure_time = created_at + timedelta(days=random.randint(1, 15))
        for _ in range(num_segments):
            flight_segments.append({
                'segment_id': segment_id_counter,
                'pnr_id': pnr_id,
                'flight_number': random.choice(airlines) + str(random.randint(100, 999)),
                'departure_airport': random.choice(airports),
                'arrival_airport': random.choice(airports),
                'departure_time': departure_time
            })
            departure_time += timedelta(hours=random.randint(3, 10)) # Chặng tiếp theo nếu có
            segment_id_counter += 1

        # 4. Tạo Payments & Tickets (Chỉ xuất vé nếu PNR Confirmed)
        if pnr_status == 'CONFIRMED':
            # Tạo thanh toán thành công
            payment_time = created_at + timedelta(minutes=random.randint(5, 60))
            payments.append({
                'payment_id': payment_id_counter,
                'pnr_id': pnr_id,
                'amount': round(random.uniform(1000000, 5000000), 2),
                'currency': 'VND',
                'payment_method': random.choice(payment_methods),
                'status': 'SUCCESS'
            })
            payment_id_counter += 1

            booking_events.append({
                'event_id': event_id_counter,
                'pnr_id': pnr_id,
                'event_type': 'PAYMENT_SUCCESS',
                'event_timestamp': payment_time
            })
            event_id_counter += 1

            # Xuất vé cho từng hành khách
            for pass_id in current_pnr_passengers:
                tickets.append({
                    'ticket_id': ticket_id_counter,
                    'pnr_id': pnr_id,
                    'passenger_id': pass_id,
                    'ticket_number': fake.bothify(text='###-##########'),
                    'fare_class': random.choice(fare_classes),
                    'ticket_status': 'ISSUED'
                })
                ticket_id_counter += 1
        else:
            # Tạo thanh toán thất bại nếu PNR Pending hoặc Cancelled
            payments.append({
                'payment_id': payment_id_counter,
                'pnr_id': pnr_id,
                'amount': round(random.uniform(1000000, 5000000), 2),
                'currency': 'VND',
                'payment_method': random.choice(payment_methods),
                'status': random.choice(['FAILED', 'REFUNDED'])
            })
            payment_id_counter += 1

    return pnr_records, passengers, flight_segments, tickets, payments, booking_events 

# Thực thi hàm
print("Đang sinh dữ liệu...")
df_pnrs, df_passengers, df_segments, df_tickets, df_payments, df_events = generate_pnr_data(NUM_PNRS)

# Chuyển đổi sang DataFrame và lưu thành file CSV
pd.DataFrame(df_pnrs).to_csv('pnr_records.csv', index=False)
pd.DataFrame(df_passengers).to_csv('passengers.csv', index=False)
pd.DataFrame(df_segments).to_csv('flight_segments.csv', index=False)
pd.DataFrame(df_tickets).to_csv('tickets.csv', index=False)
pd.DataFrame(df_payments).to_csv('payments.csv', index=False)
pd.DataFrame(df_events).to_csv('booking_events.csv', index=False)

print(f"Hoàn thành! Đã tạo xong 6 file CSV trong thư mục hiện tại với {NUM_PNRS} mã PNR.")