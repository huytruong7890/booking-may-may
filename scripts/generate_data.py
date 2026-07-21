import sys
import io

# Fix UnicodeEncodeError tren Windows (terminal dung cp1252 khong ho tro tieng Viet)
if sys.stdout.encoding and sys.stdout.encoding.lower() != 'utf-8':
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')

import pandas as pd
import random
from faker import Faker
from datetime import datetime, timedelta

# Khởi tạo Faker
fake = Faker()

# Số lượng PNR muốn sinh (Bạn có thể tăng lên 100,000 sau khi test thành công)
NUM_PNRS = 1000 

# ── Dữ liệu bay thực tế Việt Nam ─────────────────────────────────────────────
AIRPORTS = {
    'SGN': ['T1', 'T2'],   # Tân Sơn Nhất
    'HAN': ['T1', 'T2'],   # Nội Bài
    'DAD': ['T1', 'T2'],   # Đà Nẵng
    'CXR': ['T1', 'T2'],   # Cam Ranh (Nha Trang)
    'PQC': ['T1'],         # Phú Quốc
    'VCA': ['T1'],         # Cần Thơ
    'HUI': ['T1'],         # Phú Bài (Huế)
    'VDH': ['T1'],         # Đồng Hới
    'BMV': ['T1'],         # Buôn Ma Thuột
    'UIH': ['T1'],         # Phù Cát (Bình Định)
}
AIRPORT_CODES = list(AIRPORTS.keys())

AIRLINES = {
    'VN': (100, 899),   # Vietnam Airlines
    'VJ': (100, 899),   # VietJet Air
    'QH': (200, 699),   # Bamboo Airways
    'BL': (500, 999),   # Pacific Airlines
}
AIRLINE_CODES = list(AIRLINES.keys())

channels          = ['Web', 'Mobile App', 'Agency']
pnr_statuses      = ['PENDING', 'CONFIRMED', 'CANCELLED']
fare_classes      = ['Y', 'B', 'M', 'C', 'J']       # IATA fare class
payment_methods   = ['Credit Card', 'Momo', 'VNPay', 'Bank Transfer']
payment_statuses  = ['SUCCESS', 'FAILED', 'REFUNDED']

# Các lựa chọn cho vé (Tickets)
special_services_opts = ['WCHR (Xe lăn)', 'VGML (Chay)', 'BLND (Khiếm thị)', '']
issue_places_opts     = ['WEB', 'APP', 'AGENCY', 'ATO (Sân bay)']
def pick_route():
    """Chọn cặp origin/dest khác nhau, terminal tương ứng, hãng bay + số hiệu."""
    origin = random.choice(AIRPORT_CODES)
    dest   = random.choice([a for a in AIRPORT_CODES if a != origin])
    t_orig = random.choice(AIRPORTS[origin])
    t_dest = random.choice(AIRPORTS[dest])
    airline = random.choice(AIRLINE_CODES)
    lo, hi  = AIRLINES[airline]
    flight_number = f"{airline}{random.randint(lo, hi)}"
    return origin, t_orig, dest, t_dest, airline, flight_number

def generate_pnr_data(num_records):
    pnr_records     = []
    passengers      = []
    flight_segments = []
    tickets         = []
    payments        = []
    booking_events  = []

    passenger_id_counter = 1
    segment_id_counter   = 1
    ticket_id_counter    = 1
    payment_id_counter   = 1
    event_id_counter     = 1

    used_pnrs = set()

    for _ in range(num_records):
        # 1. Tạo PNR (unique)
        while True:
            pnr_id = fake.bothify(text='??????',
                                  letters='ABCDEFGHIJKLMNOPQRSTUVWXYZ').upper()
            if pnr_id not in used_pnrs:
                used_pnrs.add(pnr_id)
                break

        created_at = fake.date_time_between(start_date='-30d', end_date='now')
        pnr_status = random.choice(pnr_statuses)
        
        pnr_records.append({
            'pnr_id':           pnr_id,
            'booking_channel':  random.choice(channels),
            'status':           pnr_status,
            'created_at':       created_at,
            'updated_at':       created_at
        })

        # Ghi log sự kiện tạo PNR
        booking_events.append({
            'event_id':        event_id_counter,
            'pnr_id':          pnr_id,
            'event_type':      'PNR_CREATED',
            'event_timestamp': created_at
        })
        event_id_counter += 1

        # 2. Tạo Passengers (1–3 khách mỗi PNR)
        num_passengers = random.randint(1, 3)
        current_pnr_passengers = []
        for _ in range(num_passengers):
            p_type = random.choice(['ADT', 'ADT', 'ADT', 'CHD', 'INF'])
            title  = random.choice(['Mr', 'Ms', 'Mrs', 'Mstr', 'Miss'])
            passenger = {
                'passenger_id':    passenger_id_counter,
                'pnr_id':          pnr_id,
                'first_name':      fake.first_name(),
                'last_name':       fake.last_name(),
                'title':           title,
                'passenger_type':  p_type,
                'passport_number': fake.bothify(text='??#######').upper(),
                'dob':             fake.date_of_birth(minimum_age=0, maximum_age=90)
            }
            passengers.append(passenger)
            current_pnr_passengers.append(passenger_id_counter)
            passenger_id_counter += 1

        # 3. Tạo Flight Segments (1 hoặc 2 chặng, origin ≠ dest)
        num_segments    = random.randint(1, 2)
        departure_time  = created_at + timedelta(days=random.randint(1, 15))
        prev_dest       = None
        for seg_i in range(num_segments):
            if seg_i == 0:
                origin, t_orig, dest, t_dest, airline, flight_number = pick_route()
            else:
                # Chặng tiếp: origin = dest của chặng trước
                origin  = prev_dest
                t_orig  = random.choice(AIRPORTS[origin])
                dest    = random.choice([a for a in AIRPORT_CODES if a != origin])
                t_dest  = random.choice(AIRPORTS[dest])
                airline = random.choice(AIRLINE_CODES)
                lo, hi  = AIRLINES[airline]
                flight_number = f"{airline}{random.randint(lo, hi)}"

            arrival_time = departure_time + timedelta(
                minutes=random.randint(45, 180))   # 45 phút – 3 giờ

            flight_segments.append({
                'segment_id':       segment_id_counter,
                'pnr_id':           pnr_id,
                'flight_number':    flight_number,
                'departure_airport': origin,
                'terminal_origin':  t_orig,
                'arrival_airport':  dest,
                'terminal_dest':    t_dest,
                'airline_code':     airline,
                'departure_time':   departure_time,
                'arrival_time':     arrival_time,
            })
            prev_dest      = dest
            departure_time = arrival_time + timedelta(hours=random.randint(1, 4))
            segment_id_counter += 1

        # 4. Payments & Tickets
        if pnr_status == 'CONFIRMED':
            payment_time = created_at + timedelta(minutes=random.randint(5, 60))
            payments.append({
                'payment_id':      payment_id_counter,
                'pnr_id':          pnr_id,
                'amount':          round(random.uniform(500_000, 8_000_000), 2),
                'currency':        'VND',
                'payment_method':  random.choice(payment_methods),
                'payment_status':  'SUCCESS'
            })
            payment_id_counter += 1

            booking_events.append({
                'event_id':        event_id_counter,
                'pnr_id':          pnr_id,
                'event_type':      'PAYMENT_SUCCESS',
                'event_timestamp': payment_time
            })
            event_id_counter += 1
            
            ticket_time = payment_time + timedelta(minutes=random.randint(1, 15))
            booking_events.append({
                'event_id':        event_id_counter,
                'pnr_id':          pnr_id,
                'event_type':      'TICKET_ISSUED',
                'event_timestamp': ticket_time
            })
            event_id_counter += 1

            for pass_id in current_pnr_passengers:
                fare = random.choice(fare_classes)
                seg_id = segment_id_counter - num_segments + random.randint(0, num_segments - 1)
                tickets.append({
                    'ticket_id':         ticket_id_counter,
                    'pnr_id':            pnr_id,
                    'passenger_id':      pass_id,
                    'segment_id':        seg_id,
                    'ticket_number':     f"738 {fake.bothify(text='##########')}",
                    'fare_class':        fare,
                    'fare_basis':        f"{fare}VNF0/VC",
                    'baggage':           random.choice(['1PC', '2PC', '23KG', '32KG']),
                    'special_services':  random.choice(special_services_opts),
                    'issue_place':       random.choice(issue_places_opts),
                    'ticket_status':     'TICKETED'
                })
                ticket_id_counter += 1
        else:
            payments.append({
                'payment_id':      payment_id_counter,
                'pnr_id':          pnr_id,
                'amount':          round(random.uniform(500_000, 8_000_000), 2),
                'currency':        'VND',
                'payment_method':  random.choice(payment_methods),
                'payment_status':  random.choice(['FAILED', 'REFUNDED'])
            })
            payment_id_counter += 1
            
            fail_time = created_at + timedelta(minutes=random.randint(5, 60))
            booking_events.append({
                'event_id':        event_id_counter,
                'pnr_id':          pnr_id,
                'event_type':      'PAYMENT_FAILED',
                'event_timestamp': fail_time
            })
            event_id_counter += 1

    return pnr_records, passengers, flight_segments, tickets, payments, booking_events


# ── Thực thi ──────────────────────────────────────────────────────────────────
print("Đang sinh dữ liệu...")
df_pnrs, df_passengers, df_segments, df_tickets, df_payments, df_events = generate_pnr_data(NUM_PNRS)

pd.DataFrame(df_pnrs).to_csv('pnr_records.csv',     index=False)
pd.DataFrame(df_passengers).to_csv('passengers.csv', index=False)
pd.DataFrame(df_segments).to_csv('flight_segments.csv', index=False)
pd.DataFrame(df_tickets).to_csv('tickets.csv',       index=False)
pd.DataFrame(df_payments).to_csv('payments.csv',     index=False)
pd.DataFrame(df_events).to_csv('booking_events.csv', index=False)

print(f"Hoàn thành! Đã tạo {NUM_PNRS} mã PNR → 6 file CSV sẵn sàng để import.")