import pyodbc
from faker import Faker
import time
import random
from datetime import datetime
from rich.live import Live
from rich.table import Table
from rich.layout import Layout
from rich.panel import Panel
from rich.console import Console
from rich.align import Align
from rich.text import Text
from rich import box

fake = Faker()
console = Console()

# ── Dữ liệu bay thực tế Việt Nam ─────────────────────────────────────────────
AIRPORTS = {
    'SGN': {'name': 'Tân Sơn Nhất',    'terminals': ['T1', 'T2']},
    'HAN': {'name': 'Nội Bài',          'terminals': ['T1', 'T2']},
    'DAD': {'name': 'Đà Nẵng',          'terminals': ['T1', 'T2']},
    'CXR': {'name': 'Cam Ranh',         'terminals': ['T1', 'T2']},
    'PQC': {'name': 'Phú Quốc',         'terminals': ['T1']},
    'VCA': {'name': 'Cần Thơ',          'terminals': ['T1']},
    'HUI': {'name': 'Phú Bài (Huế)',    'terminals': ['T1']},
    'VDH': {'name': 'Đồng Hới',         'terminals': ['T1']},
    'BMV': {'name': 'Buôn Ma Thuột',    'terminals': ['T1']},
    'UIH': {'name': 'Phù Cát (Bình Định)', 'terminals': ['T1']},
}

AIRLINES = [
    ('VN', 'Vietnam Airlines'),
    ('VJ', 'VietJet Air'),
    ('QH', 'Bamboo Airways'),
    ('BL', 'Pacific Airlines'),
]

FLIGHT_NUMBER_RANGES = {
    'VN': (100, 899),
    'VJ': (100, 899),
    'QH': (200, 699),
    'BL': (500, 999),
}

def pick_route():
    """Chọn ngẫu nhiên cặp (origin, dest) khác nhau."""
    airport_codes = list(AIRPORTS.keys())
    origin = random.choice(airport_codes)
    dest   = random.choice([a for a in airport_codes if a != origin])
    t_origin = random.choice(AIRPORTS[origin]['terminals'])
    t_dest   = random.choice(AIRPORTS[dest]['terminals'])
    airline_code, _ = random.choice(AIRLINES)
    lo, hi = FLIGHT_NUMBER_RANGES[airline_code]
    flight_number = f"{airline_code}{random.randint(lo, hi)}"
    return origin, t_origin, dest, t_dest, airline_code, flight_number

# SQL Server connection string — thử Driver 18 trước, fallback 17
_BASE = (
    r'SERVER=localhost,1433;'
    r'DATABASE=FlightBooking;'
    r'UID=sa;'
    r'PWD=Password123!;'
    r'TrustServerCertificate=yes;'
)

def get_connection():
    while True:
        for drv in ["ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server"]:
            try:
                conn = pyodbc.connect(f"DRIVER={{{drv}}};" + _BASE)
                return conn
            except Exception:
                continue
        time.sleep(5)

def generate_pnr():
    return fake.bothify(text='??????', letters='ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789')

def simulate_booking(conn, max_retries=5):
    for attempt in range(1, max_retries + 1):
        cursor = conn.cursor()
        try:
            cursor.execute("SET XACT_ABORT ON")
            cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            cursor.execute("SET DEADLOCK_PRIORITY HIGH")

            # Ensure unique PNR code
            while True:
                pnr_code = generate_pnr()
                cursor.execute("SELECT 1 FROM pnr_records WHERE pnr_code = ?", pnr_code)
                if not cursor.fetchone():
                    break

            # 1. Create PNR
            cursor.execute("""
                INSERT INTO pnr_records (pnr_code, booking_channel, status)
                VALUES (?, ?, ?)
            """, pnr_code, random.choice(['Web', 'Mobile App', 'Agent']), 'CONFIRMED')
            
            # 2. Add Passengers
            num_passengers = random.randint(1, 4)
            passenger_ids = []
            for _ in range(num_passengers):
                passenger_type = random.choice(['ADT', 'ADT', 'ADT', 'CHD', 'INF'])
                if passenger_type == 'ADT':
                    title = random.choice(['Mr', 'Ms', 'Mrs'])
                    dob = fake.date_of_birth(minimum_age=12, maximum_age=90)
                elif passenger_type == 'CHD':
                    title = random.choice(['Mstr', 'Miss'])
                    dob = fake.date_of_birth(minimum_age=2, maximum_age=11)
                else:
                    title = random.choice(['Mstr', 'Miss'])
                    dob = fake.date_of_birth(minimum_age=0, maximum_age=1)
                    
                cursor.execute("""
                    INSERT INTO passengers (pnr_code, title, first_name, last_name, passenger_type, dob, passport_number)
                    OUTPUT INSERTED.passenger_id
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """, pnr_code, title, fake.first_name().upper(), fake.last_name().upper(), passenger_type, dob, fake.bothify(text='??#######'))
                passenger_id = cursor.fetchone()[0]
                passenger_ids.append(passenger_id)

            # 3. Add Flight Segments
            origin, t_origin, dest, t_dest, airline_code, flight_number = pick_route()
            dep_time = fake.future_datetime(end_date='+90d')
            arr_time = fake.date_time_between(start_date=dep_time, end_date='+95d')
            cursor.execute("""
                INSERT INTO flight_segments (pnr_code, origin_airport, terminal_origin, dest_airport, terminal_dest, departure_time, arrival_time, airline_code, flight_number)
                OUTPUT INSERTED.segment_id
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, pnr_code, origin, t_origin, dest, t_dest, dep_time, arr_time, airline_code, flight_number)
            segment_id = cursor.fetchone()[0]

            # 4. Add Tickets
            for pid in passenger_ids:
                # VNA ticket numbers usually start with 738
                while True:
                    ticket_number = f"738 {fake.bothify(text='##########')}"
                    cursor.execute("SELECT 1 FROM tickets WHERE ticket_number = ?", ticket_number)
                    if not cursor.fetchone():
                        break
                fare_class = random.choice(['Y', 'B', 'M', 'C', 'J'])
                fare_basis = f"{fare_class}VNF0/VC"
                baggage = random.choice(['1PC', '2PC', '23KG', '32KG'])
                special_services = random.choice(['WCHR (Xe lăn)', 'VGML (Chay)', 'BLND (Khiếm thị)', ''])
                issue_place = random.choice(['WEB', 'APP', 'AGENCY', 'ATO (Sân bay)'])
                
                cursor.execute("""
                    INSERT INTO tickets (ticket_number, passenger_id, segment_id, fare_class, fare_basis, baggage, special_services, issue_place, ticket_status)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, ticket_number, pid, segment_id, fare_class, fare_basis, baggage, special_services, issue_place, 'TICKETED')

            # 5. Add Payment
            cursor.execute("""
                INSERT INTO payments (pnr_code, payment_method, amount, currency, payment_status)
                VALUES (?, ?, ?, ?, ?)
            """, pnr_code, random.choice(['Credit Card', 'Momo', 'VNPay', 'Bank Transfer']), round(random.uniform(500_000, 8_000_000), 2), 'VND', 'SUCCESS')

            # 6. Add Events
            cursor.execute("INSERT INTO booking_events (pnr_code, event_type) VALUES (?, ?)", pnr_code, 'PNR_CREATED')
            cursor.execute("INSERT INTO booking_events (pnr_code, event_type) VALUES (?, ?)", pnr_code, 'PAYMENT_SUCCESS')
            cursor.execute("INSERT INTO booking_events (pnr_code, event_type) VALUES (?, ?)", pnr_code, 'TICKET_ISSUED')
            
            # Thi thoảng giả lập thêm một event booking bị rớt mạng hoặc thanh toán lỗi trước khi thành công
            if random.random() < 0.2:
                cursor.execute("INSERT INTO booking_events (pnr_code, event_type) VALUES (?, ?)", pnr_code, 'PAYMENT_FAILED')

            conn.commit()
            return pnr_code, num_passengers
        except pyodbc.Error as err:
            conn.rollback()
            err_text = str(err).lower()
            if '1205' in err_text or 'deadlock' in err_text:
                if attempt < max_retries:
                    time.sleep(1 * attempt)
                    continue
                raise
            raise

    raise RuntimeError('simulate_booking failed after retries')


def simulate_change(conn):
    """Gia lap thay doi chuyen bay (CHANGED event) cho mot PNR da co."""
    cursor = conn.cursor()
    cursor.execute("SELECT TOP 1 pnr_code FROM pnr_records WHERE status='CONFIRMED' ORDER BY NEWID()")
    row = cursor.fetchone()
    if not row:
        return None
    pnr_code = row[0]
    # Cap nhat flight segment
    origin, t_origin, dest, t_dest, airline_code, flight_number = pick_route()
    dep_time = fake.future_datetime(end_date='+90d')
    arr_time = fake.date_time_between(start_date=dep_time, end_date='+95d')
    cursor.execute("""
        UPDATE flight_segments
        SET origin_airport=?, terminal_origin=?, dest_airport=?, terminal_dest=?,
            departure_time=?, arrival_time=?, airline_code=?, flight_number=?
        WHERE pnr_code=?
    """, origin, t_origin, dest, t_dest, dep_time, arr_time, airline_code, flight_number, pnr_code)
    cursor.execute("UPDATE pnr_records SET updated_at=GETDATE() WHERE pnr_code=?", pnr_code)
    cursor.execute("INSERT INTO booking_events (pnr_code, event_type) VALUES (?, ?)", pnr_code, 'CHANGED')
    conn.commit()
    return pnr_code


def simulate_refund(conn):
    """Gia lap huy va hoan tien (CANCELLED + REFUNDED event) cho mot PNR."""
    cursor = conn.cursor()
    cursor.execute("SELECT TOP 1 pnr_code FROM pnr_records WHERE status='CONFIRMED' ORDER BY NEWID()")
    row = cursor.fetchone()
    if not row:
        return None
    pnr_code = row[0]
    cursor.execute("UPDATE pnr_records SET status='CANCELLED', updated_at=GETDATE() WHERE pnr_code=?", pnr_code)
    cursor.execute("UPDATE payments SET payment_status='REFUNDED' WHERE pnr_code=?", pnr_code)
    cursor.execute("INSERT INTO booking_events (pnr_code, event_type) VALUES (?, ?)", pnr_code, 'PNR_CANCELLED')
    cursor.execute("INSERT INTO booking_events (pnr_code, event_type) VALUES (?, ?)", pnr_code, 'REFUNDED')
    conn.commit()
    return pnr_code

class Dashboard:
    def __init__(self):
        self.total_bookings = 0
        self.total_passengers = 0
        self.recent_logs = []
        
    def add_log(self, pnr, passengers):
        self.total_bookings += 1
        self.total_passengers += passengers
        time_str = datetime.now().strftime("%H:%M:%S.%f")[:-3]
        log_entry = f"[[cyan]{time_str}[/cyan]] [green]SUCCESS[/green] - Generated Booking PNR: [bold yellow]{pnr}[/bold yellow] | Pax: {passengers}"
        self.recent_logs.append(log_entry)
        if len(self.recent_logs) > 10:
            self.recent_logs.pop(0)

    def generate_layout(self):
        layout = Layout()
        layout.split_column(
            Layout(name="header", size=3),
            Layout(name="main")
        )
        layout["main"].split_row(
            Layout(name="stats", ratio=1),
            Layout(name="logs", ratio=2)
        )
        
        # Header with Clock
        current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        header_text = Text(f"CDC PIPELINE SIMULATOR - LIVE | {current_time}", justify="center", style="bold white on blue")
        layout["header"].update(header_text)
        
        # Stats Table
        stats_table = Table(expand=True, box=box.ROUNDED, show_header=False)
        stats_table.add_column("Metric", style="cyan")
        stats_table.add_column("Value", style="magenta", justify="right")
        stats_table.add_row("Total Bookings", str(self.total_bookings))
        stats_table.add_row("Total Passengers", str(self.total_passengers))
        stats_table.add_row("Database", "[green]Connected[/green]")
        
        layout["stats"].update(Panel(stats_table, title="[bold]Real-time Metrics[/bold]", border_style="cyan"))
        
        # Logs
        log_text = "\n".join(self.recent_logs)
        layout["logs"].update(Panel(log_text, title="[bold]Transaction Logs[/bold]", border_style="green"))
        
        return layout

if __name__ == '__main__':
    console.print("[yellow]Connecting to SQL Server...[/yellow]")
    conn = get_connection()
    console.print("[green]Connected successfully! Starting real-time simulator...[/green]")
    
    dashboard = Dashboard()
    
    try:
        with Live(dashboard.generate_layout(), refresh_per_second=4, screen=False) as live:
            while True:
                # Update clock rapidly even if no new booking
                for _ in range(10):
                    live.update(dashboard.generate_layout())

                rnd = random.random()
                if rnd > 0.3:   # ~70%: tao booking moi
                    pnr, pax = simulate_booking(conn)
                    dashboard.add_log(pnr, pax)
                    live.update(dashboard.generate_layout())
                elif rnd > 0.15:  # ~15%: doi chuyen bay
                    changed_pnr = simulate_change(conn)
                    if changed_pnr:
                        dashboard.recent_logs.append(
                            f"[[cyan]{datetime.now().strftime('%H:%M:%S')}[/cyan]] [yellow]CHANGED[/yellow] - PNR: [bold]{changed_pnr}[/bold]")
                        if len(dashboard.recent_logs) > 10:
                            dashboard.recent_logs.pop(0)
                else:            # ~15%: huy + hoan tien
                    refund_pnr = simulate_refund(conn)
                    if refund_pnr:
                        dashboard.recent_logs.append(
                            f"[[cyan]{datetime.now().strftime('%H:%M:%S')}[/cyan]] [red]REFUNDED[/red] - PNR: [bold]{refund_pnr}[/bold]")
                        if len(dashboard.recent_logs) > 10:
                            dashboard.recent_logs.pop(0)
                    
    except KeyboardInterrupt:
        console.print("\n[bold red]Simulation stopped by user.[/bold red]")
    finally:
        conn.close()
