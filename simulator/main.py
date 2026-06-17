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

# SQL Server connection string
conn_str = (
    r'DRIVER={ODBC Driver 17 for SQL Server};'
    r'SERVER=localhost,1433;'
    r'DATABASE=FlightBooking;'
    r'UID=sa;'
    r'PWD=Password123!;'
)

def get_connection():
    while True:
        try:
            conn = pyodbc.connect(conn_str)
            return conn
        except Exception as e:
            time.sleep(5)

def generate_pnr():
    return fake.bothify(text='??????', letters='ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789')

def simulate_booking(conn):
    cursor = conn.cursor()
    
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
    cursor.execute("""
        INSERT INTO flight_segments (pnr_code, origin_airport, terminal_origin, dest_airport, terminal_dest, departure_time, arrival_time, airline_code, flight_number)
        OUTPUT INSERTED.segment_id
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, pnr_code, 'HAN', 'T1', 'SGN', 'T1', fake.future_datetime(), fake.future_datetime(), 'VN', f'VN{random.randint(100, 999)}')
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
        special_services = random.choice(['', 'LOUG - LOUNGE ACCESS - CONFIRMED', 'SPML - SPECIAL MEAL - CONFIRMED'])
        issue_place = "VIETNAM AIRLINES DIGITAL"
        
        cursor.execute("""
            INSERT INTO tickets (ticket_number, passenger_id, segment_id, fare_class, fare_basis, baggage, special_services, issue_place, ticket_status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, ticket_number, pid, segment_id, fare_class, fare_basis, baggage, special_services, issue_place, 'TICKETED')

    # 5. Add Payment
    cursor.execute("""
        INSERT INTO payments (pnr_code, payment_method, amount, currency, payment_status)
        VALUES (?, ?, ?, ?, ?)
    """, pnr_code, random.choice(['Credit Card', 'PayPal', 'Bank Transfer']), round(random.uniform(100.0, 1500.0), 2), 'USD', 'COMPLETED')

    # 6. Add Event
    cursor.execute("""
        INSERT INTO booking_events (pnr_code, event_type)
        VALUES (?, ?)
    """, pnr_code, 'CREATED')

    conn.commit()
    return pnr_code, num_passengers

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
                
                # Simulate booking
                if random.random() > 0.3: # Randomize interval slightly
                    pnr, pax = simulate_booking(conn)
                    dashboard.add_log(pnr, pax)
                    live.update(dashboard.generate_layout())
                    
    except KeyboardInterrupt:
        console.print("\n[bold red]Simulation stopped by user.[/bold red]")
    finally:
        conn.close()
