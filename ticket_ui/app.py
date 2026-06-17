from flask import Flask, render_template, request
import pyodbc

app = Flask(__name__)

conn_str = (
    r'DRIVER={ODBC Driver 17 for SQL Server};'
    r'SERVER=localhost,1433;'
    r'DATABASE=FlightBooking;'
    r'UID=sa;'
    r'PWD=Password123!;'
)

def get_pnr_data(pnr_code=None):
    conn = pyodbc.connect(conn_str)
    cursor = conn.cursor()

    if pnr_code:
        cursor.execute("SELECT pnr_code FROM pnr_records WHERE pnr_code = ?", pnr_code)
    else:
        cursor.execute("SELECT TOP 1 pnr_code FROM pnr_records ORDER BY created_at DESC")

    row = cursor.fetchone()
    if not row:
        conn.close()
        return None

    pnr_code = row[0]

    # Passenger
    cursor.execute("""
        SELECT TOP 1 title, first_name, last_name, passenger_type
        FROM passengers WHERE pnr_code = ?
    """, pnr_code)
    pax = cursor.fetchone()
    if not pax:
        conn.close()
        return None

    # Flight Segment
    cursor.execute("""
        SELECT TOP 1 segment_id, origin_airport, terminal_origin, dest_airport, terminal_dest,
                     departure_time, arrival_time, airline_code, flight_number
        FROM flight_segments WHERE pnr_code = ?
    """, pnr_code)
    seg = cursor.fetchone()
    if not seg:
        conn.close()
        return None

    # Ticket
    cursor.execute("""
        SELECT TOP 1 ticket_number, fare_class, fare_basis, baggage, special_services, issue_place, issued_at
        FROM tickets WHERE segment_id = ?
    """, seg[0])
    tkt = cursor.fetchone()
    if not tkt:
        conn.close()
        return None

    # All PNR codes for navigation
    cursor.execute("SELECT pnr_code FROM pnr_records ORDER BY created_at DESC")
    all_pnrs = [r[0] for r in cursor.fetchall()]

    conn.close()

    dep_dt = seg[5]
    arr_dt = seg[6]

    return {
        "pnr":              pnr_code,
        "passenger":        f"{pax[1]} {pax[2]} {pax[0]} ({pax[3]})",
        "ticket_number":    tkt[0],
        "issue_place":      tkt[5] or "VIETNAM AIRLINES DIGITAL",
        "issue_date":       tkt[6].strftime("%d%b%Y").upper(),
        "origin":           seg[1],
        "origin_terminal":  seg[2] or "1",
        "dest":             seg[3],
        "dest_terminal":    seg[4] or "1",
        "flight":           f"{seg[7]}{seg[8]}",
        "dep_time":         dep_dt.strftime("%H:%M"),
        "dep_date":         dep_dt.strftime("%d%b%Y").upper(),
        "arr_time":         arr_dt.strftime("%H:%M"),
        "arr_date":         arr_dt.strftime("%d%b%Y").upper(),
        "fare_class":       tkt[1],
        "fare_basis":       tkt[2] or "",
        "baggage":          tkt[3] or "1PC",
        "special_services": tkt[4] or "",
        "all_pnrs":         all_pnrs,
    }

@app.route('/')
def index():
    pnr_code = request.args.get('pnr')
    data = get_pnr_data(pnr_code)
    if not data:
        return "<h2 style='font-family:Arial;text-align:center;margin-top:100px;color:#003087'>Waiting for data...<br>Please run the simulator.</h2>", 404
    return render_template('index.html', **data)

if __name__ == '__main__':
    app.run(port=8080, debug=False)
