"""
app.py — Ticket UI Flask Backend
PNR Booking Lookup Web Application
Kết nối SQL Server để tra cứu thông tin đặt vé theo PNR code.
"""

from flask import Flask, render_template, request, jsonify
import pyodbc
import json
from datetime import datetime
from decimal import Decimal

app = Flask(__name__)

SQL_CONN = (
    r'DRIVER={ODBC Driver 17 for SQL Server};'
    r'SERVER=localhost,1433;'
    r'DATABASE=FlightBooking;'
    r'UID=sa;'
    r'PWD=Password123!;'
    r'TrustServerCertificate=yes;'
)

AIRPORTS = {
    'SGN': 'Tân Sơn Nhất (HCM)',
    'HAN': 'Nội Bài (Hà Nội)',
    'DAD': 'Đà Nẵng',
    'CXR': 'Cam Ranh (Nha Trang)',
    'PQC': 'Phú Quốc',
    'VCA': 'Cần Thơ',
    'HUI': 'Phú Bài (Huế)',
    'VDH': 'Đồng Hới',
    'BMV': 'Buôn Ma Thuột',
    'UIH': 'Phù Cát (Bình Định)',
}

AIRLINES = {
    'VN': 'Vietnam Airlines',
    'VJ': 'VietJet Air',
    'QH': 'Bamboo Airways',
    'BL': 'Pacific Airlines',
}


def get_db():
    return pyodbc.connect(SQL_CONN)


def serialize(obj):
    """JSON serializer cho datetime/Decimal."""
    if isinstance(obj, datetime):
        return obj.strftime('%Y-%m-%d %H:%M:%S')
    if isinstance(obj, Decimal):
        return float(obj)
    raise TypeError(f"Not serializable: {type(obj)}")


@app.route('/')
def index():
    return render_template('index.html')


@app.route('/api/pnr/<pnr_code>')
def get_pnr(pnr_code):
    pnr_code = pnr_code.strip().upper()
    if not pnr_code or len(pnr_code) > 10:
        return jsonify({'error': 'PNR code không hợp lệ'}), 400

    try:
        conn   = get_db()
        cursor = conn.cursor()

        # 1. PNR info
        cursor.execute("""
            SELECT pnr_code, booking_channel, status, created_at, updated_at
            FROM dbo.pnr_records WHERE pnr_code = ?
        """, pnr_code)
        row = cursor.fetchone()
        if not row:
            return jsonify({'error': f'Không tìm thấy PNR: {pnr_code}'}), 404

        pnr = {
            'pnr_code': row[0],
            'booking_channel': row[1],
            'status': row[2],
            'created_at': serialize(row[3]),
            'updated_at': serialize(row[4]),
        }

        # 2. Passengers
        cursor.execute("""
            SELECT passenger_id, title, first_name, last_name, passenger_type, dob, passport_number
            FROM dbo.passengers WHERE pnr_code = ? ORDER BY passenger_id
        """, pnr_code)
        passengers = []
        for r in cursor.fetchall():
            passengers.append({
                'passenger_id': r[0],
                'title': r[1],
                'first_name': r[2],
                'last_name': r[3],
                'passenger_type': r[4],
                'dob': r[5].strftime('%Y-%m-%d') if r[5] else None,
                'passport_number': r[6],
            })

        # 3. Flight Segments
        cursor.execute("""
            SELECT segment_id, origin_airport, terminal_origin, dest_airport, terminal_dest,
                   departure_time, arrival_time, airline_code, flight_number
            FROM dbo.flight_segments WHERE pnr_code = ? ORDER BY departure_time
        """, pnr_code)
        segments = []
        for r in cursor.fetchall():
            dep = r[5]
            arr = r[6]
            duration_min = int((arr - dep).total_seconds() / 60) if dep and arr else None
            segments.append({
                'segment_id': r[0],
                'origin_airport': r[1],
                'origin_name': AIRPORTS.get(r[1], r[1]),
                'terminal_origin': r[2],
                'dest_airport': r[3],
                'dest_name': AIRPORTS.get(r[3], r[3]),
                'terminal_dest': r[4],
                'departure_time': serialize(dep),
                'arrival_time': serialize(arr),
                'duration_min': duration_min,
                'airline_code': r[7],
                'airline_name': AIRLINES.get(r[7], r[7]),
                'flight_number': r[8],
            })

        # 4. Tickets
        cursor.execute("""
            SELECT t.ticket_number, t.passenger_id, t.segment_id, t.fare_class,
                   t.fare_basis, t.baggage, t.special_services, t.ticket_status, t.issued_at
            FROM dbo.tickets t
            JOIN dbo.passengers ps ON t.passenger_id = ps.passenger_id
            WHERE ps.pnr_code = ?
            ORDER BY t.issued_at
        """, pnr_code)
        tickets = []
        for r in cursor.fetchall():
            tickets.append({
                'ticket_number': r[0],
                'passenger_id': r[1],
                'segment_id': r[2],
                'fare_class': r[3],
                'fare_basis': r[4],
                'baggage': r[5],
                'special_services': r[6],
                'ticket_status': r[7],
                'issued_at': serialize(r[8]),
            })

        # 5. Payments
        cursor.execute("""
            SELECT payment_id, payment_method, amount, currency, payment_status, payment_date
            FROM dbo.payments WHERE pnr_code = ? ORDER BY payment_date DESC
        """, pnr_code)
        payments = []
        for r in cursor.fetchall():
            payments.append({
                'payment_id': r[0],
                'payment_method': r[1],
                'amount': float(r[2]) if r[2] else 0,
                'currency': r[3],
                'payment_status': r[4],
                'payment_date': serialize(r[5]),
            })

        # 6. Booking Events
        cursor.execute("""
            SELECT event_id, event_type, event_timestamp
            FROM dbo.booking_events WHERE pnr_code = ? ORDER BY event_timestamp
        """, pnr_code)
        events = []
        for r in cursor.fetchall():
            events.append({
                'event_id': r[0],
                'event_type': r[1],
                'event_timestamp': serialize(r[2]),
            })

        conn.close()

        return jsonify({
            'pnr': pnr,
            'passengers': passengers,
            'segments': segments,
            'tickets': tickets,
            'payments': payments,
            'events': events,
        })

    except pyodbc.Error as e:
        return jsonify({'error': f'Database error: {str(e)}'}), 500


@app.route('/api/pnr/<pnr_code>/status', methods=['POST'])
def update_pnr_status(pnr_code):
    pnr_code = pnr_code.strip().upper()
    data = request.json
    new_status = data.get('status')
    if new_status not in ['CONFIRMED', 'CANCELLED', 'PENDING', 'EXPIRED']:
        return jsonify({'error': 'Invalid status'}), 400

    try:
        conn = get_db()
        cursor = conn.cursor()
        cursor.execute("UPDATE dbo.pnr_records SET status = ?, updated_at = GETDATE() WHERE pnr_code = ?", new_status, pnr_code)
        
        event_type = 'PNR_CANCELLED' if new_status == 'CANCELLED' else 'CHANGED'
        cursor.execute("INSERT INTO dbo.booking_events (pnr_code, event_type) VALUES (?, ?)", pnr_code, event_type)
        
        conn.commit()
        conn.close()
        return jsonify({'success': True})
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/recent')
def recent_pnrs():
    """Trả về 20 PNR gần nhất."""
    try:
        conn   = get_db()
        cursor = conn.cursor()
        cursor.execute("""
            SELECT TOP 20 p.pnr_code, p.booking_channel, p.status, p.created_at,
                   COUNT(DISTINCT ps.passenger_id) AS pax_count,
                   fs.origin_airport, fs.dest_airport, fs.airline_code,
                   pay.amount, pay.payment_status
            FROM dbo.pnr_records p
            LEFT JOIN dbo.passengers      ps  ON ps.pnr_code  = p.pnr_code
            LEFT JOIN dbo.flight_segments fs  ON fs.pnr_code  = p.pnr_code
            LEFT JOIN dbo.payments        pay ON pay.pnr_code = p.pnr_code
            GROUP BY p.pnr_code, p.booking_channel, p.status, p.created_at,
                     fs.origin_airport, fs.dest_airport, fs.airline_code,
                     pay.amount, pay.payment_status
            ORDER BY p.created_at DESC
        """)
        rows = []
        for r in cursor.fetchall():
            rows.append({
                'pnr_code': r[0],
                'booking_channel': r[1],
                'status': r[2],
                'created_at': serialize(r[3]),
                'pax_count': r[4],
                'origin': r[5],
                'dest': r[6],
                'airline': r[7],
                'amount': float(r[8]) if r[8] else 0,
                'payment_status': r[9],
            })
        conn.close()
        return jsonify(rows)
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/stats')
def stats():
    """Trả về tổng quan thống kê."""
    try:
        conn   = get_db()
        cursor = conn.cursor()
        result = {}

        cursor.execute("SELECT COUNT(*) FROM dbo.pnr_records")
        result['total_pnr'] = cursor.fetchone()[0]

        cursor.execute("SELECT COUNT(*) FROM dbo.pnr_records WHERE status='CANCELLED'")
        result['cancelled'] = cursor.fetchone()[0]

        cursor.execute("SELECT COUNT(*) FROM dbo.passengers")
        result['total_passengers'] = cursor.fetchone()[0]

        cursor.execute("SELECT COALESCE(SUM(amount),0) FROM dbo.payments WHERE payment_status='SUCCESS'")
        result['total_revenue'] = float(cursor.fetchone()[0])

        cursor.execute("SELECT COUNT(*) FROM dbo.booking_events")
        result['total_events'] = cursor.fetchone()[0]

        conn.close()
        return jsonify(result)
    except Exception as e:
        return jsonify({'error': str(e)}), 500


if __name__ == '__main__':
    app.run(debug=True, host='0.0.0.0', port=5000)
