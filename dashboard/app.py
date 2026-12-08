import os
import oracledb
from flask import Flask, jsonify, send_from_directory

app = Flask(__name__, static_folder=".")
DSN = os.getenv("ORACLE_DSN", "oracle:1521/FREEPDB1")

def q(sql):
    with oracledb.connect(user="parking", password="Parking_Pass_123", dsn=DSN) as c:
        cur = c.cursor()
        cur.execute(sql)
        cols = [d[0].lower() for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

@app.route("/")
def index():
    return send_from_directory(".", "index.html")

@app.route("/api/data")
def data():
    return jsonify({
        "hourly": q("SELECT hour_start, entries, exits FROM v_hourly_flow ORDER BY hour_start"),
        "peak": q("SELECT hour_of_day, entries FROM v_peak_hours ORDER BY hour_of_day"),
        "least": q("SELECT street_name, parking_sessions FROM v_street_usage ORDER BY parking_sessions FETCH FIRST 10 ROWS ONLY"),
        "avg_all": q("SELECT avg_minutes FROM v_avg_duration_all"),
        "avg_street": q("SELECT street_name, avg_minutes FROM v_avg_duration ORDER BY avg_minutes DESC FETCH FIRST 10 ROWS ONLY"),
        "occ": q("SELECT street_name, bays, occupied, free_spaces FROM v_occupancy WHERE hour_start = (SELECT MAX(hour_start) FROM v_occupancy) ORDER BY bays DESC FETCH FIRST 15 ROWS ONLY"),
    })

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
