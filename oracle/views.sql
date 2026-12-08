-- Smart Parking: the five analyses as views on top of the tables written by Spark.
-- Run as user parking (after parking_job.py has created STREET_HOURLY and STREET_CAPACITY).

-- 5) entries / exits per hour
CREATE OR REPLACE VIEW v_hourly_flow AS
SELECT hour_start, SUM(entries) AS entries, SUM(exits) AS exits
FROM street_hourly
GROUP BY hour_start;

-- 2) peak hours: entries by hour of the day
CREATE OR REPLACE VIEW v_peak_hours AS
SELECT SUBSTR(hour_start, 12, 2) AS hour_of_day, SUM(entries) AS entries
FROM street_hourly
GROUP BY SUBSTR(hour_start, 12, 2);

-- 3) rarely used sections: parking sessions per street (entries only)
CREATE OR REPLACE VIEW v_street_usage AS
SELECT street_name, SUM(entries) AS parking_sessions
FROM street_hourly
GROUP BY street_name;

-- 4) average stay per street (zero durations excluded)
CREATE OR REPLACE VIEW v_avg_duration AS
SELECT street_name, ROUND(SUM(dur_sum) / NULLIF(SUM(dur_cnt), 0), 1) AS avg_minutes
FROM street_hourly
GROUP BY street_name;

-- overall average (should be 58.5 for the one-day dataset)
CREATE OR REPLACE VIEW v_avg_duration_all AS
SELECT ROUND(SUM(dur_sum) / NULLIF(SUM(dur_cnt), 0), 1) AS avg_minutes
FROM street_hourly;

-- 1) occupied / free spaces: running sum of (entries - exits) per street.
--    Capacity is ESTIMATED as the number of distinct bays seen in the street.
CREATE OR REPLACE VIEW v_occupancy AS
SELECT h.hour_start,
       h.street_name,
       c.bays,
       SUM(h.net_change) OVER (PARTITION BY h.street_name ORDER BY h.hour_start) AS occupied,
       c.bays - SUM(h.net_change) OVER (PARTITION BY h.street_name ORDER BY h.hour_start) AS free_spaces
FROM street_hourly h
JOIN street_capacity c ON c.street_name = h.street_name;

-- quick checks
SET PAGESIZE 60 LINESIZE 160
COLUMN street_name FORMAT A30

PROMPT === overall average stay (expect 58.5) ===
SELECT * FROM v_avg_duration_all;

PROMPT === top 3 peak hours (entries) ===
SELECT * FROM (SELECT * FROM v_peak_hours ORDER BY entries DESC) FETCH FIRST 3 ROWS ONLY;

PROMPT === 5 least used streets ===
SELECT * FROM (SELECT * FROM v_street_usage ORDER BY parking_sessions) FETCH FIRST 5 ROWS ONLY;

EXIT
