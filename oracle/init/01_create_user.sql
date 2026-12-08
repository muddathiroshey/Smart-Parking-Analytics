-- Runs ONCE, on the first start of the Oracle container (right after the database is created).
-- It creates the application user used by Spark / SQL Developer.
-- Login: user parking, password Parking_Pass_123, service FREEPDB1.

-- scripts run in the container database, so switch to the pluggable database first
ALTER SESSION SET CONTAINER = FREEPDB1;

CREATE USER parking IDENTIFIED BY "Parking_Pass_123"
-- CREATE USER IF NOT EXISTS parking IDENTIFIED BY "Parking_Pass_123"
  DEFAULT TABLESPACE users
  QUOTA UNLIMITED ON users;

GRANT CREATE SESSION, CREATE TABLE, CREATE VIEW, CREATE SEQUENCE, CREATE PROCEDURE TO parking;
