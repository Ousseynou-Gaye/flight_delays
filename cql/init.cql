CREATE KEYSPACE IF NOT EXISTS flight_delays
WITH REPLICATION = {
  'class': 'SimpleStrategy',
  'replication_factor': 1
};

USE flight_delays;

-- Table 1 : retards par compagnie aérienne
-- Partitionné par airline → requêtes rapides par compagnie
CREATE TABLE IF NOT EXISTS delays_by_airline (
    airline_code TEXT,
    airline_name TEXT,
    year INT,
    month INT,
    total_flights BIGINT,
    delayed_flights BIGINT,
    delay_rate DOUBLE,
    avg_arrival_delay DOUBLE,
    avg_departure_delay DOUBLE,
    PRIMARY KEY ((airline_code), year, month)
) WITH CLUSTERING ORDER BY (year DESC, month DESC);

-- Table 2 : retards par aéroport
-- Partitionné par aéroport + clustering par date
CREATE TABLE IF NOT EXISTS delays_by_airport (
    airport_code TEXT,
    airport_name TEXT,
    flight_date DATE,
    total_flights BIGINT,
    delayed_flights BIGINT,
    delay_rate DOUBLE,
    avg_arrival_delay DOUBLE,
    avg_departure_delay DOUBLE,
    PRIMARY KEY ((airport_code), flight_date)
) WITH CLUSTERING ORDER BY (flight_date DESC);

-- Table 3 : retards par jour de semaine
-- Partitionné par jour de semaine
CREATE TABLE IF NOT EXISTS delays_by_weekday (
    day_of_week INT,
    day_name TEXT,
    airline_code TEXT,
    airline_name TEXT,
    total_flights BIGINT,
    delayed_flights BIGINT,
    delay_rate DOUBLE,
    avg_arrival_delay DOUBLE,
    PRIMARY KEY ((day_of_week), airline_code)
);