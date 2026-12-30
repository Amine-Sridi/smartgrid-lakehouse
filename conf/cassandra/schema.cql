CREATE KEYSPACE IF NOT EXISTS smartgrid
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- ===== Vues temps réel (couche vitesse) =====
-- Requête : « puissance de chaque bâtiment, tranche par tranche, pour un jour donné »
CREATE TABLE IF NOT EXISTS smartgrid.rt_slots (
  day date, slot_start timestamp, building_id text,
  kwh double, load_kw double, peak_meter_kwh double, voltage_avg double, readings int, updated_at timestamp,
  PRIMARY KEY ((day), slot_start, building_id)
) WITH CLUSTERING ORDER BY (slot_start DESC, building_id ASC) AND default_time_to_live = 2592000;

-- Requête : « dernières alertes du jour »
CREATE TABLE IF NOT EXISTS smartgrid.rt_anomalies (
  day date, event_time timestamp, meter_id text,
  building_id text, usage text, kind text, severity text,
  kwh double, expected_kwh double, score double, detected_at timestamp,
  PRIMARY KEY ((day), event_time, meter_id)
) WITH CLUSTERING ORDER BY (event_time DESC, meter_id ASC) AND default_time_to_live = 2592000;

-- Requête : « dernier état connu des compteurs d'un bâtiment »
CREATE TABLE IF NOT EXISTS smartgrid.rt_meter_state (
  building_id text, meter_id text, usage text, event_time timestamp, kwh double, voltage double,
  PRIMARY KEY ((building_id), meter_id)
);

-- ===== Vues batch (recalculées depuis la couche Gold) =====
CREATE TABLE IF NOT EXISTS smartgrid.bv_buildings (
  building_id text PRIMARY KEY, building_name text, building_type text, zone text,
  surface_m2 int, subscribed_kw int, meters int
);

CREATE TABLE IF NOT EXISTS smartgrid.bv_daily (
  month text, day date, building_id text,
  kwh double, peak_kw double, load_factor double, completeness double,
  PRIMARY KEY ((month), day, building_id)
);

CREATE TABLE IF NOT EXISTS smartgrid.bv_monthly (
  month text, building_id text, rank int, kwh double, kwh_per_m2 double, peak_kw double, night_share double, anomalies int,
  PRIMARY KEY ((month), building_id)
);

CREATE TABLE IF NOT EXISTS smartgrid.bv_profile (
  day_type text, hour int, building_id text, expected_kw double,
  PRIMARY KEY ((day_type), hour, building_id)
);

CREATE TABLE IF NOT EXISTS smartgrid.bv_forecast (
  day date, hour_start timestamp, building_id text, forecast_kwh double,
  PRIMARY KEY ((day), hour_start, building_id)
);

CREATE TABLE IF NOT EXISTS smartgrid.bv_quality (
  bucket text, run_at timestamp, check_name text, value double, status text,
  PRIMARY KEY ((bucket), run_at, check_name)
) WITH CLUSTERING ORDER BY (run_at DESC, check_name ASC);

-- Horizon batch : dernier jour complet couvert par les vues batch (clé de la fusion Lambda)
CREATE TABLE IF NOT EXISTS smartgrid.batch_meta (key text PRIMARY KEY, value text, updated_at timestamp);
