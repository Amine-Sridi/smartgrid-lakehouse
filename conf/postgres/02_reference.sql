-- Système d'information « patrimoine » : référentiel des bâtiments et des compteurs
CREATE TABLE IF NOT EXISTS buildings (
  building_id     VARCHAR(8) PRIMARY KEY,
  building_name   TEXT NOT NULL,
  building_type   TEXT NOT NULL,
  zone            TEXT NOT NULL,
  surface_m2      INTEGER NOT NULL,
  subscribed_kw   INTEGER NOT NULL,
  year_built      INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS meters (
  meter_id        VARCHAR(8) PRIMARY KEY,
  building_id     VARCHAR(8) NOT NULL REFERENCES buildings,
  usage           TEXT NOT NULL,
  nominal_kw      NUMERIC(8,2) NOT NULL,
  installed_on    DATE NOT NULL
);
