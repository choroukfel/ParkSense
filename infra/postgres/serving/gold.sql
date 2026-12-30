-- Base de service : tables lues par Superset et Grafana. Idempotent, appliqué par jobs/publish_serving.py (ps_serving).
-- Les droits viennent des privilèges par défaut posés dans init/01_databases.sh :
--   gold -> analyste et data engineer | silver -> data engineer.
CREATE TABLE IF NOT EXISTS gold.zone (
  zone_id INT PRIMARY KEY, street TEXT, area TEXT, lat DOUBLE PRECISION, lon DOUBLE PRECISION, bay_count INT);
CREATE TABLE IF NOT EXISTS gold.calendar (date DATE PRIMARY KEY, is_holiday INT, holiday_name TEXT);
CREATE TABLE IF NOT EXISTS gold.occupancy_hour (
  zone_id INT, local_date DATE, hour INT, source TEXT, place_minutes BIGINT, occupied_minutes BIGINT);
CREATE INDEX IF NOT EXISTS occupancy_hour_date ON gold.occupancy_hour (local_date);
CREATE TABLE IF NOT EXISTS gold.occupancy_restriction (
  zone_id INT, month_start DATE, dow INT, hour INT, restriction_type TEXT, place_minutes BIGINT, occupied_minutes BIGINT);
CREATE TABLE IF NOT EXISTS gold.saturation_day (
  zone_id INT, local_date DATE, saturated_minutes BIGINT, observed_minutes BIGINT, peak_rate DOUBLE PRECISION);
CREATE TABLE IF NOT EXISTS gold.street_day (
  zone_id INT, street TEXT, local_date DATE, stays BIGINT, limited_stays BIGINT, overstays BIGINT, stay_minutes DOUBLE PRECISION);
CREATE TABLE IF NOT EXISTS gold.forecast (
  zone_id INT, observed_at TIMESTAMPTZ, target_at TIMESTAMPTZ, active_bays BIGINT, occupancy_rate DOUBLE PRECISION,
  score DOUBLE PRECISION, threshold DOUBLE PRECISION, alert BOOLEAN, actual BOOLEAN, model_version TEXT, predicted_at TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS gold.model_run (
  run TEXT, trained_at TIMESTAMPTZ, algorithm TEXT, version TEXT, promoted BOOLEAN, auc DOUBLE PRECISION,
  precision DOUBLE PRECISION, recall DOUBLE PRECISION, f1 DOUBLE PRECISION, production_f1 DOUBLE PRECISION,
  persistence_f1 DOUBLE PRECISION);
CREATE TABLE IF NOT EXISTS gold.quality_run (
  dataset TEXT, batch TEXT, run_at TIMESTAMPTZ, total BIGINT, valid BIGINT, rejected BIGINT, gate_passed BOOLEAN);
CREATE TABLE IF NOT EXISTS gold.publication (name TEXT PRIMARY KEY, published_at TIMESTAMPTZ, row_count BIGINT);

-- Motifs de rejet détaillés de chaque lot : réservés au data engineer.
CREATE TABLE IF NOT EXISTS silver.quality_detail (
  dataset TEXT, batch TEXT, run_at TIMESTAMPTZ, total BIGINT, rejected BIGINT, reasons TEXT);

CREATE OR REPLACE VIEW gold.v_occupancy AS
  SELECT o.zone_id, z.street, z.area, z.lat, z.lon, o.local_date, date_trunc('month', o.local_date)::date AS month_start,
         o.hour, extract(isodow FROM o.local_date)::int AS dow,
         (ARRAY['1 lun','2 mar','3 mer','4 jeu','5 ven','6 sam','7 dim'])[extract(isodow FROM o.local_date)::int] AS day_name,
         CASE WHEN c.is_holiday = 1 THEN 'Jour férié' WHEN extract(isodow FROM o.local_date) >= 6 THEN 'Week-end'
              ELSE 'Jour ouvré' END AS day_type,
         o.source, o.place_minutes, o.occupied_minutes,
         -- Superset affiche l'heure 0 comme <NULL>, les dates en axe comme des nombres, et refuse les sous-requêtes
         to_char(o.hour, 'FM00') AS hour_label, to_char(o.local_date, 'YYYY-MM') AS month_label,
         o.local_date > (SELECT max(local_date) - 7 FROM gold.occupancy_hour) AS last_week
  FROM gold.occupancy_hour o JOIN gold.zone z USING (zone_id) LEFT JOIN gold.calendar c ON c.date = o.local_date;
CREATE OR REPLACE VIEW gold.v_restriction AS
  SELECT r.*, z.street, z.area FROM gold.occupancy_restriction r JOIN gold.zone z USING (zone_id);
CREATE OR REPLACE VIEW gold.v_saturation AS
  SELECT s.*, z.street, z.area, z.street || ' (' || s.zone_id || ')' AS zone_label
  FROM gold.saturation_day s JOIN gold.zone z USING (zone_id);
CREATE OR REPLACE VIEW gold.v_street AS
  SELECT s.*, z.area FROM gold.street_day s JOIN gold.zone z USING (zone_id);
-- Dernière prévision de chaque zone, au dernier relevé disponible
CREATE OR REPLACE VIEW gold.v_forecast_now AS
  SELECT f.zone_id, z.street, z.area, z.lat, z.lon, f.observed_at, f.target_at, f.active_bays, f.occupancy_rate, f.score,
         f.threshold, f.alert, f.model_version
  FROM gold.forecast f JOIN gold.zone z USING (zone_id)
  WHERE f.observed_at = (SELECT max(observed_at) FROM gold.forecast);
CREATE OR REPLACE VIEW gold.v_forecast_quality AS
  SELECT date_trunc('hour', target_at) AS target_hour,
         count(*) FILTER (WHERE alert AND actual) AS true_alerts, count(*) FILTER (WHERE alert AND NOT actual) AS false_alerts,
         count(*) FILTER (WHERE NOT alert AND actual) AS missed
  FROM gold.forecast WHERE actual IS NOT NULL GROUP BY 1;
CREATE OR REPLACE VIEW gold.v_model_production AS
  SELECT * FROM gold.model_run WHERE promoted ORDER BY trained_at DESC LIMIT 1;
-- Une ligne par zone sur les 7 derniers jours, pour les cartes
CREATE OR REPLACE VIEW gold.v_zone_week AS
  SELECT w.*, CASE WHEN rate > 0.8 THEN '3. plus de 80 %' WHEN rate > 0.6 THEN '2. de 60 à 80 %' ELSE '1. moins de 60 %' END AS level
  FROM (SELECT z.zone_id, z.street || ' (' || z.zone_id || ')' AS zone_label, z.area, z.lat, z.lon,
               sum(o.occupied_minutes)::float / nullif(sum(o.place_minutes), 0) AS rate,
               round(sum(o.place_minutes) / (60.0 * count(*)))::int AS active_bays
        FROM gold.occupancy_hour o JOIN gold.zone z USING (zone_id)
        WHERE o.local_date > (SELECT max(local_date) - 7 FROM gold.occupancy_hour)
        GROUP BY z.zone_id, z.street, z.area, z.lat, z.lon) w;
