"""Déclare connexions, jeux de données, graphiques, tableaux de bord et rôles Superset. Idempotent, lancé au démarrage.

Deux barrières indépendantes : le rôle Superset choisit les tableaux visibles, et le rôle PostgreSQL de la connexion
(ps_analyst ou ps_engineer) interdit de lire autre chose, même depuis SQL Lab.
"""
import json
import os
from pathlib import Path

import psycopg2

from superset.app import create_app

RATE = {"expressionType": "SQL", "label": "Taux d'occupation", "sqlExpression": "SUM(occupied_minutes)::float / NULLIF(SUM(place_minutes), 0)"}
LEVELS = {"1. moins de 60 %": "#a9cbf3", "2. de 60 à 80 %": "#257de0", "3. plus de 80 %": "#0d3a70"}      # une teinte, du clair au foncé
LAST_WEEK = "last_week IS TRUE"


def sql(label: str, expression: str) -> dict:
    return {"expressionType": "SQL", "label": label, "sqlExpression": expression, "optionName": label}


def where(expression: str) -> list[dict]:
    return [{"expressionType": "SQL", "clause": "WHERE", "sqlExpression": expression}]


def number(metric, fmt, subtitle, **kw) -> tuple:
    return "big_number_total", {"metric": metric, "y_axis_format": fmt, "subheader": subtitle, "header_font_size": 0.4} | kw


def bars(x, metric, fmt, horizontal=False, **kw) -> tuple:
    return "echarts_timeseries_bar", {
        "x_axis": x, "metrics": [metric], "groupby": [], "orientation": "horizontal" if horizontal else "vertical",
        "y_axis_format": fmt, "x_axis_sort": metric["label"] if horizontal else x, "x_axis_sort_asc": True,
        "row_limit": 1000, "show_legend": False, "rich_tooltip": True, "show_value": True, "color_scheme": "parksense",
        "xAxisForceCategorical": True, "truncateYAxis": False} | kw


def lines(x, metric, by, fmt, **kw) -> tuple:
    return "echarts_timeseries_line", {
        "x_axis": x, "metrics": [metric], "groupby": [by], "y_axis_format": fmt, "x_axis_sort": x, "x_axis_sort_asc": True,
        "xAxisForceCategorical": True, "row_limit": 10000, "show_legend": True, "rich_tooltip": True,
        "color_scheme": "parksense", "markerEnabled": True, "markerSize": 6} | kw


# nom -> (jeu de données, type, paramètres)
CHARTS = {
    "Taux d'occupation, 7 derniers jours": ("gold.v_occupancy", *number(RATE, ".1%", "places actives occupées", adhoc_filters=where(LAST_WEEK))),
    "Zones prédites saturées dans 30 min": ("gold.v_forecast_now", *number(
        sql("Alertes", "COUNT(*) FILTER (WHERE alert)"), ",d", "au dernier relevé disponible")),
    "Dépassements de durée": ("gold.v_street", *number(
        sql("Dépassements", "SUM(overstays)::float / NULLIF(SUM(limited_stays), 0)"), ".1%", "des séjours soumis à une limite")),
    "F1 du modèle en production": ("gold.v_model_production", *number(sql("F1", "MAX(f1)"), ".3f", "zones saturées, données réelles de nov. 2019")),
    # x = longitude, y = latitude : lisible sans fond de carte ni jeton Mapbox. La vue avec fond de carte est dans Grafana.
    "Carte des zones : occupation des 7 derniers jours": ("gold.v_zone_week", "bubble_v2", {
        "entity": "zone_label", "series": "level", "x": sql("Longitude", "MAX(lon)"), "y": sql("Latitude", "MAX(lat)"),
        "size": sql("Places actives", "MAX(active_bays)"), "max_bubble_size": "15", "color_scheme": "parksense", "row_limit": 1000,
        "xAxisFormat": ".3f", "yAxisFormat": ".3f", "x_axis_label": "Longitude", "y_axis_label": "Latitude",
        "x_axis_title_margin": 30, "y_axis_title_margin": 50, "truncateXAxis": True, "truncateYAxis": True,
        "y_axis_bounds": [-37.83, -37.785], "show_legend": True, "opacity": 0.7}),
    "Prévisions à 30 minutes, zones les plus exposées": ("gold.v_forecast_now", "table", {
        "query_mode": "raw", "all_columns": ["street", "area", "zone_id", "occupancy_rate", "score", "alert", "target_at"],
        "order_by_cols": ['["score", false]'], "row_limit": 25, "server_page_length": 10, "page_length": 10, "show_cell_bars": False,
        "column_config": {"occupancy_rate": {"d3NumberFormat": ".0%"}, "score": {"d3NumberFormat": ".2f"}}}),
    "Profil horaire par type de jour": ("gold.v_occupancy", *lines("hour", RATE, "day_type", ".0%", x_axis_title="Heure de Melbourne", x_axis_title_margin=30)),
    "Occupation par heure et jour de semaine": ("gold.v_occupancy", "heatmap_v2", {
        "x_axis": "hour_label", "groupby": "day_name", "metric": RATE, "sort_x_axis": "alpha_asc", "sort_y_axis": "alpha_desc",
        "linear_color_scheme": "parksense_blue", "y_axis_format": ".0%", "normalize_across": "heatmap", "legend_type": "continuous",
        "show_legend": True, "row_limit": 1000, "xscale_interval": 1, "yscale_interval": 1}),
    "Top 10 des zones saturées (minutes par jour)": ("gold.v_saturation", *bars(
        "zone_label", sql("Minutes saturées par jour", "SUM(saturated_minutes)::float / COUNT(DISTINCT local_date)"), ",.0f", True, row_limit=10)),
    "Dépassements par rue, 10 premières": ("gold.v_street", *bars("street", sql("Dépassements", "SUM(overstays)"), ",d", True, row_limit=10)),
    "Tendance mensuelle par quartier": ("gold.v_occupancy", *lines(
        "month_label", RATE, "area", ".0%", limit=5, timeseries_limit_metric=sql("Places", "SUM(place_minutes)"), truncateYAxis=False)),
    "Occupation par type de restriction": ("gold.v_restriction", *bars("restriction_type", RATE, ".0%", True)),
    "Durée moyenne de stationnement par quartier (min)": ("gold.v_street", *bars(
        "area", sql("Durée moyenne", "SUM(stay_minutes) / NULLIF(SUM(stays), 0)"), ",.0f", True)),
    "Amendes par quartier (agrégées)": ("gold.v_fines", *bars("area", sql("Amendes", "SUM(fines)"), ",d", True)),
    "Contrôles pseudonymisés, 30 derniers jours": ("silver.fines_masked", "table", {
        "query_mode": "raw", "all_columns": ["issued_at", "street", "offence", "amount_aud", "plate_masked"],
        "order_by_cols": ['["issued_at", false]'], "row_limit": 500, "page_length": 20, "show_cell_bars": False}),
}
CITY = [["Taux d'occupation, 7 derniers jours", "Zones prédites saturées dans 30 min", "Dépassements de durée", "F1 du modèle en production"],
        ["Carte des zones : occupation des 7 derniers jours", "Prévisions à 30 minutes, zones les plus exposées"],
        ["Profil horaire par type de jour", "Occupation par heure et jour de semaine"],
        ["Top 10 des zones saturées (minutes par jour)", "Dépassements par rue, 10 premières"],
        ["Tendance mensuelle par quartier", "Occupation par type de restriction"],
        ["Durée moyenne de stationnement par quartier (min)", "Amendes par quartier (agrégées)"]]
DASHBOARDS = {"parksense": ("ParkSense : stationnement à Melbourne", CITY),
              "parksense-controles": ("ParkSense : contrôles (accès restreint)", [["Contrôles pseudonymisés, 30 derniers jours"]])}


def layout(rows, ids) -> dict:
    pos = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]}}
    for r, names in enumerate(rows):
        row = f"ROW-{r}"
        pos["GRID_ID"]["children"].append(row)
        pos[row] = {"type": "ROW", "id": row, "children": [], "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for name in names:
            key = f"CHART-{ids[name]}"
            pos[row]["children"].append(key)
            pos[key] = {"type": "CHART", "id": key, "children": [], "parents": ["ROOT_ID", "GRID_ID", row],
                        "meta": {"chartId": ids[name], "sliceName": name, "width": 12 // len(names), "height": 22 if len(names) == 4 else 52}}
    return pos


def main() -> None:
    from superset import db, security_manager as sm
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.core import Database
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    # Les vues doivent exister avant d'être déclarées, même si le DAG n'a encore rien publié
    with psycopg2.connect(host="postgres", dbname="serving", user="ps_serving", password=os.environ["SERVING_PASSWORD"]) as conn:
        with conn.cursor() as c:
            c.execute(Path("/app/serving/gold.sql").read_text(encoding="utf-8"))

    def get(model, **key):
        found = db.session.query(model).filter_by(**key).one_or_none()
        if found is None:
            found = model(**key)
            db.session.add(found)
        return found

    databases = {}
    for schema, name, user, secret in (("gold", "ParkSense Gold", "ps_analyst", "ANALYST_PASSWORD"),
                                       ("silver", "ParkSense Silver", "ps_engineer", "ENGINEER_PASSWORD")):
        d = databases[schema] = get(Database, database_name=name)
        d.set_sqlalchemy_uri(f"postgresql+psycopg2://{user}:{os.environ[secret]}@postgres:5432/serving")
        d.expose_in_sqllab = True
        db.session.flush()
        sm.add_permission_view_menu("database_access", d.perm)

    admin, datasets, charts = sm.find_user("admin"), {}, {}
    for full in sorted({c[0] for c in CHARTS.values()}):
        schema, name = full.split(".")
        t = datasets[full] = get(SqlaTable, table_name=name, schema=schema, database_id=databases[schema].id)
        t.database = databases[schema]
        db.session.flush()
        t.fetch_metadata()
    for name, (dataset, viz, params) in CHARTS.items():
        t = datasets[dataset]
        s = charts[name] = get(Slice, slice_name=name)
        s.viz_type, s.datasource_type, s.datasource_id, s.datasource_name = viz, "table", t.id, t.table_name
        s.params = json.dumps({"viz_type": viz, "datasource": f"{t.id}__table", "time_range": "No filter", "adhoc_filters": []} | params)
        s.query_context, s.owners = None, [admin]
    db.session.flush()
    for slug, (title, rows) in DASHBOARDS.items():
        d = get(Dashboard, slug=slug)
        d.dashboard_title, d.published, d.owners = title, True, [admin]
        d.slices = [charts[n] for row in rows for n in row]
        d.position_json = json.dumps(layout(rows, {n: c.id for n, c in charts.items()}))
        d.json_metadata = json.dumps({"color_scheme": "parksense",
                                       "label_colors": LEVELS, "refresh_frequency": 300, "cross_filters_enabled": True})

    # Analyste : Gold. Data engineer : Gold et contrôles masqués. Administrateur : tout.
    gamma, sqllab = sm.find_role("Gamma").permissions, sm.find_role("sql_lab").permissions
    for role, schemas, login, secret in (("ParkSense Analyste", ["gold"], "analyste", "ANALYST_PASSWORD"),
                                         ("ParkSense Data engineer", ["gold", "silver"], "ingenieur", "ENGINEER_PASSWORD")):
        r = sm.add_role(role) or sm.find_role(role)
        r.permissions = list({p.id: p for p in [*gamma, *sqllab, *(
            sm.find_permission_view_menu("database_access", databases[s].perm) for s in schemas)]}.values())
        if not sm.find_user(login):
            sm.add_user(login, "ParkSense", login.capitalize(), f"{login}@parksense.local", r, password=os.environ[secret])
    db.session.commit()
    print(f"Superset : {len(charts)} graphiques, {len(DASHBOARDS)} tableaux de bord, 2 rôles")


if __name__ == "__main__":
    with create_app().app_context():
        main()
