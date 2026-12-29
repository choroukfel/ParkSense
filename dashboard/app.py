"""Présentation interactive de ParkSense. Les calculs Spark sont exportés avant la démo."""
import re
import streamlit as st
import pandas as pd

from charts import DOCS, METRICS, MONTHS, NAMES, comparison, load, occupancy, performance, tuning

st.set_page_config(page_title="ParkSense · Melbourne", page_icon="🅿️", layout="wide")
report, drift, data = load()
winner = report["selected"]
test = report["test"][winner]
baseline = report["test"]["persistence"]


def fmt(x, digits=1):
    """Utiliser la virgule décimale et des espaces pour les milliers."""
    return f"{x:,.{digits}f}".replace(",", " ").replace(".", ",")


def total(row):
    return sum(row[k] for k in ("tp", "fp", "fn", "tn"))


def cards(items):
    for col, (name, value) in zip(st.columns(len(items)), items):
        col.metric(name, value, border=True)


def chart(figure, name):
    # Exporter la vue courante, y compris la métrique choisie dans le menu.
    from io import BytesIO
    buffer = BytesIO()
    figure.savefig(buffer, format="png", bbox_inches="tight", dpi=180)
    st.image(buffer.getvalue(), width="stretch")
    st.download_button("Télécharger le graphique", buffer.getvalue(), f"{name}.png", "image/png", key=name)


def table(rows):
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")


def overview():
    st.title("Une zone sera-t-elle saturée dans 30 minutes ?")
    st.write("À Melbourne, une zone est saturée quand **plus de 90 %** de ses places actives sont occupées. "
             "ParkSense observe la situation toutes les cinq minutes pour anticiper ce risque.")
    cards([("Événements en 2019", "42,7 M"), ("Exemples d’entraînement", "17,3 M"),
           ("F1 du GBT en novembre", fmt(test["f1"]*100, 2)+" %"), ("Horizon", "30 min")])
    left, right = st.columns([1.55, 1], gap="large")
    with left:
        st.subheader("Le modèle face à une règle simple")
        st.caption("Novembre 2019  /  2 025 237 exemples  /  AUC exprimée sur 100")
        chart(comparison(report), "test_novembre")
    with right:
        st.subheader("Comment lire ce résultat ?")
        st.write("La **persistance** suppose que la zone gardera son état actuel. Le **GBT** combine "
                 "plusieurs arbres de décision pour prévoir le prochain état.")
        st.info("Le GBT détecte **6 103 saturations supplémentaires** et génère **11 343 fausses alertes de plus**. "
                "Son F1 progresse de seulement **0,39 point**.")
        st.write("Une alerte correspond à une zone et à un instant. Un seul épisode peut donc produire plusieurs alertes.")
        st.caption("Pour la soutenance, commence par la démo des dix places, puis explique le compromis entre rappel et précision.")


def demo():
    st.title("À toi de tester une rue de dix places")
    st.write("Choisis une situation fictive. Le score provient du vrai GBT entraîné sur 2019, "
             "précalculé pour les 1 848 combinaisons possibles.")
    days = ["Lundi", "Mardi", "Mercredi", "Jeudi", "Vendredi", "Samedi", "Dimanche"]
    a, b, c = st.columns(3)
    day = days.index(a.selectbox("Jour local", days))
    hour = b.slider("Heure à Melbourne", 0, 23, 10)
    now = c.slider("Places occupées maintenant", 0, 10, 8)
    # 11 taux possibles par heure, 24 heures par jour. Les indices commencent à zéro.
    score = drift["demo"][(day * 24 + hour) * 11 + now]
    alert = score >= report["threshold"]
    spaces = "".join(f'<div style="background:{"#007d74" if i < now else "#edf2f5"};flex:1;'
                     f'height:42px;border-radius:5px"></div>' for i in range(10))
    st.markdown(f'<div style="display:flex;gap:6px">{spaces}</div>', unsafe_allow_html=True)
    st.caption("Vert = place occupée   ·   Gris = place libre")
    cards([(f"Occupation à {hour:02d} h", f"{now*10} %"), ("Score du GBT", fmt(score, 4)),
           ("Seuil de décision", fmt(report["threshold"], 4)),
           (f"Prévision à {hour:02d} h 30", "Alerte" if alert else "Pas d’alerte")])
    st.write("Le score sert à classer le risque. **0,80 ne veut pas dire que 80 % des places seront occupées.** "
             "La règle de persistance, elle, donnerait " + ("une alerte." if now == 10 else "aucune alerte."))
    future = st.slider("Imagine le résultat réel 30 minutes plus tard. Combien de places sont occupées ?", 0, 10, 10)
    # La réponse future sert uniquement à évaluer la prévision, jamais à la produire.
    reality = future / 10 > .9
    outcome = {(True, True): "Vrai positif · saturation détectée", (True, False): "Faux positif · fausse alerte",
               (False, True): "Faux négatif · saturation manquée", (False, False): "Vrai négatif · absence d’alerte correcte"}
    st.info(f"{outcome[alert, reality]}  —  {future}/10 places, label = {int(reality)}.")
    st.caption("Essaie 9 puis 10 places dans le futur. À exactement 90 %, le label reste 0. Le score initial reste identique.")


def models():
    st.title("Pourquoi avoir choisi le GBT ?")
    st.write("On apprend de janvier à septembre, on choisit le modèle et son seuil en octobre, "
             "puis on les évalue une seule fois sur novembre. Décembre est réservé au rejeu.")
    a, b = st.columns([1.5, 1], gap="large")
    with a:
        st.subheader("F1 sur octobre 2019")
        chart(tuning(report), "seuils_octobre")
    with b:
        st.subheader("Trois façons d’apprendre")
        st.markdown("**Régression logistique**  \nCombine les six variables avec des coefficients pour obtenir un score.\n\n"
                    "**Random Forest**  \nPlusieurs arbres apprennent en parallèle et combinent leurs avis.\n\n"
                    "**Gradient Boosted Trees (GBT)**  \nChaque nouvel arbre aide à corriger les erreurs des précédents.")
        st.write("Seulement 8,95 % des exemples d’entraînement sont saturés. La version équilibrée donne "
                 "autant de poids total aux cas saturés qu’aux autres.")
    table([{"Modèle": NAMES[k.split("_")[0]], "Poids": "Équilibrés" if k.endswith("balanced") else "Naturels",
            "Seuil": fmt(r["threshold"], 4), "F1 à 0,5": fmt(100*r["f1_at_05"], 2)+" %",
            **{label: fmt(r[m], 4) for m, label in METRICS.items()}}
           for k, r in report["validation"].items() if k != "persistence"])
    st.subheader("Matrice de confusion · novembre 2019")
    method = st.radio("Méthode", ["GBT équilibré", "Persistance"], horizontal=True)
    row = test if method.startswith("GBT") else baseline
    table([{"Observation réelle": label, "Alerte": fmt(row[pos], 0), "Pas d’alerte": fmt(row[neg], 0)}
           for label, pos, neg in [("Saturée", "tp", "fn"), ("Non saturée", "fp", "tn")]])
    st.write(f"Sur 100 alertes, environ **{fmt(100*row['precision'], 0)}** sont justifiées (précision). "
             f"Sur 100 saturations, environ **{fmt(100*row['recall'], 0)}** sont détectées (rappel). "
             "Le F1 équilibre ces deux mesures. L’AUC ROC mesure la capacité du modèle à classer les risques.")


def shift():
    st.title("2020 · Le modèle se dégrade-t-il ?")
    st.write("Le modèle et le seuil d’octobre 2019 restent fixes. Les deux graphiques répondent à des questions différentes.")
    month = st.select_slider("Mois à examiner", options=MONTHS, value=MONTHS[-1])
    index = MONTHS.index(month)
    row = drift["months"][index]["gbt"]
    cards([("Écart d’occupation sur un an", fmt(data.delta[index], 2)+" pts"),
           ("F1 du modèle", fmt(100*row["f1"], 2)+" %"),
           ("Écart de F1 depuis nov. 2019", fmt(100*(row["f1"]-test["f1"]), 2)+" pts"),
           ("Exemples du mois", fmt(total(row), 0))])
    metric = st.radio("Mesure de performance", list(METRICS), format_func=METRICS.get, horizontal=True)
    a, b = st.columns(2, gap="large")
    with a:
        st.subheader("1 · Occupation des places")
        st.caption("Occupation moyenne · mêmes 1 299 places · jours 1 à 25")
        chart(occupancy(data), "occupation")
    with b:
        st.subheader("2 · Qualité des prévisions")
        st.caption(METRICS[metric]+" sur 100 · tous les segments éligibles · jours 1 à 25")
        chart(performance(report, drift, metric), metric+"_2020")
    st.write("Le changement de l’occupation décrit une dérive des données. Pour évaluer le modèle, "
             "on compare ses alertes aux observations réelles à +30 minutes. Les populations diffèrent "
             "entre les graphiques et novembre couvre un mois complet. La saison, la fréquence des "
             "saturations et les capteurs disponibles peuvent aussi modifier les résultats.")
    st.info("En mars, le GBT atteint son F1 le plus faible (58,44 %). En avril, son F1 remonte à 74,25 %, "
            "mais la persistance fait mieux (75,17 %). La baisse de fréquentation ne suffit donc pas "
            "à expliquer la qualité des prévisions.")
    table([{"Mois": MONTHS[i], "Exemples": fmt(total(m["gbt"]), 0),
            "Saturations": fmt(100*(m["gbt"]["tp"]+m["gbt"]["fn"])/total(m["gbt"]), 2)+" %",
            **{title: fmt(m["gbt"][key], 4) for key, title in METRICS.items()},
            "F1 persistance": fmt(m["persistence"]["f1"], 4)} for i, m in enumerate(drift["months"])])


def lesson():
    st.title("Du capteur à la prédiction")
    # Les liens du guide pointent vers le dépôt local. Afficher les noms sans dépendre de GitHub.
    course = (DOCS / "COMPRENDRE_MEMBRE2.md").read_text(encoding="utf-8").split("## 6.")[0]
    st.markdown(re.sub(r"\[([^\]]+)\]\(\.\./[^)]+\)", r"`\1`", course.split("\n", 1)[1]))
    st.subheader("Du petit exemple au Big Data")
    st.code("""# Un tableau de places devient un tableau de zones.
releves.filter("is_active_sensor").groupBy("zone_id", "observed_at").agg(
    F.count("*").alias("active_bays"),
    F.sum(F.col("is_occupied").cast("int")).alias("occupied_bays")
)""", language="python")
    st.write("Spark découpe le tableau en partitions. Chaque tâche compte une partie des places, "
             "puis Spark rassemble les résultats qui ont la même zone et la même heure. "
             "Ce déplacement s’appelle le shuffle. Ici Spark tourne en local dans Docker. "
             "Le même principe peut répartir les tâches sur plusieurs machines.")
    st.write("DuckDB prépare les décomptes à partir des intervalles. Spark contrôle Silver et calcule le cube Gold. "
             "MLlib est la bibliothèque de Spark qui apprend les modèles. Le rejeu sur fichiers a reproduit les six "
             "variables pour 68 990 couples zone–instant. Le flux Kafka a donné les mêmes scores que le batch.")


def live():
    """La campagne vérifiée reste lisible quand Docker est arrêté."""
    from urllib.request import urlopen

    st.title("Flux Kafka")
    st.subheader("Journée vérifiée · 2 décembre 2019 · session demo")
    st.write("92 016 relevés de segments → 23 026 avec moins de cinq places actives exclus "
             "→ 68 990 prévisions à 30 minutes → 4 693 alertes.")
    st.caption("Résultat fixe du contrôle batch après redémarrage. Une alerte indique un risque, "
               "pas une saturation confirmée.")
    st.subheader("Dernier micro-lot non vide du service local")
    st.button("Actualiser")
    # Seules les jauges du consommateur sont lues. Aucun accès au lac depuis le navigateur.
    try:
        with urlopen("http://127.0.0.1:19110/metrics", timeout=2) as response:
            metrics = {name.removeprefix("parksense_scoring_"): float(value)
                       for line in response.read().decode().splitlines()
                       if line.startswith("parksense_scoring_")
                       for name, value in [line.split()]}
    except OSError:
        st.info("Service archive-scoring indisponible. Voir docs/SCORING.md pour le démarrer.")
        return
    if "predictions" not in metrics:
        st.info("En attente du premier lot.")
        return
    for labels in [[("messages", "Messages"), ("predictions", "Prévisions"), ("alerts", "Alertes"),
                    ("lag_messages", "En attente à la mesure")],
                   [("small", "Petits segments"), ("invalid", "Invalides"), ("late", "Hors délai"),
                    ("duplicates", "Doublons")]]:
        for column, (key, label) in zip(st.columns(4), labels):
            value = metrics.get(key, -1)
            column.metric(label, f"{value:,.0f}".replace(",", " ") if value >= 0 else "—")
    st.caption("Le retard mesure les messages restant à lire à la fin du lot. "
               "Le watermark utilise l’heure du relevé en 2019.")
    st.markdown("[Suivi Grafana](http://127.0.0.1:13000/d/parksense-scoring) · "
                "[Expériences MLflow](http://127.0.0.1:15000/)")


# Un seul écran est calculé à la fois. La navigation fonctionne sans connexion au cluster.
with st.sidebar:
    st.title("ParkSense")
    st.caption("MELBOURNE   /   2019–2020")
    pages = {"Vue d’ensemble": overview, "Démo · 10 places": demo, "Modèles et erreurs": models,
             "Dérive en 2020": shift, "Flux Kafka": live, "Cours express": lesson}
    page = st.radio("Explorer", list(pages), label_visibility="collapsed")
    st.divider()
    st.caption("Campagne riyadh-01  ·  Archives réelles")
    pdf = DOCS / "graphiques" / "ParkSense.pdf"
    if pdf.exists():
        st.download_button("Graphiques en PDF", pdf.read_bytes(), pdf.name, "application/pdf")
pages[page]()
st.divider()
st.caption("Source · City of Melbourne Open Data (CC BY)  /  [2019](https://data.melbourne.vic.gov.au/explore/dataset/on-street-car-parking-sensor-data-2019/)  ·  [2020](https://data.melbourne.vic.gov.au/explore/dataset/on-street-car-parking-sensor-data-2020-jan-may/)")
