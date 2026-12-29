"""Graphiques Matplotlib communs à la présentation PDF et à Streamlit."""
import json
from pathlib import Path

import pandas as pd
from matplotlib.backends.backend_pdf import PdfPages
from matplotlib.figure import Figure
from matplotlib.ticker import PercentFormatter

DOCS = Path(__file__).resolve().parents[1] / "docs"
INK, SEA, CLAY, MUTED = "#142f43", "#007d74", "#c4512c", "#546b7a"
MONTHS = ["Jan.", "Fév.", "Mars", "Avril", "Mai"]
METRICS = {"f1": "F1", "precision": "Précision", "recall": "Rappel", "auc": "AUC ROC"}
NAMES = {"logistic": "Régression logistique", "forest": "Random Forest", "gbt": "GBT"}


def load():
    # Ces fichiers légers permettent de présenter les résultats sans Docker ni réseau.
    report = json.loads((DOCS / "resultats_riyadh_01.json").read_text(encoding="utf-8"))
    drift = json.loads((DOCS / "drift_2020.json").read_text(encoding="utf-8"))
    if drift["run"] != report["run"] or drift["threshold"] != report["threshold"]:
        raise ValueError("Le modèle ou son seuil a changé entre les deux évaluations.")
    return report, drift, pd.read_csv(DOCS / "occupation_mensuelle.csv")


def canvas():
    # Chaque appel crée sa propre figure afin de ne pas mélanger les sessions Streamlit.
    fig = Figure(figsize=(8, 4.3), dpi=130, layout="constrained")
    ax = fig.subplots()
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0, colors=MUTED, labelsize=11, pad=8)
    ax.set_axisbelow(True)
    return fig, ax


def trend(series, reference=None):
    """Comparer deux courbes. Les valeurs sont exprimées en pourcentages."""
    fig, ax = canvas()
    ax.grid(axis="y", color="#dfe7eb")
    ax.yaxis.set_major_formatter(PercentFormatter(100, 0))
    for i, (name, values) in enumerate(series.items()):
        color = [SEA, CLAY][i]
        ax.plot(MONTHS, values, color=color, marker=["o", "s"][i], ms=7, lw=2.7, label=name)
        # Les étiquettes se placent de chaque côté des courbes, même quand elles se croisent.
        other = list(series.values())[1-i]
        for x, value in enumerate(values):
            above = value > other[x] or (value == other[x] and i == 0)
            # Sur une pente forte, décaler la valeur du côté libre de la courbe.
            offset = -13 if x == 2 and above and reference is not None else 0
            ax.annotate(f"{value:.1f}".replace(".", ","), (x, value), color=color, ha="center",
                        xytext=(offset, 11 if above else -18), textcoords="offset points", fontsize=11,
                        bbox=dict(facecolor="white", edgecolor="none", pad=.4))
    if reference is not None:
        ax.axhline(reference, ls="--", color=MUTED, lw=1.4, label="GBT · nov. 2019")
    ax.margins(x=.08, y=.19)
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1.02), ncol=3, frameon=False, labelcolor=INK)
    return fig


def occupancy(data):
    return trend({"2019": data.y2019.tolist(), "2020": data.y2020.tolist()})


def performance(report, drift, metric="f1"):
    # Novembre est le test hors entraînement. Les mois 2020 gardent son seuil fixe.
    series = {label: [100 * m[key][metric] for m in drift["months"]]
              for label, key in [("GBT équilibré", "gbt"), ("Persistance", "persistence")]}
    return trend(series, 100 * report["test"][report["selected"]][metric])


def comparison(report):
    fig, ax = canvas()
    ax.grid(axis="x", color="#dfe7eb")
    ax.xaxis.set_major_formatter(PercentFormatter(100, 0))
    for j, (metric, title) in enumerate(METRICS.items()):
        for i, (label, key, color) in enumerate([("GBT équilibré", report["selected"], SEA),
                                                ("Persistance", "persistence", CLAY)]):
            value = 100 * report["test"][key][metric]
            bars = ax.barh(3-j + .18-i*.36, value, .29, color=color, label=label if not j else None)
            ax.bar_label(bars, labels=[f"{value:.2f}".replace(".", ",")], padding=5, color=INK)
    ax.set_yticks(range(4), list(METRICS.values())[::-1])
    ax.set_xlim(0, 108)
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1), ncol=2, frameon=False)
    return fig


def tuning(report):
    # Les deux extrémités montrent le F1 avant et après choix du seuil sur octobre.
    fig, ax = canvas()
    values = [(name, row) for name, row in report["validation"].items() if name != "persistence"]
    labels = []
    for i, (name, row) in enumerate(values):
        algo, mode = name.split("_")
        labels.append(NAMES[algo] + (" · équilibré" if mode == "balanced" else ""))
        a, b = row["f1_at_05"] * 100, row["f1"] * 100
        ax.plot([a, b], [i, i], color="#b9cdd3", lw=3)
        ax.scatter(a, i, c=CLAY, s=55, label="Seuil 0,5" if i == 0 else None, zorder=3)
        ax.scatter(b, i, c=SEA, s=55, label="Seuil optimisé" if i == 0 else None, zorder=3)
        ax.text(b+.45, i, f"{b:.2f}".replace(".", ","), va="center", color=INK)
    ax.set_yticks(range(len(labels)), labels)
    ax.set_xlim(42, 63)
    ax.xaxis.set_major_formatter(PercentFormatter(100, 0))
    ax.grid(axis="x", color="#dfe7eb")
    ax.margins(y=.1)
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1), ncol=2, frameon=False)
    return fig


def export():
    """Générer des illustrations réutilisables dans les diapositives et un PDF de secours."""
    report, drift, data = load()
    output = DOCS / "graphiques"
    output.mkdir(exist_ok=True)
    pages = [
        ("selection", "Octobre 2019 · Comment le seuil change le F1", tuning(report),
         "Validation sur 2 038 173 exemples. Le seuil retenu est ensuite figé."),
        ("test", "Novembre 2019 · Détecter plus de saturations", comparison(report),
         "2 025 237 exemples. L’AUC est multipliée par 100 pour la comparaison."),
        ("occupation", "Occupation des mêmes 1 299 places", occupancy(data),
         "Part moyenne du temps occupé. Jours 1 à 25 de chaque mois, couverture minimale de 80 %."),
        ("f1", "2020 · Le modèle conserve-t-il son F1 ?", performance(report, drift),
         "Tous les segments éligibles, jours 1 à 25. Modèle et seuil de 2019 inchangés."),
    ]
    with PdfPages(output / "ParkSense.pdf") as pdf:
        for i, (name, title, fig, caption) in enumerate(pages, 1):
            fig.set_size_inches(11, 6.4)
            fig.get_layout_engine().set(w_pad=.32, h_pad=.18)
            fig.suptitle(f"ParkSense    /    0{i}      {title}", fontsize=17, color=INK, weight="bold")
            fig.supxlabel(caption + "\nMelbourne Open Data · ParkSense · riyadh-01", fontsize=10, color=MUTED)
            pdf.savefig(fig)
            fig.savefig(output / f"{name}.png", dpi=145)


if __name__ == "__main__":
    export()
