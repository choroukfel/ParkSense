"""Évaluer la saturation quand une ligne représente plusieurs observations identiques."""
from pyspark.sql import functions as F


def score_counts(predictions):
    """Compter les vrais 1 et les vrais 0 pour chaque score, du plus élevé au plus bas."""
    # Pour un score de 0,8, on peut avoir 12 cas saturés et 3 cas non saturés.
    # Spark additionne les fréquences avant de rapatrier ces compteurs. Aucun poids de
    # rééquilibrage de l'entraînement ne doit intervenir dans les métriques.
    grouped = (predictions.groupBy("score")
               .agg(F.sum(F.when(F.col("label") == 1, F.col("frequency")).otherwise(0)).alias("yes"),
                    F.sum(F.when(F.col("label") == 0, F.col("frequency")).otherwise(0)).alias("no"))
               .orderBy(F.desc("score")))
    return [(r.score, r.yes, r.no) for r in grouped.collect()]


def classification(tp, fp, positives, negatives):
    """Transformer les nombres d'alertes correctes, erronées et manquées en métriques."""
    fn = positives - tp
    # Précision : sur toutes mes alertes, quelle part était justifiée ?
    # Rappel : sur les saturations réelles, quelle part ai-je détectée ?
    # F1 : moyenne harmonique des deux, nulle si aucune alerte n'est correcte.
    return dict(tp=tp, fp=fp, fn=fn, tn=negatives - fp,
                precision=tp / max(1, tp + fp), recall=tp / positives,
                f1=2 * tp / (2 * tp + fp + fn))


def evaluate(histogram, threshold=None, *, strict=False):
    """En validation seulement, omettre le seuil pour rechercher le meilleur F1."""
    positives = sum(yes for _, yes, _ in histogram)
    negatives = sum(no for _, _, no in histogram)
    if not positives or not negatives:
        raise ValueError("L'AUC nécessite au moins une observation de chaque classe")

    tp = fp = area_twice = 0
    best = None
    for score, yes, no in histogram:
        if score is None or not 0 <= score <= 1:
            raise ValueError("Score hors de [0, 1]")
        # En descendant le seuil, ce groupe rejoint les alertes. Chaque paire positif/négatif
        # bien classée rapporte un point pour l'AUC, une égalité rapporte un demi-point.
        # La multiplication par deux permet de ne manipuler que des entiers dans la boucle.
        area_twice += (2 * tp + yes) * no
        tp += yes
        fp += no
        if threshold is None:
            candidate = classification(tp, fp, positives, negatives)
            # Les scores décroissent. En cas d'égalité, conserver le seuil le plus haut.
            if best is None or candidate["f1"] > best["f1"]:
                best = dict(threshold=score, **candidate)
        elif score > threshold or (not strict and score == threshold):
            # Avec un seuil imposé, la dernière valeur admissible inclut toutes les alertes.
            best = dict(threshold=threshold, **classification(tp, fp, positives, negatives))

    if best is None:
        best = dict(threshold=threshold, **classification(0, 0, positives, negatives))
    return dict(auc=area_twice / (2 * positives * negatives), **best)
