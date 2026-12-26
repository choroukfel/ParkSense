# Comprendre Membre 2 avec une seule rue

**À 10 h, peut-on prévenir un conducteur que sa zone sera saturée à 10 h 30 ?**

Imagine une zone de dix places actives. On dispose de ces deux relevés fictifs.

| Heure locale | Places actives | Places occupées | Taux |
|---|---:|---:|---:|
| 10 h | 10 | 8 | 80 % |
| 10 h 30 | 10 | 10 | 100 % |

## 1. Que représente une ligne ?

| Fichier à ouvrir | Signification d'une ligne |
|---|---|
| [prepare_archives.py](../scripts/prepare_archives.py) | Une place est libre ou occupée entre deux instants. |
| [archive_counts.py](../scripts/archive_counts.py) | À 10 h, cette zone compte 8 places occupées sur 10 actives. |
| [archive_batch.py](../src/parksense/jobs/archive_batch.py) | Le même décompte avec heure locale, instant UTC et période d'utilisation. |
| [gold_occupation.py](../src/parksense/jobs/gold_occupation.py) | Une synthèse pour le tableau de bord, par exemple une rue sur une heure entière. |
| [features.py](../src/parksense/features.py) | Les informations disponibles à 10 h et, pour apprendre, la réponse observée à 10 h 30. |

Le cube de 10 h à 11 h connaît déjà la fin de l'heure. Le donner au modèle à 10 h reviendrait à lui souffler une partie de la réponse. Le modèle part du décompte instantané de Silver.

## 2. Comment lire une transformation Spark ?

Dans `features_from_counts`, lis chaque appel de gauche à droite.

```python
zones = (counts.filter(F.col("active_bays") >= MIN_BAYS_PER_ZONE)
         .withColumn("occupancy_rate", F.col("occupied_bays") / F.col("active_bays")))
```

- `counts` est un DataFrame, un tableau dont Spark peut répartir le calcul.
- `F.col` désigne une colonne. `filter` conserve les lignes qui vérifient la condition. Nos dix places dépassent le minimum de cinq.
- `withColumn` calcule une colonne. Pour notre ligne, `occupancy_rate` vaut 8 ÷ 10, donc 0,8.
- Spark prépare ces opérations. Une action comme `show()`, `count()` ou l'écriture d'une table déclenche le calcul.

L'heure et le jour sont chacun représentés par deux nombres, comme les coordonnées d'une aiguille sur un cadran. Le taux, le nombre de places et ces quatre coordonnées donnent les six entrées du modèle.

## 3. D'où vient le label ?

Dans `training_examples`, la ligne de 10 h 30 donne la réponse. Son taux dépasse strictement 90 %, donc `label = 1`. Avec neuf places occupées sur dix, la réponse serait 0.

Pour relier les deux lignes, Spark soustrait 30 minutes à l'heure de la réponse dans une copie du tableau. La jointure retrouve alors la ligne de 10 h de la même zone, source et période. Sans relevé à 10 h 30, elle ne crée aucun exemple. En direct, on calcule seulement les six entrées.

## 4. Comment apprend-on ?

1. [prepare_training.py](../src/parksense/jobs/prepare_training.py) regroupe les exemples identiques. Une ligne avec `frequency = 20` représente vingt observations.
2. [train_archive.py](../src/parksense/jobs/train_archive.py) combine les six entrées dans un vecteur. `fit` apprend sur janvier–septembre. `transform` attribue un score aux observations suivantes.
3. En octobre, on compare les algorithmes et deux manières de pondérer les classes. La pondération équilibrée donne autant de poids total aux cas saturés qu'aux autres pendant l'apprentissage.
4. [evaluation.py](../src/parksense/evaluation.py) recherche le meilleur F1 sur octobre. En novembre, le modèle et son seuil restent fixes.

Le **seuil métier** définit la réponse réelle (occupation supérieure à 90 %). Le **seuil de décision** transforme un score en alerte. Avec un score fictif de 0,42 et un seuil choisi de 0,35, le modèle alerte. Ce score ne signifie pas que 42 % des places sont occupées.

## 5. Comment juger une alerte ?

Supposons que le modèle émette dix alertes, dont six justifiées. Deux autres saturations passent inaperçues.

| Mesure | Calcul | Interprétation |
|---|---|---|
| Précision | 6 / 10 = 60 % | Sur dix alertes, six sont utiles. |
| Rappel | 6 / 8 = 75 % | Sur huit saturations réelles, six sont détectées. |
| F1 | 12 / (12 + 4 + 2) ≈ 66,7 % | Résume le compromis entre précision et rappel. |
| AUC ROC | Comparaison des scores de cas positifs et négatifs | Mesure la capacité de classement avant le choix d'un seuil. |

Le repère appelé **persistance** prédit que la zone conservera son état. À 10 h, notre zone est occupée à 80 %. La persistance ne donne donc pas d'alerte et manque la saturation de 10 h 30.

## 6. Où vont les autres données ?

- [archive_day.py](../src/parksense/jobs/archive_day.py) reconstruit les observations individuelles de décembre pour le rejeu.
- [archive_stream.py](../src/parksense/jobs/archive_stream.py) traite les fichiers par micro-lots. [L'exemple de 10 h 20](AUDIT_BATCH_STREAM.md) explique comment le watermark limite la durée de conservation des clés.
- [archive_drift.py](../scripts/archive_drift.py) compare 2019 à 2020 sur les mêmes places.
- [compare_models.py](../src/parksense/jobs/compare_models.py) conserve le premier essai à seuil standard. Le protocole avec sélection du seuil et test final est dans `train_archive.py`.
- [test_archive_training.py](../tests/test_archive_training.py) contient de petits exemples pour vérifier les calculs à la main.
