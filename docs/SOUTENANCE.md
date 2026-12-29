# Présenter ParkSense en cinq minutes

Depuis la racine du dépôt sur le PC de Riyadh, lancer `./dashboard/launch.ps1` dans PowerShell,
puis ouvrir [ParkSense](http://127.0.0.1:8501). L'application lit les résultats enregistrés.
Pendant la présentation, Docker, Kafka et l'accès Internet sont facultatifs.
Conserver le [PDF des quatre graphiques](graphiques/ParkSense.pdf) à portée de main.

Pour une nouvelle installation, utiliser un environnement Python dédié (testé avec Python 3.14).

```bash
python -m pip install -r dashboard/requirements.txt
python -m streamlit run dashboard/app.py --server.fileWatcherType=none --server.address=127.0.0.1 --theme.base=light
```

Le lancement désactive le rechargement automatique des fichiers pour éviter un chargement
partiel de Matplotlib. Après modification du code, arrêter Streamlit avec Ctrl+C puis le relancer.
Les boutons et les filtres restent interactifs.

## 0 à 1 minute · Le problème

« Un conducteur arrivera dans trente minutes. Une rue assez libre maintenant pourrait être pleine à son arrivée.
Nous cherchons donc à prévoir si plus de 90 % des places actives d'un segment seront occupées à ce moment-là. »

Ouvrir **Démo · 10 places**. Garder lundi, 10 h et huit places occupées. Le GBT donne 0,6070,
sous le seuil de 0,7951. Avancer le curseur du futur de 9 à 10. La décision initiale reste identique,
mais elle devient une saturation manquée. Revenir au présent et passer de 8 à 10. Le score devient
0,9047 et l'alerte se déclenche. Le scénario est fictif, les scores proviennent du modèle sauvegardé.

## 1 à 2 minutes · Passer d'une rue à la ville

« À la main, je compte huit places occupées sur dix et je divise. Sur la ville entière, je dois répéter
ce calcul par rue et par instant, gérer les doublons et éviter de confondre une mesure absente avec une
place libre. »

| Étape | Explication à donner |
|---|---|
| Archives | 42,7 millions d'événements en 2019. Un intervalle de stationnement peut couvrir plusieurs créneaux de cinq minutes. |
| DuckDB et Parquet | Développer les intervalles par jour et stocker les décomptes mensuels en colonnes. |
| Spark et Delta | Valider et publier les décomptes Silver. Spark distribue les calculs entre les cœurs disponibles dans Docker. |
| Cube Gold | Résumer les rues et zones par heure, jour et mois. Une heure complète inclurait le futur pour une prévision au début de l'heure. |
| MLlib | Apprendre à partir de six variables connues à l'instant de la prédiction, avec la réponse à +30 minutes. |

## 2 à 3 minutes · Apprendre et choisir

Afficher **Modèles et erreurs**. « Le taux actuel, le nombre de places actives, l'heure et le jour
décrivent la situation. L'heure et le jour prennent chacun deux coordonnées sur un cercle pour rapprocher
23 h de minuit et dimanche de lundi. Cela donne six nombres. »

La régression logistique combine les entrées avec des coefficients. Une forêt combine les avis
de nombreux arbres. Le GBT ajoute des arbres successifs qui corrigent les erreurs restantes.
Janvier à septembre servent à apprendre, octobre à choisir la variante et son seuil, novembre à tester.
Les 17 276 363 exemples d'apprentissage sont regroupés en 314 303 groupes pondérés. Le tirage
des arbres sur des groupes peut différer du tirage sur les lignes individuelles.

## 3 à 4 minutes · Défendre le résultat

Afficher **Vue d’ensemble**. « La persistance suppose que la situation restera inchangée.
En novembre, notre GBT détecte 6 103 saturations de plus, au prix de 11 343 fausses alertes supplémentaires.
Le rappel monte et la précision baisse. Le gain de F1 est de 0,39 point. »

Une alerte porte sur une zone à un instant. Plusieurs alertes peuvent concerner la même saturation.
Si le jury demande quel modèle déployer, expliquer que le coût des fausses alertes et celui des
saturations manquées déterminent si ce compromis est intéressant.

## 4 à 5 minutes · Les résultats tiennent-ils en 2020 ?

Ouvrir **Dérive en 2020** et choisir F1. Les deux courbes utilisent des populations différentes.
À gauche, on mesure l'occupation des 1 299 mêmes places sur les deux années. À droite, on mesure
la performance sur tous les couples segment–instant éligibles de chaque mois, du 1er au 25 inclus.
Les deux instants d'un exemple restent dans le même mois. Le seuil et le GBT sont figés.

| Mois | F1 du GBT | F1 de la persistance |
|---|---:|---:|
| Janvier | 60,45 % | 60,08 % |
| Février | 60,20 % | 59,79 % |
| Mars | 58,44 % | 58,23 % |
| Avril | 74,25 % | 75,17 % |
| Mai | 68,11 % | 68,71 % |

« Le F1 du modèle baisse jusqu'en mars, puis remonte. En avril et mai, une règle simple fait pourtant
mieux. Un changement des habitudes de stationnement ne signifie donc pas automatiquement une baisse
de performance. Nos observations seules ne permettent pas d'en attribuer la cause à la pandémie. »

**Démonstration Kafka.** Ouvrir « Flux Kafka » pour expliquer le [rejeu historique](SCORING.md).
Après interruption et reprise, les 68 990 scores Gold correspondent au batch.
Les 4 693 alertes sont des décisions du modèle. Pour évaluer leur justesse, il faut observer
le segment 30 minutes plus tard. Les dernières prévisions dépassent la fin de la journée.

## Recalculer les graphiques

Pour redessiner les quatre figures depuis les rapports inclus, exécuter `python dashboard/charts.py`.
Pour refaire les mesures elles-mêmes, utiliser DuckDB 2.0.1, les [archives préparées](ARCHIVES.md)
et le volume Docker qui contient le modèle `riyadh-01`. Depuis PowerShell, lancer

```powershell
python scripts/archive_drift.py
python scripts/archive_counts.py --year 2020
docker compose run --rm --no-deps -T -e SPARK_DRIVER_MEMORY=4g -e SPARK_CORES=4 batch python -m parksense.jobs.measure_drift
docker compose run --rm --no-deps -T batch cat /lake/silver/models_2019/riyadh-01/drift.json | Set-Content -Encoding ascii docs/drift_2020.json
python dashboard/charts.py
```
