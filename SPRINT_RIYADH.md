# Sprint Riyadh

Membre 2 · Analytics et ML · Branche `feature/gold-occupation`

Objectif — prédire à 30 minutes une occupation strictement supérieure à 90 % pour les zones comptant au moins cinq places actives.

## 1. Cube Gold

- [x] Calculer le taux horaire par rue et zone sur les relevés actifs, séparément par source (`0ab133c`).
- [x] Ajouter les niveaux jour et mois en heure de Melbourne (`0097ce1`).

## 2. Variables et modèles

- [x] Partager le calcul des variables et joindre la cible à exactement +30 minutes (`4ade6ff`).
- [x] Séparer entraînement et test chronologiquement sans fuite de cible (`abcb66b`).
- [x] Comparer régression logistique, Random Forest, GBT et persistance en AUC ROC, précision, rappel et F1 (`abcb66b`).
- [x] Vérifier les six niveaux Gold et les modèles sur une journée simulée en Delta (`2846006`). Les quatre tests unitaires passent sur Spark 3.5.5. Le F1 des trois modèles vaut zéro sur cet essai.

## 3. Validation avant déploiement

- [x] Vérifier la disponibilité du CSV historique officiel de 2019 et inspecter les identifiants sur un échantillon.
- [x] Définir des segments historiques indépendants du référentiel actuel. En 2019, 4 973 places sur 5 013 possèdent un segment renseigné et stable.
- [x] Reconstruire les relevés réels et vérifier le cube et les cibles sur le 2 décembre 2019.
- [x] Préparer douze fichiers de décomptes à cinq minutes à partir des 42 672 743 événements réels de 2019.
- [x] Publier les quatre partitions Silver et le cube Gold des archives sans modifier les tables de Membre 1.
- [x] Vérifier les six niveaux Gold sur 365 jours et les 92 016 décomptes du 2 décembre avant transport Kafka.
- [x] Tester les trois modèles sur le schéma réel avec entraînement le 2 septembre et validation le 7 octobre (forêt de 3 arbres, GBT de 2 itérations). Essai technique uniquement.
- [x] Commenter les scripts, les jobs et les tests de Membre 2. [Guide de lecture](docs/COMPRENDRE_MEMBRE2.md).
- [x] Entraîner les modèles sur janvier–septembre 2019 avec 17 276 363 exemples représentés par leurs fréquences.

- [x] Mesurer la fréquence de saturation sur sept jours simulés au pas de 30 minutes. Découpage initial 80/20, 856 sur 53 872 en entraînement (1,589 %) et 219 sur 13 516 en test (1,620 %).
- [x] Séparer entraînement, validation et test en protégeant les frontières temporelles et réserver décembre au rejeu.
- [x] Choisir le seuil sur octobre et comparer six variantes avec ou sans rééquilibrage.
- [x] Recharger le GBT équilibré et le comparer à la persistance sur novembre. [Résultats](docs/ARCHIVES.md#entraînement-et-test-final).
- [x] Importer les expériences dans MLflow et vérifier les 1 848 scores du modèle rechargé (`711a3a0`).

## 4. Scoring en continu

- [x] [Auditer les stratégies batch et streaming](docs/AUDIT_BATCH_STREAM.md) et vérifier le calendrier de 2019 à cinq minutes.
- [x] Tester le watermark, les doublons entre lots et la reprise du rejeu sur fichiers avec Spark et Delta.
- [x] Comparer les six variables sur les 68 990 couples segment–instant éligibles du 2 décembre.
- [x] Rejouer 92 016 messages réels dans Kafka à vitesse réglable (`84b0a1e`).
- [x] Lire Kafka avec un checkpoint dédié, filtrer les relevés incomplets et dédupliquer (`6ba87c7`).
- [x] Réutiliser les variables et le seuil validé pour publier les prévisions Gold.
- [x] Vérifier après arrêt brutal les 68 990 prédictions uniques dont 4 693 alertes.
- [x] Suivre le retard et les rejets dans Grafana et Streamlit. Conserver dix minutes pour le rejeu ordonné (`dbd317e`, `3850c20`).
- [x] Documenter [la démo et le contrat Gold pour le Membre 3](docs/SCORING.md).

## 5. Archives Melbourne et dérive

- [x] Vérifier les archives 2019 et janvier–mai 2020 et normaliser les événements en Parquet (42 672 743 et 14 165 825 lignes).
- [x] Filtrer les chevauchements et les mois insuffisamment couverts, contrôler la stabilité géographique.
- [x] Réserver décembre 2019 au rejeu en conservant les dates historiques. Vitesse configurable avec `--speed`.
- [x] Comparer les mêmes mois sur 1 299 emplacements communs. Voir [les résultats](docs/ARCHIVES.md).
- [x] Mesurer le GBT figé sur 8 172 576 exemples de 2020 et comparer son F1 à la persistance chaque mois.
- [x] Préparer une [démonstration Streamlit et des graphiques Matplotlib](docs/SOUTENANCE.md).

## Livraison

Pour chaque étape, vérifier le résultat, cocher la tâche et créer un commit local ciblé. Aucun push sans demande explicite. Les commandes de test figurent dans [le guide Analytics](docs/ANALYTICS.md).
