# Présenter la partie 3 en cinq minutes

Orchestration, tableaux de bord et gouvernance. Le texte entre guillemets se dit, le reste indique quoi faire.
Le fonctionnement détaillé est dans [ORCHESTRATION_GOUVERNANCE.md](ORCHESTRATION_GOUVERNANCE.md).

## Avant de passer

**La veille** : lancer le projet, vérifier que `parksense_quotidien` est vert dans Airflow, puis faire des captures de chaque
écran ci-dessous. Elles servent de secours si Docker ou le PC ralentit.

**Une heure avant** : brancher le PC, désactiver la mise en veille, ouvrir Docker Desktop, puis effacer une plaque (environ
4 minutes) pour avoir une ligne à montrer dans le registre. Attendre pour cela que le DAG soit au repos.

```powershell
# choisir une plaque dans la liste, puis la taper quand le job la demande
docker compose exec postgres psql -U postgres -d parking_ops -c "SELECT license_plate, count(*) FROM fines GROUP BY 1 ORDER BY 2 DESC LIMIT 3"
docker compose run --rm effacement --reference DEMANDE-001
```

**Ouvrir d'avance**, dans cet ordre :

1. [Airflow](http://localhost:18080/dags/parksense_quotidien/graph), compte `admin`
2. [Superset](http://localhost:18088/superset/dashboard/parksense/), compte `analyste`
3. [Grafana, exploitation](http://localhost:13000/d/parksense-exploitation), compte `admin`
4. Un terminal dans le dossier du projet

Les mots de passe sont dans `.env`. Se connecter avant : ce fichier ne doit pas apparaître à l'écran.

## 0 à 1 minute · Le problème

« Mes collègues ont construit les données et le modèle. Mais une chaîne lancée à la main ne sert à rien à une ville :
il faut qu'elle tourne seule chaque nuit, que ses résultats soient lisibles, et qu'elle respecte la vie privée des
conducteurs. C'est ma partie : orchestrer, montrer, gouverner. »

## 1 à 2 minutes · Une nuit de ParkSense

Afficher le graphe **Airflow**.

« Chaque nuit à 2 heures, Airflow enchaîne treize tâches : charger, contrôler la qualité, calculer Silver puis Gold,
publier les tableaux de bord, réentraîner le modèle et refaire les prévisions. »

| Montrer | Dire |
|---|---|
| `qualite_et_silver_capteurs` | « Si Great Expectations refuse un lot, la chaîne s'arrête : une donnée fausse n'atteint pas les tableaux de bord. » |
| La séparation après `gold_indicateurs` | « Si l'entraînement échoue, les indicateurs sont quand même publiés. » |
| `promotion` | « Le nouveau modèle et l'ancien passent le même test. Le nouveau ne remplace l'ancien que s'il est strictement meilleur. Pendant nos essais, une version 2 à égalité a été refusée. » |

Si `rafraichir_referentiels` est rouge : « Cette tâche dépend d'Internet. Son échec est prévu : la chaîne continue avec les
référentiels de la veille. »

## 2 à 3 minutes · Lire la ville

Afficher **Superset**. Lire les chiffres présents à l'écran, ils changent à chaque passage.

1. **Les quatre chiffres du haut** : « Le taux d'occupation, les zones qui seront pleines dans 30 minutes, la part des séjours
   qui dépassent la durée autorisée et le score du modèle en production. »
2. **Occupation par heure et jour** : « Plus c'est foncé, plus c'est plein. On repère les heures où il faut guider les conducteurs. »
3. **Prévisions à 30 minutes** : « Voici les rues à éviter maintenant, classées par risque. »

Passer à **Grafana** : « Superset répond à la direction, Grafana à l'équipe technique : le débit de Kafka, le retard, la
fraîcheur des capteurs et les alertes. Si Kafka tombe, une alerte apparaît ici. »

**À dire soi-même, avant que le jury le demande** : « Le modèle a appris sur de vraies données de Melbourne, celles de 2019, et
son score est mesuré dessus. L'occupation affichée sur ces graphiques, elle, est simulée. »

## 3 à 4 minutes · Protéger les personnes

« Une plaque d'immatriculation est une donnée personnelle, au sens du RGPD et de la loi marocaine 09-08. »

| Protection | Phrase |
|---|---|
| Pseudonymisation | « Dès Silver, la plaque est remplacée par une empreinte salée. » |
| Accès par rôle | « L'analyste ne voit que des agrégats. L'ingénieur voit des plaques tronquées. Seul l'administrateur accède au reste. » |
| Conservation | « Bronze garde 30 jours, Silver 12 mois, Gold est conservé sans limite car il est agrégé. » |
| Catalogue | « OpenMetadata indique pour chaque table son propriétaire, son origine et ses colonnes personnelles. » Montrer une capture. |

**Preuve en direct.** Toujours connecté en `analyste`, ouvrir le
[tableau des contrôles](http://localhost:18088/superset/dashboard/parksense-controles/). Superset répond que l'accès est refusé.
« Et ce n'est pas qu'un écran caché : la base PostgreSQL refuse aussi la requête. »

## 4 à 5 minutes · Le droit à l'effacement

« Un conducteur demande qu'on efface ses données. Supprimer la ligne ne suffit pas : Delta Lake garde l'ancienne version
du fichier, donc la plaque est encore sur le disque. »

« Notre programme efface la plaque à la source, puis dans chaque couche, et détruit les anciens fichiers. Ensuite il relit le
disque et échoue s'il la retrouve. »

Dans le terminal, montrer la preuve de l'effacement fait avant l'oral :

```powershell
docker compose exec postgres psql -U postgres -d serving -c "SELECT * FROM restricted.erasure_log"
```

« Le registre garde la date, la référence et le nombre de lignes, mais ni la plaque ni son empreinte. Sinon, il recréerait
la donnée qu'on vient d'effacer. »

**Conclusion** : « ParkSense tourne seul, se surveille, et sait oublier. »

## Questions probables

**Pourquoi Airflow et pas une simple tâche planifiée ?**
Il connaît l'ordre des étapes, relance celles qui échouent, garde les journaux et montre où la chaîne s'est arrêtée.

**Pourquoi Superset et Grafana ?**
Superset analyse des données d'activité déjà calculées. Grafana suit des mesures techniques en continu et gère des alertes.

**Pourquoi les tableaux de bord lisent-ils PostgreSQL et pas Delta ?**
Les réponses sont rapides, et les droits par rôle s'appliquent directement dans la base.

**Le modèle progresse-t-il chaque nuit ?**
Pas forcément. Sans données nouvelles, le candidat égale l'ancien et n'est pas promu. C'est le comportement voulu.

**Pourquoi deux modèles dans MLflow ?**
Les deux apprennent sur les archives réelles de 2019. Celui du Membre 2, figé, sert au scoring en continu. Celui d'Airflow est
réentraîné chaque nuit pour les tableaux de bord. Les séparer évite que l'un remplace l'autre.

**Pseudonymiser, est-ce anonymiser ?**
Non. Avec le sel, on peut retrouver l'empreinte d'une plaque connue. La donnée reste donc personnelle, d'où la durée de
conservation limitée et le droit à l'effacement.

**L'effacement est-il immédiat partout ?**
Dans PostgreSQL et le lakehouse, oui, à la fin du programme. Dans Kafka, la suppression passe par la compaction : elle est
différée, au plus tard après 7 jours.

**Pourquoi la plaque se tape-t-elle au clavier et pas dans Airflow ?**
Airflow garderait la plaque dans sa base, et une ligne de commande la laisserait dans l'historique du terminal.

**Quelles sont les limites ?**
- Le modèle apprend sur 2019, mais l'occupation affichée est simulée : son score ne mesure pas les prévisions du jour.
- Les alertes s'affichent dans Grafana mais n'envoient pas de message.
- La partie 3 a été testée sur 14 jours au maximum, pas sur les 84 jours prévus.
- Avec 16 Go de RAM, OpenMetadata se lance à part.

## Si quelque chose ne marche pas

| Problème | Réaction |
|---|---|
| Une page ne s'ouvre pas | Montrer la capture et continuer, sans dépanner devant le jury. |
| Superset est vide | Le DAG n'est pas terminé : montrer Airflow, puis la capture. |
| Grafana affiche « No data » pour le scoring en continu | « Ce service du Membre 2 se lance à part, il n'est pas démarré ici. » |
| Il reste peu de temps | Garder Airflow, Superset et l'effacement. Passer Grafana et le catalogue. |
