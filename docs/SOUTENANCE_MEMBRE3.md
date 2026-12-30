# Présenter la partie 3 en cinq minutes

Orchestration, tableaux de bord et gouvernance. Le texte entre guillemets se dit, le reste indique quoi faire.
Le fonctionnement détaillé est dans [ORCHESTRATION_GOUVERNANCE.md](ORCHESTRATION_GOUVERNANCE.md).

## Avant de passer

**La veille** : lancer le projet et le laisser tourner (les graphiques ne montrent que les heures observées), vérifier que `parksense_quotidien` est vert dans Airflow, puis faire des captures de chaque
écran ci-dessous. Elles servent de secours si Docker ou le PC ralentit.

**Une heure avant** : brancher le PC, désactiver la mise en veille, ouvrir Docker Desktop, puis relancer
`parksense_quotidien` dans Airflow pour actualiser les graphiques.

**Ouvrir d'avance**, dans cet ordre :

1. [Airflow](http://localhost:18080/dags/parksense_quotidien/graph), compte `admin`
2. [Superset](http://localhost:18088/superset/dashboard/parksense/), compte `analyste`
3. [Grafana, exploitation](http://localhost:13000/d/parksense-exploitation), compte `admin`
4. Un terminal dans le dossier du projet

Les mots de passe sont dans `.env`. Se connecter avant : ce fichier ne doit pas apparaître à l'écran.

## 0 à 1 minute · Le problème

« Mes collègues ont construit les données et le modèle. Mais une chaîne lancée à la main ne sert à rien à une ville :
il faut qu'elle tourne seule chaque nuit, que ses résultats soient lisibles, et que ses données soient gouvernées. C'est ma partie : orchestrer, montrer, gouverner. »

## 1 à 2 minutes · Une nuit de ParkSense

Afficher le graphe **Airflow**.

« Chaque nuit à 2 heures, Airflow enchaîne onze tâches : charger, contrôler la qualité, calculer Silver puis Gold,
publier les tableaux de bord, réentraîner le modèle et refaire les prévisions. »

| Montrer | Dire |
|---|---|
| `qualite_et_silver_capteurs` | « Si Great Expectations refuse un lot, la chaîne s'arrête : une donnée fausse n'atteint pas les tableaux de bord. » |
| La séparation après `gold_indicateurs` | « Si l'entraînement échoue, les indicateurs sont quand même publiés. » |
| `promotion` | « Le nouveau modèle et l'ancien passent le même test. Le nouveau ne remplace l'ancien que s'il est strictement meilleur. À égalité, l'ancien reste. » |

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

**À dire** : « Tout est réel. L'occupation vient des capteurs de Melbourne, lus chaque minute. Le modèle a appris sur
17 millions d'exemples réels de 2019. »

## 3 à 4 minutes · Gouverner les données

« ParkSense sait si une place est occupée, jamais par qui : ni plaque, ni conducteur. La meilleure protection est de ne pas
collecter. C'est la minimisation demandée par le RGPD et la loi marocaine 09-08. »

| Règle | Phrase |
|---|---|
| Accès par rôle | « L'analyste ne voit que des agrégats, l'ingénieur voit aussi le détail des rejets, l'administrateur voit tout. » |
| Conservation | « Bronze garde 30 jours, Silver 12 mois, Gold est conservé sans limite car il est agrégé. » |
| Catalogue | « OpenMetadata indique pour chaque table son propriétaire et son origine. » Montrer une capture. |

## 4 à 5 minutes · La preuve en direct

Toujours connecté en `analyste`, ouvrir le
[tableau de la qualité](http://localhost:18088/superset/dashboard/parksense-qualite/). Superset répond que l'accès est refusé.
« Et ce n'est pas qu'un écran caché : la base PostgreSQL refuse aussi la requête. »

**Conclusion** : « ParkSense tourne seul, se surveille, et n'utilise que des données réelles. »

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

**Où est le RGPD, sans donnée personnelle ?**
Dans ce choix lui-même : on ne collecte que l'état des places. Restent la conservation limitée et l'accès par rôle.

**Quelles sont les limites ?**
- Le score du modèle est mesuré sur 2019. Les zones ont changé depuis : il ne garantit pas les prévisions du jour.
- Si la ville gèle son flux plus de 7 jours, aucun taux n'est publié.
- L'historique des tableaux de bord commence au premier lancement.
- Les alertes s'affichent dans Grafana mais n'envoient pas de message.
- Avec 16 Go de RAM, OpenMetadata se lance à part.

## Si quelque chose ne marche pas

| Problème | Réaction |
|---|---|
| Une page ne s'ouvre pas | Montrer la capture et continuer, sans dépanner devant le jury. |
| Superset est vide | Le DAG n'est pas terminé : montrer Airflow, puis la capture. |
| Grafana affiche « No data » pour le scoring en continu | « Ce service du Membre 2 se lance à part, il n'est pas démarré ici. » |
| Il reste peu de temps | Garder Airflow, Superset et l'accès par rôle. Passer Grafana. |
