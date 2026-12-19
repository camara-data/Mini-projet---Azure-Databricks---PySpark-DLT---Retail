Mini-projet Databricks – Préparation des données d’un commerce
1. Présentation du projet
Ce mini-projet consiste à mieux organiser les données d’une activité commerciale dans Databricks.

Les informations sont réparties dans six tables : les clients, les magasins, les produits, les ventes, les lignes de vente et les stocks. Avant de pouvoir les utiliser facilement pour faire des analyses, ces données doivent être vérifiées, nettoyées et mises dans un format cohérent.

L’objectif général est de préparer ces informations pour qu’elles soient plus fiables et plus faciles à exploiter par la suite.

2. Objectifs du projet
L’objectif de ce mini-projet est de mettre en place un traitement qui permet de :

Centraliser les données commerciales dans un environnement Databricks.
Nettoyer et organiser les informations provenant des différentes tables.
Détecter les données manquantes ou incorrectes.
Vérifier la qualité des données avant leur utilisation.
Automatiser la préparation des données pour éviter les traitements manuels répétitifs.
Mettre à disposition des données fiables pour les futures analyses et les rapports.
3. Comment fonctionne le projet ?
Le projet suit trois grandes étapes, appelées Bronze, Silver et Gold. On peut les comprendre comme trois niveaux de préparation des données.

Bronze – Les données reçues
C’est le point de départ. Cette couche contient les données récupérées depuis les sources, en gardant autant que possible leur forme d’origine.

On y retrouve les informations concernant les clients, les magasins, les produits, les ventes et les stocks.

Silver – Les données nettoyées
C’est la partie principale de ce mini-projet.

À cette étape, Databricks prépare les informations :

enlève les espaces inutiles dans les textes ;
uniformise certaines valeurs, par exemple les noms ou les statuts ;
vérifie que les dates, les nombres et les prix sont dans le bon format ;
repère les informations manquantes ou incohérentes ;
ajoute des informations permettant de savoir d’où viennent les données et quand elles ont été traitées.
À la fin, les données sont rangées dans les tables Silver, dans dev_silver.retail.

Gold – Les données prêtes pour les analyses
La couche Gold servira ensuite à organiser les données pour les rapports et les analyses : par exemple, suivre les ventes, comparer les magasins ou analyser les stocks.

Cette partie est présentée dans l’architecture générale, mais le travail décrit dans ce mini-projet porte principalement sur la préparation Bronze vers Silver.

4. Les outils utilisés
Databricks : l’environnement utilisé pour préparer les données.
Lakeflow Spark Declarative Pipelines : l’outil Databricks qui organise et exécute les traitements.
Python / PySpark : utilisés pour nettoyer et transformer les données.
Delta Lake : le format de stockage des tables utilisées dans le projet.
Unity Catalog : permet d’organiser et de retrouver les tables dans Databricks.
5. Résultats obtenus
À l'issue de ce mini-projet, une première chaîne de préparation des données Retail est mise en place entre Bronze et Silver.

Elle permet notamment de :

préparer les tables commerciales dans Databricks ;
uniformiser les textes et les formats des données ;
appliquer des contrôles pour repérer les informations incorrectes ;
conserver des informations techniques pour suivre l’origine et la date de traitement des données ;
organiser les traitements selon les besoins de chaque table ;
disposer d’une base de données mieux structurée pour les prochaines étapes du projet.
Les tables Silver constituent ainsi une base plus propre et plus fiable pour préparer les futures analyses et les rapports de suivi de l’activité commerciale.

6. En résumé
Ce mini-projet permet de passer de données commerciales brutes à des données mieux organisées et vérifiées.

Il couvre six sujets importants : les clients, les magasins, les produits, les ventes, les détails des ventes et les stocks. Databricks automatise leur préparation, applique des contrôles et met les résultats à disposition dans la couche Silver.

Le but final est simple : disposer de données plus propres et plus fiables pour faciliter les analyses et les décisions liées à l’activité commerciale.

Auteur
Mamadou Mouctar CAMARA
