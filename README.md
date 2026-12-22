# Mini-projet Databricks

## 1. Présentation du projet

Ce mini-projet consiste à mieux organiser et exploiter les données fictives d'un commerce à l'aide de Databricks.

L'objectif est de transformer les données provenant de plusieurs sources en informations fiables et faciles à comprendre pour suivre l'activité commerciale.

## 2. Contexte

L'entreprise reçoit des données provenant de plusieurs sources : la base de données PostgreSQL (catalogue de produits et stocks), le système Salesforce (clients et opportunités de vente) et les fichiers du stockage Azure Blob (transactions).

Ces informations sont stockées à différents endroits et dans plusieurs formats. Il devient donc difficile de les regrouper pour avoir une vision globale de l'activité.

Les équipes ont besoin d'informations fiables et rapides pour mieux suivre les ventes, les produits et la performance des magasins.

## 3. Problème rencontré

Les données sont dispersées dans plusieurs systèmes qui ne communiquent pas toujours entre eux.

Cela rend leur utilisation plus difficile et peut entraîner des erreurs ou des différences entre les informations.

De plus, les traitements manuels prennent du temps et compliquent le travail des équipes. Les utilisateurs ont également besoin de tableaux de bord simples pour consulter les résultats sans devoir manipuler directement les données.

## 4. Solution proposée

Pour répondre à ces besoins, nous avons mis en place une organisation des données avec Databricks.

Les données provenant de PostgreSQL, de Salesforce et des fichiers blob sont regroupées, préparées et organisées en trois étapes : Bronze, Silver et Gold.

Cette organisation permet de mieux contrôler les données et de les rendre plus faciles à utiliser.

Des tableaux de bord interactifs permettent ensuite de suivre les principaux indicateurs. Une interface basée sur l'intelligence artificielle (Genie) est également utilisée pour faciliter la recherche d'informations et les analyses.

## 5. Objectifs du projet

* Regrouper les données provenant de plusieurs sources.
* Nettoyer et vérifier les informations.
* Automatiser la préparation des données.
* Suivre les ventes, les produits et les magasins.
* Faciliter l'accès aux informations.
* Créer des tableaux de bord pour aider à la prise de décision.

## 6. Fonctionnement du projet

Le projet suit trois étapes :

* **Bronze** : récupération et stockage des données d'origine.
* **Silver** : nettoyage et préparation des données.
* **Gold** : organisation des données pour les analyses et les tableaux de bord.

Les traitements sont organisés et exécutés à l'aide de pipelines Databricks.

## 7. Tableaux de bord

Le tableau de bord « Retail - Analyse des ventes » comprend plusieurs vues :

* Vue d'ensemble : chiffre d'affaires total, nombre de transactions, panier moyen, remises totales et clients uniques.
* Suivi des ventes : évolution du chiffre d'affaires par jour, par catégorie de produit, par marque et top 10 des produits.
* Performance des magasins : comparaison des magasins selon leur chiffre d'affaires.
* Analyse des clients et des paiements : répartition par ville, par type de client, par canal de vente et par mode de paiement.

Des filtres (année, trimestre, catégorie de produit, magasin, canal de vente) permettent d'explorer les résultats facilement.

## 8. Technologies utilisées

* Microsoft Databricks
* Python / PySpark/Lakeflow pipeline/LakeFlow job
* ADLS Gen2
* PostgreSQL / SQL
* Salesforce
* Delta Lake
* Unity Catalog
* GitHub

## 9. Auteur

Mamadou Mouctar CAMARA
