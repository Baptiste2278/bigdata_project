# Pipeline Big Data OpenFlights

## Auteurs
LE MAÎTRE Baptiste ; CHALAUD Jean-Christophe (Gr05)

## Prérequis
Onyxia : service vscode-pyspark (limites CPU 2000m, mémoire 2000Mi ; réservations 50m / 64Mi
à cause du quota du namespace), rôle Kubernetes admin, profil S3 "default" configuré.
Aucun autre service : Spark tourne en local[*] dans le service, DuckDB est dans l'image.

## Dataset
OpenFlights (airports.dat, airlines.dat, routes.dat), commit 1db9191 :
https://github.com/jpatokal/openflights/tree/1db9191f2cd626088b5846eef15cb22961e42ac8/data
Licence ODbL 1.0. Téléchargé le 22/11/2026. Taille : 3 901 269 octets. SHA-256 dans bronze/openflights/checksums.sha256.
-rw-r--r-- 1 onyxia users  396896 Nov 22 09:55 airlines.dat
-rw-r--r-- 1 onyxia users 1127225 Nov 22 09:55 airports.dat
-rw-r--r-- 1 onyxia users 2377148 Nov 22 09:55 routes.dat
3901269
39be1a432e8b04ebc12860c29281c974a9cb52169c82b2456a835d66ab1548a1  airlines.dat
9387cdb38df5bd664da823f8ccb69fdd9b33a1888f5b7cca09c34a3cd9ff59f9  airports.dat
bd373706238134f619c624c606dccc74c05c2582a977c489c81de501735f2390  routes.dat

## Problématique
(les 3 phrases de la section 1)

## Chemins S3
Brut : s3://user-<id>/bronze/openflights/
Silver : s3://user-<id>/lakehouse/silver/ (tables Iceberg, catalogue hadoop "of")
Gold : s3://user-<id>/lakehouse/gold/ (tables Iceberg) et s3://user-<id>/export/gold/ (Parquet)

## Reproduction
1. git clone https://github.com/Baptiste2278/bigdata_project && cd bigdata_project && uv sync
2. source src/env.sh
3. bash src/run_all.sh   (ou étape par étape : voir les commentaires du script)
Reprise : chaque étape est idempotente ; en cas d'ExpiredToken, renouveler le profil S3 puis relancer l'étape.
