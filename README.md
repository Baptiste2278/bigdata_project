# Pipeline Big Data OpenFlights

## Auteurs

LE MAÎTRE Baptiste ; CHALAUD Jean-Christophe (Gr05)

## Prérequis

- Onyxia, service `vscode-pyspark` (Spark 4.1, DuckDB, AWS CLI, kubectl, uv inclus), rôle Kubernetes admin.
- Limite mémoire du service relevée à 3584Mi, car Spark et VS Code partagent le conteneur :

  ```bash
  kubectl patch statefulset <nom-du-service> --type=strategic -p '{"spec":{"template":{"spec":{"containers":[{"name":"vscode-pyspark","resources":{"limits":{"memory":"3584Mi"}}}]}}}}'
  ```

- Profil S3 `default` : script « Connexion au stockage » d'Onyxia collé dans le terminal.
- Aucun autre service : Spark tourne en `local[2]` dans le service ; catalogue Iceberg de type `hadoop` (fichiers dans le bucket).

## Dataset

OpenFlights : `airports.dat`, `airlines.dat`, `routes.dat`, figés au commit `1db9191`
(https://github.com/jpatokal/openflights/tree/1db9191f2cd626088b5846eef15cb22961e42ac8/data).

Licence ODbL 1.0. Téléchargé le 22/11/2026. Taille : 3 901 269 octets (routes 2 377 148, airports 1 127 225, airlines 396 896).

SHA-256 : routes `bd373706…f2390`, airports `9387cdb3…ff59f9`, airlines `39be1a43…48a1` (complets dans `bronze/openflights/checksums.sha256`).

## Problématique

Quels aéroports sont les nœuds les plus connectés du réseau aérien mondial, mesurés par leur nombre de destinations directes distinctes ?

Depuis Paris (CDG + ORY), combien de pays sont accessibles en vol direct, et quelle part des pays du dataset cela représente-t-il ?

Résultat : Francfort (239) puis CDG (237) ; 109 pays sur 237 (46,0 %), vérifiés indépendamment sur le brut avec awk et DuckDB.

## Chemins S3 (`user-<id>` = namespace Onyxia)

- Brut : `s3://user-<id>/bronze/openflights/`
- Silver : `s3://user-<id>/lakehouse/silver/{airports,airlines,routes,dq_report}/` (Iceberg, catalogue `of`)
- Gold : `s3://user-<id>/lakehouse/gold/{airport_connectivity,paris_reachability,country_reachability}/` (Iceberg)
- Gold exporté : `s3://user-<id>/export/gold/<table>/` (Parquet)

## Reproduction

```bash
git clone https://github.com/Baptiste2278/bigdata_project && cd bigdata_project
deactivate 2>/dev/null   # Spark utilise le Python du système, pas .venv
bash src/run_all.sh      # ingestion (Job K8s) -> silver -> gold -> vérification, environ 4 min
```

Étape par étape : sections commentées de `src/run_all.sh`.

Reprise : chaque étape est rejouable seule (Job supprimé puis recréé, `createOrReplace`, `CREATE OR REPLACE TABLE`).

`ExpiredToken` ou 403 : recoller le script S3 d'Onyxia, puis relancer l'étape. `Killed` (code 137) : mémoire du service insuffisante, voir Prérequis.
