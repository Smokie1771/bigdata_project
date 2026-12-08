# Ponctualité des TGV 2018-2025 : pipeline Big Data sur Onyxia

**Auteur** : RESHOTKIN Alexander (projet réalisé seul)

**Prérequis** : compte Onyxia (`onyxia.adm.adaltas.cloud`), service `vscode-pyspark` ou `jupyter-pyspark` lancé avec le
rôle Kubernetes **admin** (création de Jobs, ConfigMaps et Secrets), bucket personnel `user-<login>`, git.
Quota utilisé : environ 1,3 Gi de mémoire et 1 CPU libres pour les Jobs. Tout le reste (images, paquets) est téléchargé par les Jobs.

**Dataset**
| | Régularité mensuelle TGV par liaisons | Gares de voyageurs |
|---|---|---|
| URL | https://ressources.data.sncf.com/explore/dataset/regularite-mensuelle-tgv-aqst | https://ressources.data.sncf.com/explore/dataset/gares-de-voyageurs |
| Licence | ODbL (SNCF Voyageurs) | ODbL (SNCF) |
| Téléchargement | 2026-12-07 (export CSV, `ingest_date=2026-12-07`) | 2026-12-07 |
| Taille brute | 2 909 048 octets, 12 907 lignes × 26 colonnes | 264 749 octets, 2 792 lignes |

S'y ajoute `src/reference/station_aliases.csv` (1 093 octets, table d'alias écrite par l'équipe). **Total brut : 3 174 890 octets (3,0 Mo).**
Les SHA-256 sont dans `s3://user-a-reshotkin-ece/sncf-tgv/bronze/ingest_date=2026-12-07/_manifest.json`.

**Problématique** : quelles liaisons TGV ont la plus forte part de trains arrivés avec plus de 15 min de retard sur
2018-2025, et la ponctualité s'est-elle dégradée entre 2018-2019 et 2024-2025 ? Les taux sont pondérés par le nombre de
trains (et non moyennés mois par mois), la cause dominante et l'effet de la distance sont mesurés.

**Chemins S3** (bucket `user-a-reshotkin-ece`, préfixe `sncf-tgv/`)
| Couche | Chemin |
|---|---|
| Brut (bronze) | `sncf-tgv/bronze/ingest_date=YYYY-MM-DD/{regularite_mensuelle_tgv,gares_voyageurs,station_aliases}.csv`, `_manifest.json` |
| Silver (Iceberg) | `sncf-tgv/warehouse/silver/{regularite,gares,stations,quality_issues}` |
| Gold (Iceberg) | `sncf-tgv/warehouse/gold/{route_year,route_ranking,network_year,findings}` |
| Exports gold | `sncf-tgv/gold/exports/<table>_{csv,parquet}/` (dataset final : `route_ranking_csv`) |
| Vérification, mesures | `sncf-tgv/verification/report.json`, `sncf-tgv/benchmarks/results.json` |

**Reproduction** (terminal du service Onyxia)
```bash
git clone <URL de ce dépôt> && cd bigdata_project
bash src/run_pipeline.sh                      # ingest -> silver -> gold -> verify (~10 min), logs dans logs/
bash src/run_pipeline.sh bench                # optionnel : mesures du rapport (~20 min)
```
- Chaque étape est un Job Kubernetes (`k8s/10..50-*.yaml`). Le script crée les ConfigMaps (code et configuration) et le
  Secret `s3-credentials` (identifiants STS temporaires du service, jamais affichés ni versionnés), applique le Job,
  attend sa fin (succès, échec ou délai dépassé) et enregistre la trace dans `logs/<étape>.log`.
- **Reprise** : `bash src/run_pipeline.sh silver gold verify` relance à partir d'une étape. Le bronze est immuable et
  partitionné par date ; `INGEST_DATE=2026-12-07 bash src/run_pipeline.sh silver` retraite une ingestion existante.
  Les tables Iceberg sont recréées (`createOrReplace`), donc une relance est idempotente.
- **Identifiants expirés** (`ExpiredToken`, `InvalidAccessKeyId`, `403` ; STS valable 12 h) : copier le script de variables
  d'environnement de Onyxia (*Mon compte → Connexion au stockage*), l'exécuter dans le terminal (ou relancer le service,
  pas seulement le pod), puis relancer le script, qui régénère le Secret.
- **Vérification** : `sncf-verify-duckdb` sort en erreur si un contrôle échoue. Le résultat est dans `logs/verify.log`.
- Nettoyage : `kubectl delete job -l app=sncf-tgv; kubectl delete secret s3-credentials;`
  `kubectl delete configmap sncf-config sncf-ingest sncf-reference sncf-pipeline sncf-verify sncf-bench`.
