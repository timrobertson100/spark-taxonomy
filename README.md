# spark-taxonomy

This is experimental, largely coded by Claude. Proceed with that understanding.

Matches the verbatim classification of every record in an Iceberg table against a
[matching-ws](https://github.com/gbif/matching-ws) name matching service (here the Catalogue of Life
xcol index), running as a sidecar container next to every Spark executor. Spark handles only the
parallelism, retries and Iceberg I/O; the sidecar does the matching.

This approach removes HBase and the reliance on the centralised lookup service.

```
<source table> (v_kingdom, v_phylum, v_class, v_order, v_family, v_genus, v_scientificname, ...)
  → trim, blank → null, drop rows with no values at all
  → distinct classifications, keyed by a SHA-256 of their values (classificationKey)
  → left-anti-join classifications already matched with this --matcher-version   (incremental reruns)
  → repartition(--partitions)
  → per row: GET http://localhost:8080/v2/species/match?kingdom=...&scientificName=...   (the executor's sidecar)
  → append to Iceberg table (Parquet), partitioned by matcherVersion
```

The output has one row per distinct verbatim classification, not per occurrence. Join back to the source on
the verbatim columns, or compute the same `classificationKey` there.

## Build

```bash
mvn package
```

## Run

The job runs on Kubernetes as a Stackable `SparkApplication` defined in `manifest.yaml`. `run.sh` builds the
jar, copies it to HDFS and (re)applies the manifest:

```bash
./run.sh
```

Job arguments go in the manifest's `args` list. For a trial run, add for example `--limit 100000`.

### The matching sidecar

The executor's `podOverrides` add a `matching-ws` container to every executor pod, so each executor has its
own matcher at `localhost:8080`, with no shared service to scale or overload. Locally the equivalent is:

```bash
docker run -p 8080:8080 docker.gbif.org/matching-ws:xcol-amd64-latest
```

- **Registry:** the cluster pulls the image through the mirror, `docker-mirror.gbif.org/matching-ws:<tag>`
  (the same image and tag as on `docker.gbif.org`).
- **Image architecture:** use an `amd64` tag on x86 nodes. The `xcol-arm64-*` images only run on ARM nodes.
- **Pin the tag:** the manifests use a dated tag (`xcol-amd64-316691-20261127-180316`, COL26.10 XR) and
  `--matcher-version xcol-316691-20261127`. When you move to a newer index, change both. Reruns with the
  same label only match classifications not done yet; a new label matches everything again into a new
  partition.
- **Start-up:** the first task on each executor waits (up to `--service-timeout-minutes`) until
  `/v2/species/match/metadata` answers. The index opens in about 10 s; the 4 GB image pull on a fresh
  node takes longer.
- **Sizing:** the sidecar is the bottleneck, not Spark. On test, an 8-core sidecar was saturated
  (~860 lookups/s) by 8 tasks while Spark used ~0.6 cores. Each task makes one request at a time, so
  `spark.executor.cores` is the number of concurrent lookups: set it to about the sidecar's cores, keep
  Spark's real CPU (`spark.kubernetes.executor.request/limit.cores`, `executor.config.resources.cpu`) small,
  and give the cores to the sidecar. The sidecar runs with `-Xmx4g` and memory-maps a ~1.9 GB index; 8Gi
  is enough. The executor memory limit (`executor.config.resources`) covers the whole pod: the Spark
  executor (heap + overhead) plus the sidecar's 8Gi.
- **Request logging:** matching-ws logs every request at INFO. The manifests turn this off with
  `EXTRA_RUN_ARGS=--logging.level.life.catalogue.matching.controller.MatchController=WARN`, which the
  image appends to its java command. A `LOGGING_LEVEL_...` environment variable does not work for this
  logger.
- **Failures:** connection errors and 5xx/429 responses are retried (`--request-retries`), then the task
  fails, so nothing partial is committed. Executor pods are not restarted, so if a sidecar dies, its
  executor's tasks fail and Spark retries them elsewhere (`spark.task.maxFailures=4`). A 4xx (or a 5xx
  that persists) for one name is stored in the `error` column, and the job carries on.

## Output table

| column | notes |
|---|---|
| classificationKey | SHA-256 of the verbatim values (`sha2(to_json(struct(v_*)), 256)`) |
| v_kingdom ... v_verbatimtaxonrank | the trimmed verbatim values sent: kingdom, phylum, class, order, superfamily, family, subfamily, tribe, subtribe, genus, subgenus, scientificName, scientificNameAuthorship, genericName, specificEpithet, infraspecificEpithet, taxonRank, verbatimTaxonRank |
| usageKey, scientificName, canonicalName, authorship, rank, status, code | the matched name usage; null when nothing matched |
| acceptedUsageKey, acceptedScientificName | set when the match is a synonym |
| synonym, matchType, confidence, issues, note | match diagnostics (`matchType` EXACT, FUZZY, HIGHERRANK, VARIANT, NONE, ...) |
| kingdom, kingdomKey ... species, speciesKey | the matched classification at the main ranks |
| classification | the full matched classification, `array<struct<key, name, rank>>` |
| error | why a lookup failed; null otherwise |
| matcherVersion, runTs | provenance |

## Arguments

| arg | default |
|---|---|
| `--source-table` | required |
| `--target-table` | required; created if missing |
| `--matcher-version` | required; label for the matcher/index, used for incremental reruns |
| `--column-prefix` | `v_`: source columns are `v_kingdom`, `v_scientificname`, ... (matched case-insensitively). A term with no column is sent as missing, with a warning |
| `--service-url` | `http://localhost:8080` |
| `--service-timeout-minutes` | 20 |
| `--request-retries` | 5 |
| `--partitions` | 200 |
| `--limit` | none |
