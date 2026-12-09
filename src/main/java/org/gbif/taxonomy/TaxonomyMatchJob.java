package org.gbif.taxonomy;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.nullif;
import static org.apache.spark.sql.functions.sha2;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.to_json;
import static org.apache.spark.sql.functions.trim;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.storage.StorageLevel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads the verbatim classification (kingdom ... scientificName) from an Iceberg table, reduces it
 * to distinct classifications, skips those already matched with this matcher version, looks each
 * one up in the matching-ws sidecar running in every executor pod and appends the results to an
 * Iceberg table.
 *
 * <pre>
 * --source-table             iceberg table with the verbatim columns (required)
 * --target-table             iceberg table to append to; created if missing (required)
 * --matcher-version          label stored with each row, e.g. xcol-20261207 (required).
 *                            Reruns skip classifications already matched with this label.
 * --column-prefix            prefix of the verbatim columns in the source, default v_ (v_kingdom ...)
 * --service-url              default http://localhost:8080 (the executor's sidecar)
 * --service-timeout-minutes  how long a task waits for the sidecar to start, default 20
 * --request-retries          retries per lookup on connection errors and 5xx, default 5
 * --partitions               default 200
 * --limit                    match only N classifications (trial runs)
 * </pre>
 */
public final class TaxonomyMatchJob {
  private static final Logger LOG = LoggerFactory.getLogger(TaxonomyMatchJob.class);

  private TaxonomyMatchJob() {}

  public static void main(String[] args) throws Exception {
    JobConfig cfg = JobConfig.parse(args);
    LOG.info("Starting with {}", cfg);

    SparkSession spark = SparkSession.builder().appName("spark-taxonomy").getOrCreate();
    // With 18 aliased verbatim columns, the not-all-null filter (coalesce(...) IS NOT NULL) makes
    // the optimizer's constraint inference grow combinatorially: the driver spins in planning for
    // many minutes and no tasks start. Inferred constraints add nothing to this plan.
    spark.conf().set("spark.sql.constraintPropagation.enabled", "false");

    spark.sql(
        String.format(
            "CREATE TABLE IF NOT EXISTS %s (%s) USING iceberg PARTITIONED BY (matcherVersion)"
                + " TBLPROPERTIES ('write.format.default'='parquet')",
            cfg.targetTable, MatchResult.SCHEMA.toDDL()));

    Dataset<Row> source = spark.table(cfg.sourceTable);
    List<String> verbatimCols =
        VerbatimTerms.TERMS.stream().map(VerbatimTerms::targetColumn).collect(Collectors.toList());

    // Distinct verbatim classifications, with blank values treated as missing so " Aves" and
    // "Aves" or "" and null are one lookup. The key is a hash of all values (to_json leaves out
    // nulls, so the encoding is unambiguous).
    Dataset<Row> distinct =
        source
            .select(verbatimColumns(source, cfg.columnPrefix))
            .where(anyNotNull(verbatimCols))
            .distinct();
    Column[] keyed = new Column[verbatimCols.size() + 1];
    keyed[0] =
        sha2(to_json(struct(verbatimCols.stream().map(c -> col(c)).toArray(Column[]::new))), 256)
            .as("classificationKey");
    for (int i = 0; i < verbatimCols.size(); i++) {
      keyed[i + 1] = col(verbatimCols.get(i));
    }
    Dataset<Row> classifications = distinct.select(keyed);

    Dataset<Row> done =
        spark
            .table(cfg.targetTable)
            .where(col("matcherVersion").equalTo(cfg.matcherVersion))
            .select("classificationKey")
            .distinct();
    Dataset<Row> todo =
        classifications.join(
            done,
            classifications.col("classificationKey").equalTo(done.col("classificationKey")),
            "left_anti");
    if (cfg.limit > 0) {
      todo = todo.limit((int) Math.min(cfg.limit, Integer.MAX_VALUE));
    }

    // Persisted so the source is scanned once: for the count and for the lookups
    todo = todo.repartition(cfg.partitions).persist(StorageLevel.MEMORY_AND_DISK());
    long n = todo.count();
    LOG.info("{} distinct classifications to match with {}", n, cfg.matcherVersion);
    if (n == 0) {
      spark.stop();
      return;
    }

    Dataset<Row> results =
        todo.mapPartitions(
            (MapPartitionsFunction<Row, Row>) rows -> MatchRunner.runPartition(rows, cfg),
            Encoders.row(MatchResult.SCHEMA));
    results.writeTo(cfg.targetTable).append();
    LOG.info("Done: appended {} classifications to {}", n, cfg.targetTable);
    spark.stop();
  }

  /**
   * One trimmed string column per verbatim term, named as in the target table. A term with no
   * source column is null; the source is matched case-insensitively, as Spark resolves names.
   */
  static Column[] verbatimColumns(Dataset<Row> source, String prefix) {
    Map<String, String> byLower =
        Arrays.stream(source.columns())
            .collect(
                Collectors.toMap(
                    c -> c.toLowerCase(Locale.ROOT), Function.identity(), (a, b) -> a));
    List<Column> out = new ArrayList<>();
    List<String> missing = new ArrayList<>();
    for (String term : VerbatimTerms.TERMS) {
      String target = VerbatimTerms.targetColumn(term);
      String sourceName = byLower.get(VerbatimTerms.column(prefix, term).toLowerCase(Locale.ROOT));
      if (sourceName == null) {
        missing.add(VerbatimTerms.column(prefix, term));
        out.add(lit(null).cast(DataTypes.StringType).as(target));
      } else {
        Column c = trim(col("`" + sourceName + "`").cast(DataTypes.StringType));
        out.add(nullif(c, lit("")).as(target));
      }
    }
    if (missing.size() == VerbatimTerms.TERMS.size()) {
      throw new IllegalArgumentException(
          "No verbatim columns with prefix '" + prefix + "' in the source table");
    }
    if (!missing.isEmpty()) {
      LOG.warn("Source has no column for {}; they are sent as missing", missing);
    }
    return out.toArray(new Column[0]);
  }

  private static Column anyNotNull(List<String> cols) {
    return coalesce(cols.stream().map(c -> col(c)).toArray(Column[]::new)).isNotNull();
  }
}
