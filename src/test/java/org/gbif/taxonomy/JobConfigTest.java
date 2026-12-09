package org.gbif.taxonomy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class JobConfigTest {

  private static final String[] REQUIRED = {
    "--source-table", "iceberg.test.occurrence",
    "--target-table", "iceberg.test.taxonomy_match",
    "--matcher-version", "xcol-20261207"
  };

  @Test
  void defaults() {
    JobConfig c = JobConfig.parse(REQUIRED);
    assertEquals("iceberg.test.occurrence", c.sourceTable);
    assertEquals("iceberg.test.taxonomy_match", c.targetTable);
    assertEquals("xcol-20261207", c.matcherVersion);
    assertEquals("v_", c.columnPrefix);
    assertEquals("http://localhost:8080", c.serviceUrl);
    assertEquals(200, c.partitions);
    assertEquals(-1, c.limit);
  }

  @Test
  void overrides() {
    JobConfig c =
        JobConfig.parse(
            new String[] {
              "--source-table", "s",
              "--target-table", "t",
              "--matcher-version", "m",
              "--service-url", "http://matcher:9000/",
              "--column-prefix", "",
              "--partitions", "10",
              "--limit", "500"
            });
    assertEquals("http://matcher:9000", c.serviceUrl);
    assertEquals("", c.columnPrefix);
    assertEquals(10, c.partitions);
    assertEquals(500, c.limit);
  }

  @Test
  void rejectsUnknownAndMissing() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            JobConfig.parse(
                new String[] {
                  "--source-table",
                  "s",
                  "--target-table",
                  "t",
                  "--matcher-version",
                  "m",
                  "--partitons",
                  "10"
                }));
    assertThrows(
        IllegalArgumentException.class,
        () -> JobConfig.parse(new String[] {"--source-table", "s", "--target-table", "t"}));
  }
}
