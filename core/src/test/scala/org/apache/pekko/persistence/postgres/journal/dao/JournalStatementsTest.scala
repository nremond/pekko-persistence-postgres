package org.apache.pekko.persistence.postgres.journal.dao

import com.typesafe.config.ConfigFactory
import org.apache.pekko.persistence.postgres.config.JournalConfig
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class JournalStatementsTest extends AnyFlatSpec with Matchers {

  private val defaults = new JournalConfig(ConfigFactory.empty())

  private def statements(cfg: JournalConfig = defaults): JournalStatements =
    new JournalStatements(cfg.journalTableConfiguration, cfg.journalMetadataTableConfiguration, false, false)

  private val columns = """"ordering", "persistence_id", "sequence_number", "message", "tags", "metadata""""

  "The journal statements" should "read the highest sequence number of a persistence id" in {
    statements().highestSequenceNrSql shouldBe
      """select max("sequence_number") from "journal" where "persistence_id" = ?"""
  }

  it should "read the highest sequence number from the journal metadata first, the journal otherwise, in one statement" in {
    statements().highestSequenceNrFromMetadataSql shouldBe
      """select coalesce((select "max_sequence_number" from "journal_metadata" where "persistence_id" = ? limit 1), """ +
      """(select max("sequence_number") from "journal" where "persistence_id" = ?))"""
  }

  it should "read the events of a persistence id, in sequence number order" in {
    statements().messagesSql shouldBe
      s"""select $columns from "journal" where "persistence_id" = ? """ +
      """and "sequence_number" >= ? and "sequence_number" <= ? order by "sequence_number" limit ?"""
  }

  it should "bound the ordering of the events with the min_ordering of the journal metadata, in the same statement" in {
    statements().messagesMinOrderingBoundedSql shouldBe
      s"""select $columns from "journal" where "persistence_id" = ? """ +
      """and "sequence_number" >= ? and "sequence_number" <= ? and "ordering" >= coalesce((select "min_ordering" """ +
      """from "journal_metadata" where "persistence_id" = ? limit 1), ?) order by "sequence_number" limit ?"""
  }

  it should "read only the sequence number, payload and metadata of the events a replay delivers" in {
    statements().replayedMessagesSql shouldBe
      """select "sequence_number", "message", "metadata" from "journal" where "persistence_id" = ? """ +
      """and "sequence_number" >= ? and "sequence_number" <= ? order by "sequence_number" limit ?"""
    statements().replayedMessagesMinOrderingBoundedSql shouldBe
      """select "sequence_number", "message", "metadata" from "journal" where "persistence_id" = ? """ +
      """and "sequence_number" >= ? and "sequence_number" <= ? and "ordering" >= coalesce((select "min_ordering" """ +
      """from "journal_metadata" where "persistence_id" = ? limit 1), ?) order by "sequence_number" limit ?"""
  }

  it should "delete the events of a persistence id up to a sequence number, the highest one included" in {
    statements().deleteSql shouldBe
      // the WHERE columns qualified as 0.9.x (Slick) wrote its hard delete: it keeps its pganalyze fingerprint
      """delete from "journal" where "journal"."persistence_id" = ? and "journal"."sequence_number" <= ?"""
  }

  it should "replace the payload and metadata of an event" in {
    statements().updateSql shouldBe
      """update "journal" set "message" = ?, "metadata" = ? where "journal"."persistence_id" = ? and """ +
      """"journal"."sequence_number" = ?"""
  }

  it should "use the configured schemas, tables and columns" in {
    val cfg = new JournalConfig(ConfigFactory.parseString("""
        |tables.journal {
        |  schemaName = "my_schema"
        |  tableName = "my_journal"
        |  columnNames.persistenceId = "pid"
        |  columnNames.sequenceNumber = "seq_nr"
        |  columnNames.ordering = "ord"
        |}
        |tables.journalMetadata {
        |  schemaName = "meta_schema"
        |  tableName = "my_metadata"
        |  columnNames.persistenceId = "meta_pid"
        |  columnNames.maxSequenceNumber = "max_seq"
        |  columnNames.minOrdering = "min_ord"
        |}
        |""".stripMargin))
    val s = statements(cfg)
    s.highestSequenceNrFromMetadataSql shouldBe
      """select coalesce((select "max_seq" from "meta_schema"."my_metadata" where "meta_pid" = ? limit 1), """ +
      """(select max("seq_nr") from "my_schema"."my_journal" where "pid" = ?))"""
    s.messagesSql shouldBe
      """select "ord", "pid", "seq_nr", "message", "tags", "metadata" from "my_schema"."my_journal" """ +
      """where "pid" = ? and "seq_nr" >= ? and "seq_nr" <= ? order by "seq_nr" limit ?"""
    s.messagesMinOrderingBoundedSql shouldBe
      """select "ord", "pid", "seq_nr", "message", "tags", "metadata" from "my_schema"."my_journal" """ +
      """where "pid" = ? and "seq_nr" >= ? and "seq_nr" <= ? and "ord" >= coalesce((select """ +
      """"min_ord" from "meta_schema"."my_metadata" where "meta_pid" = ? limit 1), ?) order by "seq_nr" limit ?"""
    s.replayedMessagesSql shouldBe
      """select "seq_nr", "message", "metadata" from "my_schema"."my_journal" """ +
      """where "pid" = ? and "seq_nr" >= ? and "seq_nr" <= ? order by "seq_nr" limit ?"""
    // With a schema, 0.9.x (Slick) qualified the WHERE columns of its deletes and updates with the schema too: same
    // fingerprint
    s.deleteSql shouldBe
      """delete from "my_schema"."my_journal" where "my_schema"."my_journal"."pid" = ? and """ +
      """"my_schema"."my_journal"."seq_nr" <= ?"""
    s.updateSql shouldBe
      """update "my_schema"."my_journal" set "message" = ?, "metadata" = ? where "my_schema"."my_journal"."pid" = ? """ +
      """and "my_schema"."my_journal"."seq_nr" = ?"""
  }
}
