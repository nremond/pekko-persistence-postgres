package org.apache.pekko.persistence.postgres.journal

import com.typesafe.config.Config
import org.apache.pekko.persistence.DeleteMessagesFailure
import org.apache.pekko.persistence.JournalProtocol.{DeleteMessagesTo, RecoverySuccess, ReplayMessages}
import org.apache.pekko.persistence.journal.JournalSpec
import org.apache.pekko.persistence.postgres.config.ConfigKeys
import org.apache.pekko.persistence.postgres.journal.dao.BaseByteArrayJournalDao
import org.apache.pekko.testkit.TestProbe
import org.scalatest.{Canceled, Outcome, TestSuite}

/** The TCK's deletion tests on the configuration of a suite.
  *
  * The journal deletes events only with `postgres-journal.use-journal-metadata` on (see
  * [[BaseByteArrayJournalDao.delete]]). Without it, a delete fails by design, so the TCK tests that delete events are
  * canceled, with the reason, and replaced by tests checking the delete is refused and leaves every event in place.
  *
  * @param useJournalMetadata
  *   whether the suite's configuration has `postgres-journal.use-journal-metadata` on
  */
trait JournalDeletionTestCases(useJournalMetadata: Boolean) extends TestSuite {
  this: JournalSpec =>

  import JournalDeletionTestCases.*

  override def withFixture(test: NoArgTest): Outcome =
    if (!useJournalMetadata && TckDeletionTests.contains(test.name))
      Canceled(BaseByteArrayJournalDao.DeleteNeedsJournalMetadata)
    else super.withFixture(test)

  if (!useJournalMetadata) {
    "A journal without use-journal-metadata" must {
      "cancel TCK deletion tests that exist" in {
        // A renamed TCK test would run, and fail, instead of being canceled: this fails first, naming it
        (TckDeletionTests -- testNames) shouldBe empty
      }

      "refuse to delete events, and keep them all" in {
        val probe = TestProbe()
        List(3L, Long.MaxValue).foreach { toSequenceNr =>
          journal ! DeleteMessagesTo(pid, toSequenceNr, probe.ref)
          val failure = probe.expectMsgType[DeleteMessagesFailure]
          failure.toSequenceNr shouldBe toSequenceNr
          failure.cause shouldBe an[UnsupportedOperationException]
          failure.cause.getMessage shouldBe BaseByteArrayJournalDao.DeleteNeedsJournalMetadata
        }

        journal ! ReplayMessages(1, Long.MaxValue, Long.MaxValue, pid, probe.ref)
        (1 to 5).foreach(snr => probe.expectMsg(replayedMessage(snr)))
        probe.expectMsg(RecoverySuccess(highestSequenceNr = 5L))
      }
    }
  }
}

object JournalDeletionTestCases {

  /** The tests of the TCK (pekko-persistence-tck 1.7.1) that delete events. */
  val TckDeletionTests: Set[String] = Set(
    "A journal must not replay permanently deleted messages (range deletion)",
    "A journal must not reset highestSequenceNr after message deletion",
    "A journal must not reset highestSequenceNr after journal cleanup"
  )

  /** Whether `postgres-journal.use-journal-metadata` is on in a suite's configuration. */
  def useJournalMetadata(config: Config): Boolean =
    config.getBoolean(s"postgres-journal.${ConfigKeys.useJournalMetadata}")
}
