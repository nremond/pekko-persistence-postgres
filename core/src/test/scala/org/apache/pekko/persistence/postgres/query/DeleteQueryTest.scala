/*
 * Copyright (C) 2014 - 2019 Dennis Vriend <https://github.com/dnvriend>
 * Copyright (C) 2019 - 2020 Lightbend Inc. <https://www.lightbend.com>
 */

package org.apache.pekko.persistence.postgres.query

import com.typesafe.config.{ConfigValue, ConfigValueFactory}
import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.pattern.ask
import org.apache.pekko.persistence.postgres.journal.dao.BaseByteArrayJournalDao
import org.apache.pekko.persistence.postgres.util.Schema.{NestedPartitions, Partitioned, Plain, SchemaType}
import org.apache.pekko.persistence.query.{EventEnvelope, NoOffset}
import org.apache.pekko.stream.testkit.TestSubscriber

import scala.concurrent.duration.*

object DeleteQueryTest {

  // A live tag query started after a delete finds a gap where the deleted events were, which the journal sequence
  // actor skips after max-tries * query-delay (10 seconds by default): 1 second here
  val configOverrides: Map[String, ConfigValue] = Map(
    "postgres-read-journal.journal-sequence-retrieval.query-delay" -> ConfigValueFactory.fromAnyRef("100ms")
  )
}

/** The events the queries return around deletes: events 1 to 3 of `my-1`, tagged `number`, each one's payload its
  * sequence number.
  */
trait DeleteQueryChecks {
  this: QueryTestSpec =>

  import QueryTestSpec.EventEnvelopeProbeOps

  private val PersistenceId = "my-1"
  private val Tag = "number"
  // How long a live query is checked to return nothing more
  private val NoMoreEventsWithin = 500.millis

  /** Each query, with a check that it returns the events with the given sequence numbers, and nothing more. */
  val queries: List[(String, (ScalaPostgresReadJournalOperations, Seq[Long]) => Unit)] = List(
    "CurrentEventsByTag" -> ((ops, snrs) => ops.withCurrentEventsByTag()(Tag, NoOffset)(returnsCurrent(snrs))),
    "EventsByTag" -> ((ops, snrs) => ops.withEventsByTag()(Tag, NoOffset)(returnsLive(snrs))),
    "CurrentEventsByPersistenceId" -> ((ops, snrs) =>
      ops.withCurrentEventsByPersistenceId()(PersistenceId)(returnsCurrent(snrs))
    ),
    "EventsByPersistenceId" -> ((ops, snrs) => ops.withEventsByPersistenceId()(PersistenceId)(returnsLive(snrs)))
  )

  def persistThreeEvents(actor: ActorRef): Unit =
    (1 to 3).foreach(payload => (actor ? withTags(payload, Tag)).futureValue)

  private def returnsCurrent(snrs: Seq[Long])(tp: TestSubscriber.Probe[EventEnvelope]): Unit = {
    tp.request(Int.MaxValue)
    snrs.foreach(snr => tp.expectNextEventEnvelope(ExpectNextTimeout, PersistenceId, snr, snr.toInt))
    tp.expectComplete()
  }

  private def returnsLive(snrs: Seq[Long])(tp: TestSubscriber.Probe[EventEnvelope]): Unit = {
    tp.request(Int.MaxValue)
    snrs.foreach(snr => tp.expectNextEventEnvelope(ExpectNextTimeout, PersistenceId, snr, snr.toInt))
    tp.expectNoMessage(NoMoreEventsWithin)
    tp.cancel()
  }

  def withThreeEvents(f: (ActorRef, ScalaPostgresReadJournalOperations) => Unit)(implicit system: ActorSystem): Unit = {
    val journalOps = new ScalaPostgresReadJournalOperations(system)
    withTestActors(replyToMessages = true) { (actor1, _, _) =>
      persistThreeEvents(actor1)
      f(actor1, journalOps)
    }
  }
}

/** Deletes on a configuration with use-journal-metadata, which deleting events needs: the queries leave the deleted
  * events out.
  */
abstract class DeleteQueryTest(val schemaType: SchemaType)
    extends QueryTestSpec(schemaType.useJournalMetadataConfigName, DeleteQueryTest.configOverrides)
    with DeleteQueryChecks {

  queries.foreach { case (query, returns) =>
    it should s"not return deleted events when using $query" in withActorSystem { implicit system =>
      withThreeEvents { (actor1, journalOps) =>
        (actor1 ? DeleteCmd(2)).futureValue shouldBe "deleted-2"
        returns(journalOps, List(3L))

        (actor1 ? DeleteCmd(3)).futureValue shouldBe "deleted-3"
        returns(journalOps, Nil)
      }
    }
  }
}

class NestedPartitionsDeleteQueryTest extends DeleteQueryTest(NestedPartitions)

class PartitionedDeleteQueryTest extends DeleteQueryTest(Partitioned)

class PlainDeleteQueryTest extends DeleteQueryTest(Plain)

/** Deletes on a configuration without use-journal-metadata: they fail, and the queries keep returning every event. */
abstract class DeleteRefusedQueryTest(val schemaType: SchemaType)
    extends QueryTestSpec(schemaType.configName)
    with DeleteQueryChecks {

  queries.foreach { case (query, returns) =>
    it should s"refuse to delete events, and keep returning them all, when using $query" in withActorSystem {
      implicit system =>
        withThreeEvents { (actor1, journalOps) =>
          List(2L, Long.MaxValue).foreach { toSequenceNr =>
            val failure = (actor1 ? DeleteCmd(toSequenceNr)).failed.futureValue
            failure shouldBe an[UnsupportedOperationException]
            failure.getMessage shouldBe BaseByteArrayJournalDao.DeleteNeedsJournalMetadata
          }
          returns(journalOps, List(1L, 2L, 3L))
        }
    }
  }
}

class NestedPartitionsDeleteRefusedQueryTest extends DeleteRefusedQueryTest(NestedPartitions)

class PartitionedDeleteRefusedQueryTest extends DeleteRefusedQueryTest(Partitioned)

class PlainDeleteRefusedQueryTest extends DeleteRefusedQueryTest(Plain)
