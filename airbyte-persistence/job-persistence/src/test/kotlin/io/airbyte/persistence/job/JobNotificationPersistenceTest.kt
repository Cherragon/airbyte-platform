/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.persistence.job

import io.airbyte.commons.json.Jsons
import io.airbyte.config.AttemptStatus
import io.airbyte.config.JobConfig
import io.airbyte.config.JobStatus
import io.airbyte.config.JobSyncConfig
import io.airbyte.db.Database
import io.airbyte.db.factory.DSLContextFactory
import io.airbyte.db.factory.DataSourceFactory.close
import io.airbyte.db.instance.DatabaseConstants
import io.airbyte.db.instance.jobs.jooq.generated.Tables.JOBS
import io.airbyte.db.instance.jobs.jooq.generated.Tables.JOB_NOTIFICATION_DELIVERY
import io.airbyte.db.instance.jobs.jooq.generated.tables.records.JobNotificationDeliveryRecord
import io.airbyte.db.instance.test.TestDatabaseProviders
import io.airbyte.domain.models.auth.WorkspaceAndOrganization
import io.airbyte.notification.messages.ConnectionInfo
import io.airbyte.notification.messages.DestinationInfo
import io.airbyte.notification.messages.SourceInfo
import io.airbyte.notification.messages.WorkspaceInfo
import io.airbyte.test.utils.Databases
import org.jooq.DSLContext
import org.jooq.SQLDialect
import org.jooq.exception.DataAccessException
import org.jooq.impl.DSL
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.testcontainers.containers.PostgreSQLContainer
import java.nio.file.Path
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.temporal.ChronoUnit
import java.util.UUID
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Supplier
import javax.sql.DataSource

internal class JobNotificationPersistenceTest {
  private val workspaceId = UUID.randomUUID()
  private val organizationId = UUID.randomUUID()
  private val connectionId = UUID.randomUUID()
  private val now = Instant.now().minus(2, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS)
  private val target =
    JobNotificationTarget().apply {
      enabled = true
      workspaceId = this@JobNotificationPersistenceTest.workspaceId
      targetId = UUID.randomUUID()
      webhookUrl = "https://receiver.example.test/jobs"
      validate()
    }
  private lateinit var dataSource: DataSource
  private lateinit var ctx: DSLContext
  private lateinit var database: Database

  @BeforeEach
  fun setup() {
    dataSource = Databases.createDataSource(container)
    ctx = DSLContextFactory.create(dataSource, SQLDialect.POSTGRES)
    database = TestDatabaseProviders(dataSource, ctx).createNewJobsDatabase()
  }

  @AfterEach
  fun tearDown() {
    close(dataSource)
  }

  @Test
  fun `committed terminal receipt follows native retry and cancellation with the same-second predecessor`() {
    val woken = mutableListOf<Long>()
    val jobPersistence =
      persistence { id ->
        // This DSLContext does not use the connection from the terminal transaction.
        assertEquals(
          requireNotNull(delivery(id)).jobStatus.name,
          persistence()
            .getJob(id)
            .status.name
            .lowercase(),
        )
        woken.add(id)
      }
    val cancelled = enqueue(jobPersistence, scheduled = true)
    assertNull(delivery(cancelled))
    assertFalse(jobPersistence.cancelQueuedJob(cancelled))
    assertTrue(jobPersistence.queueJob(cancelled))
    assertTrue(jobPersistence.cancelQueuedJob(cancelled))
    assertFalse(jobPersistence.cancelQueuedJob(cancelled))
    assertEquals(JobStatus.CANCELLED, jobPersistence.getJob(cancelled).status)
    assertEquals(0, jobPersistence.getJob(cancelled).attempts.size)

    val successful = enqueue(jobPersistence, scheduled = false)
    val firstAttempt = jobPersistence.createAttempt(successful, LOG_PATH)
    assertNull(delivery(successful))
    jobPersistence.failAttempt(successful, firstAttempt)
    assertEquals(JobStatus.INCOMPLETE, jobPersistence.getJob(successful).status)
    assertNull(delivery(successful))
    val retry = jobPersistence.createAttempt(successful, LOG_PATH)
    jobPersistence.succeedAttempt(successful, retry)

    val cancelledEvent = Jsons.deserialize(requireNotNull(delivery(cancelled)?.payload)).path("data")
    val receipt = requireNotNull(delivery(successful))
    val event = Jsons.deserialize(requireNotNull(receipt.payload)).path("data")
    assertEquals("cancelled", cancelledEvent.path("jobStatus").asText())
    assertTrue(cancelledEvent.path("previousSync").isNull)
    assertEquals("succeeded", event.path("jobStatus").asText())
    assertEquals(receipt.eventId, event.path("eventId").asText())
    assertEquals("$workspaceId:$connectionId:$successful", receipt.eventId)
    assertEquals(cancelled, event.path("previousSync").path("jobId").asLong())
    assertEquals(event.path("jobCreatedAt"), event.path("previousSync").path("jobCreatedAt"))
    assertEquals(listOf(cancelled, successful), woken)
    assertEquals(AttemptStatus.SUCCEEDED, jobPersistence.getAttemptForJob(successful, retry).orElseThrow().status)

    jobPersistence.failJob(successful)
    assertEquals(receipt.payload, delivery(successful)?.payload)
    assertEquals(listOf(cancelled, successful), woken)
  }

  @Test
  fun `rollback leaves the native job and attempt unchanged when delivery cannot be inserted`() {
    val wakes = AtomicInteger()
    val jobPersistence = persistence { wakes.incrementAndGet() }
    val job = enqueue(jobPersistence)
    val attempt = jobPersistence.createAttempt(job, LOG_PATH)
    val rejection = DSL.name("test_reject_delivery_$job")
    ctx
      .alterTable(JOB_NOTIFICATION_DELIVERY)
      .add(DSL.constraint(rejection).check(JOB_NOTIFICATION_DELIVERY.JOB_ID.ne(job)))
      .execute()

    try {
      assertEquals("23514", assertThrows<DataAccessException> { jobPersistence.succeedAttempt(job, attempt) }.sqlState())
      assertEquals(JobStatus.RUNNING, jobPersistence.getJob(job).status)
      assertEquals(AttemptStatus.RUNNING, jobPersistence.getAttemptForJob(job, attempt).orElseThrow().status)
      assertNull(delivery(job))
      assertEquals(0, wakes.get())
    } finally {
      ctx.alterTable(JOB_NOTIFICATION_DELIVERY).dropConstraint(rejection).execute()
    }

    jobPersistence.succeedAttempt(job, attempt)
    assertEquals(JobStatus.SUCCEEDED, jobPersistence.getJob(job).status)
    assertEquals("pending", delivery(job)?.state)
    assertEquals(1, wakes.get())
  }

  @Test
  fun `concurrent native failure and cancellation produce only the winning receipt`() {
    val wakes = AtomicInteger()
    val jobPersistence = persistence { wakes.incrementAndGet() }
    val job = enqueue(jobPersistence)
    val start = CyclicBarrier(2)
    Executors.newFixedThreadPool(2).use { executor ->
      val failure =
        executor.submit {
          start.await(10, TimeUnit.SECONDS)
          jobPersistence.failJob(job)
        }
      val cancellation =
        executor.submit {
          start.await(10, TimeUnit.SECONDS)
          jobPersistence.cancelJob(job)
        }
      failure.get(10, TimeUnit.SECONDS)
      cancellation.get(10, TimeUnit.SECONDS)
    }

    val status = jobPersistence.getJob(job).status
    assertTrue(status == JobStatus.CANCELLED || status == JobStatus.FAILED)
    val receipt = requireNotNull(delivery(job))
    assertEquals(status.name.lowercase(), receipt.jobStatus.name)
    assertEquals(
      receipt.jobStatus.name,
      Jsons
        .deserialize(requireNotNull(receipt.payload))
        .path("data")
        .path("jobStatus")
        .asText(),
    )
    assertEquals(1, wakes.get())
  }

  @Test
  fun `off and foreign jobs skip tracking and missing eligible evidence is visible only in scope`() {
    val wakes = AtomicInteger()
    val jobPersistence = persistence { wakes.incrementAndGet() }
    val unknownPredecessor = enqueue(jobPersistence, connectionCreatedAt = null)
    jobPersistence.failJob(unknownPredecessor)
    val orphan = requireNotNull(delivery(unknownPredecessor))
    assertEquals("exhausted", orphan.state)
    assertEquals("predecessor_unknown", orphan.lastErrorCode)
    assertNull(orphan.payload)

    val disabledPersistence = DefaultJobPersistence(database, Supplier { now })
    val disabledJob = enqueue(disabledPersistence)
    disabledPersistence.failJob(disabledJob)
    assertNull(delivery(disabledJob))

    val foreignJob = enqueue(jobPersistence, jobWorkspaceId = UUID.randomUUID())
    jobPersistence.failJob(foreignJob)
    assertNull(delivery(foreignJob))

    val missingSnapshot = enqueue(jobPersistence, withSnapshot = false)
    jobPersistence.failJob(missingSnapshot)
    val receipt = requireNotNull(delivery(missingSnapshot))
    assertEquals("exhausted", receipt.state)
    assertEquals("invalid_snapshot", receipt.lastErrorCode)
    assertNull(receipt.payload)
    assertEquals(0, wakes.get())

    val reader = JobNotificationStatusReader(database, target)
    val owner = WorkspaceAndOrganization(workspaceId, organizationId)
    assertEquals("invalid_snapshot", reader.read(missingSnapshot, connectionId, owner)?.lastErrorCode)
    assertNull(reader.read(missingSnapshot, UUID.randomUUID(), owner))
    assertNull(reader.read(missingSnapshot, connectionId, owner.copy(workspaceId = UUID.randomUUID())))
  }

  @Test
  fun `recovery resumes an ambiguous webhook at its saved Kafka stage and fences the old lease`() {
    val jobPersistence = persistence()
    val job = enqueue(jobPersistence)
    jobPersistence.failJob(job)
    val firstProcess = JobNotificationDispatchRepository(database, target)
    assertEquals(listOf(job), firstProcess.dueJobs())
    val firstClaim = requireNotNull(firstProcess.claim(job))
    assertNull(firstProcess.claim(job))
    assertTrue(firstProcess.begin(firstClaim, "webhook"))
    assertTrue(firstProcess.settle(firstClaim, "webhook", "io_unknown", unknown = true, fallback = true))

    moveDueTimeToPast(job, delivering = true)
    val restartedProcess = JobNotificationDispatchRepository(database, target)
    val nextClaim = requireNotNull(restartedProcess.claim(job))
    assertNotEquals(firstClaim.leaseToken, nextClaim.leaseToken)
    assertEquals("kafka", nextClaim.nextTransport)
    assertEquals(firstClaim.payload, nextClaim.payload)
    assertEquals(firstClaim.eventId, nextClaim.eventId)
    assertFalse(firstProcess.settle(firstClaim, "kafka", null, unknown = false, fallback = false))
    assertFalse(restartedProcess.begin(nextClaim, "webhook"))
    assertTrue(restartedProcess.begin(nextClaim, "kafka"))
    assertTrue(restartedProcess.settle(nextClaim, "kafka", null, unknown = false, fallback = false))
    val receipt = requireNotNull(delivery(job))
    assertEquals("delivered", receipt.state)
    assertEquals("kafka", receipt.deliveredVia)
    assertEquals("unknown", receipt.webhookStatus)
    assertEquals("acknowledged", receipt.kafkaStatus)
    assertEquals(1, receipt.webhookAttempts)
    assertEquals(1, receipt.kafkaAttempts)
    assertNull(receipt.leaseToken)
    assertNull(restartedProcess.claim(job))
    assertEquals(JobStatus.FAILED, jobPersistence.getJob(job).status)
  }

  @Test
  fun `unacknowledged cycles defer and exhaust the same immutable event`() {
    val jobPersistence = persistence()
    val job = enqueue(jobPersistence)
    jobPersistence.cancelJob(job)
    val initial = requireNotNull(delivery(job))
    val repository = JobNotificationDispatchRepository(database, target)
    for (cycle in 1..5) {
      val claim = requireNotNull(repository.claim(job))
      assertEquals(cycle, claim.attemptCount)
      assertEquals(initial.payload, claim.payload)
      assertEquals(initial.eventId, claim.eventId)
      assertTrue(repository.begin(claim, "webhook"))
      assertTrue(repository.settle(claim, "webhook", "http_rejected", unknown = false, fallback = false))
      assertNull(repository.claim(job))
      if (cycle < 5) {
        assertEquals("pending", delivery(job)?.state)
        moveDueTimeToPast(job)
      }
    }
    val receipt = requireNotNull(delivery(job))
    assertEquals("exhausted", receipt.state)
    assertEquals("webhook_http_rejected", receipt.lastErrorCode)
    assertEquals(5, receipt.webhookAttempts)
    assertNull(receipt.nextAttemptAt)
    assertNull(receipt.deliveredAt)
    assertTrue(repository.dueJobs().isEmpty())
    assertEquals(JobStatus.CANCELLED, jobPersistence.getJob(job).status)
  }

  @Test
  fun `age pruning keeps pending deliveries and ordering anchors while scope deletion removes them`() {
    val jobPersistence = persistence()
    val jobs = List(4) { enqueue(jobPersistence).also(jobPersistence::failJob) }
    val repository = JobNotificationDispatchRepository(database, target)
    for (job in jobs.drop(1)) {
      val claim = requireNotNull(repository.claim(job))
      assertTrue(repository.begin(claim, "webhook"))
      assertTrue(repository.settle(claim, "webhook", null, unknown = false, fallback = false))
    }
    val pruneAt = OffsetDateTime.now(ZoneOffset.UTC)
    ctx
      .update(JOBS)
      .set(JOBS.CREATED_AT, pruneAt.minusMonths(7))
      .where(JOBS.ID.`in`(jobs))
      .execute()
    val prune = DbPrune(database, notificationTarget = target)

    assertEquals(1, prune.pruneJobs(pruneAt))
    assertEquals("pending", delivery(jobs[0])?.state)
    assertNull(delivery(jobs[1]))
    assertEquals("delivered", delivery(jobs[2])?.state)
    assertEquals("delivered", delivery(jobs[3])?.state)

    assertEquals(3, prune.pruneJobsByScopes(listOf(connectionId.toString())))
    assertEquals(0, ctx.fetchCount(JOBS, JOBS.ID.`in`(jobs)))
    assertEquals(0, ctx.fetchCount(JOB_NOTIFICATION_DELIVERY, JOB_NOTIFICATION_DELIVERY.JOB_ID.`in`(jobs)))
  }

  private fun persistence(wake: (Long) -> Unit = {}): DefaultJobPersistence = DefaultJobPersistence(database, Supplier { now }, target, wake)

  private fun enqueue(
    persistence: DefaultJobPersistence,
    scheduled: Boolean = false,
    jobWorkspaceId: UUID = workspaceId,
    withSnapshot: Boolean = true,
    connectionCreatedAt: Long? = now.minus(2, ChronoUnit.DAYS).epochSecond,
  ): Long {
    val sync = JobSyncConfig().withWorkspaceId(jobWorkspaceId)
    if (withSnapshot) {
      sync.setAdditionalProperty(
        JOB_NOTIFICATION_SNAPSHOT,
        JobNotificationSnapshot(
          organizationId,
          WorkspaceInfo(jobWorkspaceId, "Workspace", "https://airbyte.example.test/workspaces/$jobWorkspaceId"),
          ConnectionInfo(connectionId, "Connection", "https://airbyte.example.test/connections/$connectionId"),
          SourceInfo(UUID.randomUUID(), "Source", "https://airbyte.example.test/sources"),
          DestinationInfo(UUID.randomUUID(), "Destination", "https://airbyte.example.test/destinations"),
          connectionCreatedAt,
        ),
      )
    }
    val config = JobConfig().withConfigType(JobConfig.ConfigType.SYNC).withSync(sync)
    return persistence.enqueueJob(connectionId.toString(), config, scheduled).orElseThrow()
  }

  private fun delivery(job: Long): JobNotificationDeliveryRecord? =
    ctx.selectFrom(JOB_NOTIFICATION_DELIVERY).where(JOB_NOTIFICATION_DELIVERY.JOB_ID.eq(job)).fetchOne()

  private fun moveDueTimeToPast(
    job: Long,
    delivering: Boolean = false,
  ) {
    val dueField = if (delivering) JOB_NOTIFICATION_DELIVERY.LEASE_UNTIL else JOB_NOTIFICATION_DELIVERY.NEXT_ATTEMPT_AT
    val past = OffsetDateTime.now(ZoneOffset.UTC).minusSeconds(1)
    assertEquals(
      1,
      ctx
        .update(JOB_NOTIFICATION_DELIVERY)
        .set(dueField, past)
        .where(JOB_NOTIFICATION_DELIVERY.JOB_ID.eq(job))
        .execute(),
    )
  }

  companion object {
    private val LOG_PATH = Path.of("/tmp/job-notification-test.log")
    private lateinit var container: PostgreSQLContainer<*>

    @BeforeAll
    @JvmStatic
    fun startContainer() {
      container = PostgreSQLContainer(DatabaseConstants.DEFAULT_DATABASE_VERSION)
      container.start()
    }

    @AfterAll
    @JvmStatic
    fun stopContainer() {
      container.close()
    }
  }
}
