/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.cleanup

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import org.apache.logging.log4j.LogManager
import org.opensearch.ResourceAlreadyExistsException
import org.opensearch.action.admin.indices.create.CreateIndexRequest
import org.opensearch.action.admin.indices.create.CreateIndexResponse
import org.opensearch.action.bulk.BackoffPolicy
import org.opensearch.action.delete.DeleteRequest
import org.opensearch.action.delete.DeleteResponse
import org.opensearch.action.get.GetRequest
import org.opensearch.action.get.GetResponse
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.index.IndexResponse
import org.opensearch.action.search.SearchRequest
import org.opensearch.action.search.SearchResponse
import org.opensearch.alerting.alerts.AlertDrainResult
import org.opensearch.alerting.alerts.AlertIndices.Companion.ALERT_HISTORY_WRITE_INDEX
import org.opensearch.alerting.alerts.AlertIndices.Companion.ALERT_INDEX
import org.opensearch.alerting.alerts.AlertMover
import org.opensearch.alerting.cleanup.action.AlertCleanupAction
import org.opensearch.alerting.cleanup.action.AlertCleanupRequest
import org.opensearch.alerting.cleanup.action.AlertCleanupResponse
import org.opensearch.alerting.core.lock.LockModel
import org.opensearch.alerting.core.lock.LockService
import org.opensearch.alerting.opensearchapi.retry
import org.opensearch.alerting.settings.AlertingSettings
import org.opensearch.alerting.util.ScheduledJobUtils
import org.opensearch.alerting.util.suspendUntilStashed
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.common.xcontent.LoggingDeprecationHandler
import org.opensearch.common.xcontent.XContentFactory
import org.opensearch.common.xcontent.XContentType
import org.opensearch.commons.alerting.model.CompositeInput
import org.opensearch.commons.alerting.model.Monitor
import org.opensearch.commons.alerting.model.ScheduledJob
import org.opensearch.commons.alerting.model.Workflow
import org.opensearch.core.action.ActionListener
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.core.xcontent.ToXContent
import org.opensearch.index.IndexNotFoundException
import org.opensearch.index.engine.VersionConflictEngineException
import org.opensearch.index.query.QueryBuilders
import org.opensearch.search.SearchHit
import org.opensearch.search.builder.SearchSourceBuilder
import org.opensearch.search.sort.SortOrder
import org.opensearch.threadpool.Scheduler
import org.opensearch.threadpool.ThreadPool
import org.opensearch.transport.client.Client
import java.time.Duration
import java.time.Instant
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.CoroutineContext

private val log = LogManager.getLogger(AlertCleanupService::class.java)

/**
 * Moves the alerts of a deleted job -- or of a trigger removed from a surviving job -- into the alert history index.
 *
 * The unit of work is a durable [AlertCleanupTask] document rather than an in-flight coroutine, which is what makes the
 * cleanup survive the loss of the node performing it:
 *
 * 1. **Record.** The task is written by the delete/update path *before* the job document is removed, because that is
 *    the only point at which the monitor's configured alert indices are still readable. Recording before the point of
 *    no return also means a crash can leave a task with no delete, which [applicabilityOf] discards -- the
 *    reverse ordering would leave a delete with no task, which nothing could ever discover.
 * 2. **Announce.** Once the delete has committed, the cluster is notified and every data node races for the task's
 *    lock. The winner drains; the rest drop the notification.
 * 3. **Drain in bounded work units.** The lock is handed to any claimant once it is [LockService.LOCK_EXPIRED_MINUTES]
 *    old and its holder cannot refresh it, so the holder moves at most [AlertMover.MAX_PAGES_PER_WORK_UNIT] pages,
 *    persists the cursor, releases the lock, and re-acquires for the next unit.
 * 4. **Resume.** [resumeAbandonedTasks] runs periodically, on the node holding the task index's primary, and runs every
 *    outstanding task again, so a task whose holder died -- or whose announcement was never delivered -- is picked up
 *    and finished from its cursor.
 * 5. **Give up, loudly.** A range that keeps failing is retried at most [MAX_FAILED_ATTEMPTS] times and then given up
 *    on with an error log, so a task that can never finish does not stay in the index and get re-read forever.
 *
 * Nothing here inspects the alerts index to decide which alerts *look* orphaned. The task names the job exactly, and a
 * wrong positive would move a live monitor's alerts into history.
 */
object AlertCleanupService : CoroutineScope {

    private val supervisorJob = SupervisorJob()
    override val coroutineContext: CoroutineContext
        get() = Dispatchers.Default + supervisorJob

    const val CLEANUP_TASK_INDEX = ".opensearch-alerting-cleanup-tasks"

    private lateinit var client: Client
    private lateinit var clusterService: ClusterService
    private lateinit var lockService: LockService
    private lateinit var xContentRegistry: NamedXContentRegistry
    private lateinit var threadPool: ThreadPool

    @Volatile
    private var resumePass: Scheduler.Cancellable? = null

    @Volatile
    var resumeInterval: TimeValue = AlertingSettings.ALERT_CLEANUP_RESUME_INTERVAL.getDefault(Settings.EMPTY)
        private set

    @Volatile
    var multiTenancyEnabled: Boolean = false

    /**
     * Applied to a work unit that moved nothing, so a transient rejection is retried while the lock is still held
     * rather than waiting for the next resume pass. Driven by `plugins.alerting.move_alerts_backoff_*`.
     */
    @Volatile
    var retryPolicy: BackoffPolicy = BackoffPolicy.exponentialBackoff()

    /**
     * Bulk rejections surface as 429s on the individual bulk items rather than as a retriable 5xx on the request, so
     * they must be opted into explicitly for [retryPolicy] to have any effect on alert cleanup.
     */
    private val RETRY_ON = listOf(RestStatus.TOO_MANY_REQUESTS)

    fun initialize(
        client: Client,
        clusterService: ClusterService,
        lockService: LockService,
        xContentRegistry: NamedXContentRegistry,
    ): AlertCleanupService {
        this.client = client
        this.clusterService = clusterService
        this.lockService = lockService
        this.xContentRegistry = xContentRegistry
        return this
    }

    fun cleanupTaskMapping(): String =
        (
            AlertCleanupService::class.java.getResource("alert_cleanup_task_mapping.json")
                ?: error("alert_cleanup_task_mapping.json is missing from the plugin jar")
            ).readText()

    // ---------------------------------------------------------------------------------------------------------------
    // Record
    // ---------------------------------------------------------------------------------------------------------------

    /**
     * Records the cleanup owed for [monitor], resolving the alert indices from the monitor itself.
     *
     * [survivingTriggerIds] is empty when the monitor is being deleted, and the ids of the triggers that remain when a
     * trigger is being removed from a monitor that survives.
     */
    suspend fun recordMonitorCleanupTask(
        monitor: Monitor,
        survivingTriggerIds: List<String>,
        jobDeleted: Boolean,
    ): AlertCleanupTask? {
        if (multiTenancyEnabled) return null
        return recordTask(
            AlertCleanupTask(
                jobId = monitor.id,
                scope = CleanupScope.MONITOR,
                alertIndex = monitor.dataSources.alertsIndex,
                alertHistoryIndex = monitor.dataSources.alertsHistoryIndex ?: ALERT_HISTORY_WRITE_INDEX,
                survivingTriggerIds = survivingTriggerIds,
                jobDeleted = jobDeleted
            )
        )
    }

    /**
     * Records the cleanup owed for [workflow]'s chained alerts.
     *
     * A workflow has no alert indices of its own, so they are taken from the first delegate monitor that still exists.
     * Resolving this at record time rather than at drain time is deliberate: on the delete path the delegates may
     * themselves be gone by the time the drain runs.
     *
     * [keptDelegateMonitorIds] are the delegates that survive a workflow delete. The alerts they raised during this
     * workflow's runs are drained too, because nothing loads them again once the workflow is gone. A delegate that is
     * deleted along with the workflow is left out: its own task drains every alert it has.
     */
    suspend fun recordWorkflowCleanupTask(
        workflow: Workflow,
        survivingTriggerIds: List<String>,
        jobDeleted: Boolean,
        keptDelegateMonitorIds: List<String> = emptyList(),
    ): AlertCleanupTask? {
        if (multiTenancyEnabled) return null
        val (alertIndex, alertHistoryIndex) = resolveWorkflowAlertIndices(workflow)
        return recordTask(
            AlertCleanupTask(
                jobId = workflow.id,
                scope = CleanupScope.WORKFLOW,
                alertIndex = alertIndex,
                alertHistoryIndex = alertHistoryIndex,
                survivingTriggerIds = survivingTriggerIds,
                jobDeleted = jobDeleted,
                delegateMonitorIds = if (jobDeleted) keptDelegateMonitorIds.distinct() else emptyList()
            )
        )
    }

    /**
     * Records tasks for a job whose deletion was observed without the job object -- a document removed straight from
     * the config index rather than through the delete API.
     *
     * The scope of such a delete is unknowable from an id, so one task is recorded per scope; the scope that matches
     * nothing finishes on its first work unit. The alert indices can only be the defaults, so a monitor configured with
     * custom alert indices is not cleaned up by this path. Existing tasks are left alone, since a task recorded by the
     * delete API carries better information than this one can.
     *
     * Returns every task now outstanding for the job, whether recorded here or already there, so that the caller only
     * announces a delete that owes a cleanup.
     */
    suspend fun recordFallbackCleanupTasks(jobId: String): List<AlertCleanupTask> {
        if (multiTenancyEnabled) return emptyList()
        return CleanupScope.entries.mapNotNull { scope ->
            findTask(AlertCleanupTask.taskId(jobId, scope)) ?: recordTask(
                AlertCleanupTask(
                    jobId = jobId,
                    scope = scope,
                    alertIndex = ALERT_INDEX,
                    alertHistoryIndex = ALERT_HISTORY_WRITE_INDEX,
                    survivingTriggerIds = emptyList(),
                    jobDeleted = true
                )
            )
        }
    }

    private suspend fun recordTask(task: AlertCleanupTask): AlertCleanupTask? {
        return try {
            // Most saves and deletes have no alerts to move. Counting first keeps the task index, and the lock index
            // behind it, free of documents that would be created only to be drained empty and removed again.
            val outstanding = countOutstanding(task)
            if (outstanding == 0L) {
                // A trigger-removal task from an earlier save excludes only the triggers that survived *that* save, so
                // a trigger re-added since then would have its new alerts moved by it. A count of zero against the
                // current triggers means nothing that task owed is left, so it is removed rather than left to run.
                if (!task.jobDeleted) findTask(task.taskId)?.let { deleteTask(it) }
                return null
            }
            // UNKNOWN_OUTSTANDING_COUNT falls through here deliberately: an uncounted task is recorded, not skipped.
            log.info("$outstanding alert(s) to move for [${task.taskId}]; recording a cleanup task.")
            createTaskIndexIfAbsent()
            // No forced refresh: every read of a task is a realtime GET by id, and the only search -- the resume pass --
            // runs long after the next scheduled refresh. This write is on the delete API's synchronous path.
            val request = IndexRequest(CLEANUP_TASK_INDEX)
                .id(task.taskId)
                .source(task.toXContent(XContentFactory.jsonBuilder(), ToXContent.EMPTY_PARAMS))
            val response: IndexResponse = client.suspendUntilStashed { index(request, it) }
            task.copy(seqNo = response.seqNo, primaryTerm = response.primaryTerm)
        } catch (e: Exception) {
            // The job delete has not happened yet, so failing here leaves the alerts attached to a live job rather
            // than orphaning them. Surface it and let the delete proceed.
            log.error("Failed to record alert cleanup task [${task.taskId}].", e)
            null
        }
    }

    /**
     * How many alerts [task] would move, across all of its phases.
     *
     * `size(0)` with `trackTotalHits(true)`, so the answer is not capped by the default search size of 10 -- the same
     * cap that silently truncated the original cleanup.
     */
    private suspend fun countOutstanding(task: AlertCleanupTask): Long {
        return try {
            task.remainingPhases().sumOf { (routing, query) ->
                val request = SearchRequest(task.alertIndex)
                    .routing(routing)
                    .source(SearchSourceBuilder.searchSource().query(query).size(0).trackTotalHits(true))
                val response: SearchResponse = client.suspendUntilStashed { search(request, it) }
                response.hits.totalHits?.value ?: 0L
            }
        } catch (e: Exception) {
            if (isIndexNotFound(e)) return 0L
            // Unknown rather than zero. Recording the task is the safe error: a drain that finds nothing removes it.
            log.warn("Failed to count alerts outstanding for [${task.taskId}]; recording the task anyway.", e)
            UNKNOWN_OUTSTANDING_COUNT
        }
    }

    private suspend fun resolveWorkflowAlertIndices(workflow: Workflow): Pair<String, String> {
        var alertIndex = ALERT_INDEX
        var alertHistoryIndex = ALERT_HISTORY_WRITE_INDEX
        val input = workflow.inputs.firstOrNull()
        if (input !is CompositeInput) return alertIndex to alertHistoryIndex

        try {
            for (delegate in input.sequence.delegates) {
                val getResponse: GetResponse = client.suspendUntilStashed {
                    get(GetRequest(ScheduledJob.SCHEDULED_JOBS_INDEX, delegate.monitorId), it)
                }
                if (getResponse.isExists) {
                    val monitor = ScheduledJobUtils.parseMonitorFromScheduledJobDocSource(xContentRegistry, getResponse)
                    alertIndex = monitor.dataSources.alertsIndex
                    monitor.dataSources.alertsHistoryIndex?.let { alertHistoryIndex = it }
                    break
                }
            }
        } catch (e: Exception) {
            log.error("Failed to get a delegate monitor for workflow ${workflow.id}. Assuming default alert indices.", e)
        }
        return alertIndex to alertHistoryIndex
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Announce and execute
    // ---------------------------------------------------------------------------------------------------------------

    /**
     * Offers the tasks of [jobId] to every data node.
     *
     * Only data nodes are addressed. Any node could hold the lock and drain correctly, but a paginated search plus two
     * bulk operations per page is data-plane work, and a dedicated cluster manager node's stability is what the
     * cluster's ability to apply state depends on.
     */
    fun nodeIdsForCleanup(): Array<String> =
        clusterService.state().nodes.dataNodes.keys.toTypedArray()

    /**
     * Announces [jobId]'s outstanding cleanup to the cluster.
     *
     * Fire-and-forget. A dropped announcement costs a delay, not the cleanup: the task document remains and
     * [resumeAbandonedTasks] offers it again.
     */
    fun announce(jobId: String) {
        if (multiTenancyEnabled) return
        val nodeIds = nodeIdsForCleanup()
        if (nodeIds.isEmpty()) {
            log.warn("No data nodes available to clean up alerts for job $jobId; leaving it to the periodic resume.")
            return
        }
        client.execute(
            AlertCleanupAction.INSTANCE,
            AlertCleanupRequest(jobId, nodeIds),
            object : ActionListener<AlertCleanupResponse> {
                override fun onResponse(response: AlertCleanupResponse) {
                    log.debug(
                        "Announced alert cleanup for job {} to {} node(s), {} failure(s).",
                        jobId, response.nodes.size, response.failures().size
                    )
                }

                override fun onFailure(e: Exception) {
                    log.error("Failed to announce alert cleanup for job $jobId; the periodic resume will retry.", e)
                }
            }
        )
    }

    /**
     * Runs whatever cleanup is outstanding for [jobId] on this node, if this node wins the lock for it.
     *
     * A task with no work left, or one whose job turns out to still exist, is removed rather than drained.
     */
    suspend fun runTasksFor(jobId: String) {
        CleanupScope.entries.forEach { scope -> runTask(AlertCleanupTask.taskId(jobId, scope)) }
    }

    /**
     * Drains [taskId] to completion, one bounded work unit per lock acquisition.
     *
     * Returns without doing anything if another node holds the lock, which is the normal outcome for all but one
     * recipient of an announcement.
     */
    suspend fun runTask(taskId: String) {
        // Most ids a delete notification carries owe nothing: a monitor's metadata document is deleted from the same
        // config index, a monitor delete is announced for both scopes, and a job whose alerts were all already closed
        // never had a task recorded. Checking before the lock keeps all of those out of the lock index.
        if (findTask(taskId) == null) return
        var unitsRun = 0
        while (true) {
            if (!awaitLockIndex()) {
                log.warn("The alert cleanup lock index is not ready for [$taskId]; the periodic resume will retry.")
                return
            }
            val lock: LockModel? = try {
                // Retried rather than abandoned, because the failure here is a 503 from a lock index whose shards are
                // still recovering, and at this call site that is indistinguishable from losing the race. Treating it as
                // a loss would leave a task that no node is draining until the next resume pass came round.
                retryPolicy.retry(log) {
                    client.suspendUntilStashed<LockModel?> { lockService.acquireLockWithId(taskId, it) }
                }
            } catch (e: Exception) {
                // No work is lost: the task document is still there and the next resume pass offers it again.
                log.warn("Could not acquire the alert cleanup lock for [$taskId]; the periodic resume will retry.", e)
                return
            }
            if (lock == null) {
                if (unitsRun > 0) {
                    log.info("Alert cleanup lock for [$taskId] was taken over after $unitsRun work unit(s).")
                }
                return
            }

            val outcome = try {
                runWorkUnit(taskId)
            } catch (e: Exception) {
                log.error("Alert cleanup work unit for [$taskId] failed.", e)
                UnitOutcome.STOP
            } finally {
                try {
                    client.suspendUntilStashed<Boolean> { lockService.release(lock, it) }
                } catch (e: Exception) {
                    log.error("Failed to release alert cleanup lock for [$taskId].", e)
                }
            }
            unitsRun++
            when (outcome) {
                UnitOutcome.CONTINUE -> {}
                UnitOutcome.STOP -> return
                UnitOutcome.COMPLETED -> {
                    deleteLock(taskId)
                    return
                }
            }
        }
    }

    /** What [runTask] does after a work unit. */
    private enum class UnitOutcome {
        /** There is more to do: take the lock again and run another unit. */
        CONTINUE,

        /** Stop here and leave the task for a later pass. */
        STOP,

        /** The task has been removed, so its lock document can go too. */
        COMPLETED,
    }

    /**
     * Removes the lock document of a completed task.
     *
     * Releasing only marks a lock as released, so without this every task would leave a permanent document in the lock
     * index. A failure is harmless: the document is released and simply stays behind.
     */
    private suspend fun deleteLock(taskId: String) {
        try {
            client.suspendUntilStashed<Boolean> { lockService.deleteLock(LockModel.generateLockId(taskId), it) }
        } catch (e: Exception) {
            log.warn("Failed to remove the lock of completed alert cleanup task [$taskId].", e)
        }
    }

    /**
     * Waits, bounded by [retryPolicy], for the lock index to be able to serve a read.
     *
     * The lock index is created by whichever node first needs a lock, so the other recipients of the same announcement
     * routinely ask for their lock while its shards are still recovering. That read fails with a 503 which, at the call
     * site, is indistinguishable from losing the race -- so without this wait the losers would abandon a task that no
     * one is draining, and the alerts would sit until the next resume pass.
     */
    private suspend fun awaitLockIndex(): Boolean {
        val backoff = retryPolicy.iterator()
        while (!isLockIndexReadable()) {
            if (!backoff.hasNext()) return false
            delay(backoff.next().millis)
        }
        return true
    }

    /** Whether the lock index can serve a read. An index that does not exist yet is created by [LockService] itself. */
    private fun isLockIndexReadable(): Boolean {
        val routing = clusterService.state().routingTable().index(LockService.LOCK_INDEX_NAME) ?: return true
        return routing.allPrimaryShardsActive()
    }

    /**
     * One work unit: drain a bounded number of pages, then persist the advanced cursor, move on to the next phase, or
     * remove the finished task.
     */
    private suspend fun runWorkUnit(taskId: String): UnitOutcome {
        val task = findTask(taskId) ?: return UnitOutcome.STOP
        when (applicabilityOf(task)) {
            TaskApplicability.DISCARD -> return deleteTask(task)
            // Left in place for a later pass; the lock is released by the caller either way.
            TaskApplicability.DEFER -> return UnitOutcome.STOP
            TaskApplicability.DRAIN -> {}
        }

        var lastAttempt: AlertDrainResult? = null
        val result = try {
            retryPolicy.retry(log, RETRY_ON) {
                val attempt = AlertMover.drainAlerts(client, task)
                lastAttempt = attempt
                // A unit that moved nothing has made no progress, so retrying it here -- while the lock is still held --
                // is worth a backoff. A partial success is left to the next unit, which resumes from the new cursor.
                val failure = attempt.failure
                if (failure != null && attempt.movedCount == 0L) throw failure
                attempt
            }
        } catch (e: Exception) {
            // The alert index is gone, and every alert this phase owed went with it.
            if (isIndexNotFound(e)) {
                log.info("The alert index ${task.alertIndex} of [$taskId] no longer exists; nothing is left to move.")
                return completePhase(task, movedCount = 0L)
            }
            // The drain ran to a result whose failure was retried and is still failing: handle it as a result.
            // Anything else (a failed search, say) left no position to rewind to, so the range is retried as it was.
            lastAttempt?.takeIf { it.failure === e } ?: return recordFailedAttempt(task, e)
        }

        val failure = result.failure
        if (failure == null) {
            if (result.finished) return completePhase(task, result.movedCount)
            val advanced = task.copy(cursor = result.nextCursor!!, movedCount = task.movedCount + result.movedCount, failedAttempts = 0)
            return if (persistCursor(advanced)) UnitOutcome.CONTINUE else UnitOutcome.STOP
        }

        // Some alerts failed to move. Moving them is idempotent, so they are retried rather than skipped: the cursor is
        // rewound to just before the first of them. A unit that moved something has made progress, which is bounded by
        // the number of alerts left, so it carries on; a unit that moved nothing counts towards giving up.
        val movedCount = task.movedCount + result.movedCount
        val attempts = if (result.movedCount > 0) 0 else task.failedAttempts + 1
        if (attempts >= MAX_FAILED_ATTEMPTS) {
            log.error(
                "Giving up on alerts of [$taskId] that failed to move $attempts times in a row; they stay ACTIVE in " +
                    "${task.alertIndex}. The cleanup carries on past them.",
                failure
            )
            if (result.finished) return completePhase(task, result.movedCount)
            val skipped = task.copy(cursor = result.nextCursor!!, movedCount = movedCount, failedAttempts = 0)
            return if (persistCursor(skipped)) UnitOutcome.CONTINUE else UnitOutcome.STOP
        }
        log.warn(
            "Alert cleanup work unit for [$taskId] failed to move some alerts (attempt $attempts of $MAX_FAILED_ATTEMPTS " +
                "without progress); they will be retried.",
            failure
        )
        val end = result.nextCursor ?: Long.MAX_VALUE
        val rewound = result.lowestFailedSeqNo?.let { minOf(end, it - 1) } ?: task.cursor
        val retry = task.copy(cursor = maxOf(task.cursor, rewound), movedCount = movedCount, failedAttempts = attempts)
        if (!persistCursor(retry)) return UnitOutcome.STOP
        return if (attempts == 0) UnitOutcome.CONTINUE else UnitOutcome.STOP
    }

    /**
     * Counts a work unit that failed without making progress, and gives the task up once that has happened
     * [MAX_FAILED_ATTEMPTS] times in a row. The task is retried from its unchanged cursor until then.
     */
    private suspend fun recordFailedAttempt(task: AlertCleanupTask, e: Exception): UnitOutcome {
        val attempts = task.failedAttempts + 1
        if (attempts >= MAX_FAILED_ATTEMPTS) {
            log.error(
                "Giving up on alert cleanup task [${task.taskId}] after $attempts failed work units in a row; its remaining " +
                    "alerts stay ACTIVE in ${task.alertIndex}.",
                e
            )
            return deleteTask(task)
        }
        log.error("Alert cleanup work unit for [${task.taskId}] failed (attempt $attempts of $MAX_FAILED_ATTEMPTS).", e)
        persistCursor(task.copy(failedAttempts = attempts))
        return UnitOutcome.STOP
    }

    /** Moves [task] on to its next phase, or removes it once the last phase is drained. */
    private suspend fun completePhase(task: AlertCleanupTask, movedCount: Long): UnitOutcome {
        val next = task.nextPhase()?.copy(movedCount = task.movedCount + movedCount) ?: return deleteTask(task)
        return if (persistCursor(next)) UnitOutcome.CONTINUE else UnitOutcome.STOP
    }

    /** What a drain should do with a task, having checked it against the job it names. */
    private enum class TaskApplicability {
        /** The job is gone (or was never expected to go). Drain it. */
        DRAIN,

        /** The job is still there well after the task was written, so the task is stale. Remove it. */
        DISCARD,

        /** Cannot be told apart from DISCARD yet. Leave the task alone and let a later pass decide. */
        DEFER,
    }

    /**
     * Guards against the task having been recorded for a delete that never committed.
     *
     * The task is written before the job document is removed, so a failure in between leaves a task naming a job that
     * is still live. Draining it would move a live monitor's alerts into history, which is worse than the leak this
     * service exists to close. The check is on the recorded job's identity, not on the alerts.
     *
     * "Still live" on its own is not enough to condemn a task, because the same write-first ordering means every task
     * names a live job for the short window before the delete commits. A task seen inside that window is deferred, not
     * discarded: discarding it would leave the committed delete with no cleanup record, which is the one failure the
     * ordering exists to prevent and the one nothing else can discover.
     */
    private suspend fun applicabilityOf(task: AlertCleanupTask): TaskApplicability {
        // A task recorded for a trigger removal belongs to a job that is expected to still exist.
        if (!task.jobDeleted) return TaskApplicability.DRAIN
        return try {
            val response: GetResponse = client.suspendUntilStashed {
                get(GetRequest(ScheduledJob.SCHEDULED_JOBS_INDEX, task.jobId), it)
            }
            if (!response.isExists) return TaskApplicability.DRAIN
            val age = Duration.between(task.createdAt, Instant.now())
            if (age < RECORD_COMMIT_GRACE) {
                log.info(
                    "Alert cleanup task [${task.taskId}] names a job that still exists, but was written ${age.toMillis()}ms " +
                        "ago; deferring in case the delete has not committed yet."
                )
                TaskApplicability.DEFER
            } else {
                log.warn(
                    "Alert cleanup task [${task.taskId}] names a job that still exists; discarding the task. " +
                        "Either the delete did not commit or the id was reused."
                )
                TaskApplicability.DISCARD
            }
        } catch (e: IndexNotFoundException) {
            // No config index at all, so no job can exist.
            TaskApplicability.DRAIN
        } catch (e: Exception) {
            // Deliberately not DISCARD: a 503 from a recovering config index says nothing about whether the job is
            // there, and removing the task on that evidence would drop the cleanup for good.
            log.error("Failed to confirm job ${task.jobId} is deleted; leaving the cleanup task in place.", e)
            TaskApplicability.DEFER
        }
    }

    /** Writes the advanced cursor back, guarded on the version the task was read at. */
    private suspend fun persistCursor(task: AlertCleanupTask): Boolean {
        return try {
            val request = IndexRequest(CLEANUP_TASK_INDEX)
                .id(task.taskId)
                .source(task.toXContent(XContentFactory.jsonBuilder(), ToXContent.EMPTY_PARAMS))
                .setIfSeqNo(task.seqNo)
                .setIfPrimaryTerm(task.primaryTerm)
            client.suspendUntilStashed<IndexResponse> { index(request, it) }
            true
        } catch (e: VersionConflictEngineException) {
            // Another node took the task over and has already moved the cursor. Its copy wins; a stale cursor written
            // over a newer one would skip a range and silently leave alerts behind.
            log.info("Alert cleanup task [${task.taskId}] was advanced by another node; yielding.")
            false
        } catch (e: Exception) {
            log.error("Failed to persist the cursor for alert cleanup task [${task.taskId}].", e)
            false
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Resume
    // ---------------------------------------------------------------------------------------------------------------

    /**
     * Runs every outstanding task again.
     *
     * This is what notices a task whose holder left the cluster mid-drain, and what covers a task whose announcement
     * was never delivered. It reads the task index only -- it never decides for itself that an alert is orphaned.
     */
    fun scheduleResume(threadPool: ThreadPool, interval: TimeValue): Scheduler.Cancellable {
        this.threadPool = threadPool
        this.resumeInterval = interval
        val scheduled = threadPool.scheduleWithFixedDelay(
            {
                launch {
                    try {
                        resumeAbandonedTasks()
                    } catch (e: Exception) {
                        log.error("The periodic alert cleanup resume pass failed.", e)
                    }
                }
            },
            interval,
            ThreadPool.Names.GENERIC
        )
        resumePass = scheduled
        return scheduled
    }

    /** Applies a new [ALERT_CLEANUP_RESUME_INTERVAL] without a node restart. */
    fun rescheduleResume(interval: TimeValue) {
        if (!this::threadPool.isInitialized) {
            resumeInterval = interval
            return
        }
        resumePass?.cancel()
        scheduleResume(threadPool, interval)
        log.info("The alert cleanup resume pass now runs every $interval.")
    }

    suspend fun resumeAbandonedTasks() {
        if (multiTenancyEnabled) return
        if (!clusterService.state().routingTable().hasIndex(CLEANUP_TASK_INDEX)) return
        // Every data node schedules the pass, but only one runs it. Otherwise each would read every outstanding task and
        // its lock only to lose the race on all but a few, and that cost grows as data nodes x backlog. The task index
        // primary is a choice every node agrees on without coordination, it is always a data node, and it is where the
        // pass's reads land anyway. If it moves mid-interval, the next holder runs the following pass.
        if (!holdsTaskIndexPrimary()) return
        // The fixed-delay schedule only launches the pass, so a slow pass would otherwise overlap the next one. The
        // per-task lock already prevents double-draining; this saves the duplicate reads and lock attempts.
        if (!resumeInFlight.compareAndSet(false, true)) return
        try {
            resumeOnePass()
        } finally {
            resumeInFlight.set(false)
        }
    }

    private fun holdsTaskIndexPrimary(): Boolean {
        val localNodeId = clusterService.localNode().id
        return clusterService.state().routingTable().allShards(CLEANUP_TASK_INDEX)
            .any { it.primary() && it.active() && it.currentNodeId() == localNodeId }
    }

    /** Whether a resume pass is running on this node. */
    internal val resumeInFlight = AtomicBoolean(false)

    private suspend fun resumeOnePass() {
        val cursor = resumeCursor
        val hits = try {
            val query = QueryBuilders.boolQuery()
            if (cursor != null) {
                query.filter(QueryBuilders.rangeQuery(AlertCleanupTask.CREATED_AT_FIELD).gte(cursor.createdAtMillis))
                query.mustNot(QueryBuilders.idsQuery().addIds(*cursor.idsAtCreatedAt.toTypedArray()))
            }
            val request = SearchRequest(CLEANUP_TASK_INDEX).source(
                SearchSourceBuilder.searchSource().query(query)
                    // Oldest first, so that a backlog larger than one pass drains in the order it accumulated. Without
                    // an explicit sort the same arbitrary subset can come back every pass while the rest never runs.
                    .sort(AlertCleanupTask.CREATED_AT_FIELD, SortOrder.ASC)
                    .size(MAX_TASKS_PER_RESUME)
                    .fetchSource(false)
            )
            val response: SearchResponse = client.suspendUntilStashed { search(request, it) }
            response.hits.hits
        } catch (e: Exception) {
            log.error("Failed to list outstanding alert cleanup tasks.", e)
            return
        }
        resumeCursor = nextResumeCursor(cursor, hits)
        if (hits.isEmpty()) return
        val taskIds = hits.map { it.id }
        log.info("Resuming ${taskIds.size} outstanding alert cleanup task(s).")
        taskIds.forEach { runTask(it) }
    }

    /**
     * Where this node's last full resume pass stopped.
     *
     * A task that cannot finish keeps its original `created_at`, so without a cursor the oldest [MAX_TASKS_PER_RESUME]
     * tasks would be returned every pass once that many were stuck, and no newer task would ever be resumed. Ties on
     * `created_at` are broken by excluding the ids already seen at that instant, because `_id` cannot be sorted on.
     * Kept in memory: a node that restarts starts again from the oldest task, which costs one extra pass.
     */
    @Volatile
    internal var resumeCursor: ResumeCursor? = null

    internal data class ResumeCursor(val createdAtMillis: Long, val idsAtCreatedAt: Set<String>)

    /** Advances past a full page, or starts again from the oldest task once the backlog has been covered. */
    private fun nextResumeCursor(previous: ResumeCursor?, hits: Array<SearchHit>): ResumeCursor? {
        if (hits.size < MAX_TASKS_PER_RESUME) return null
        val lastCreatedAt = (hits.last().sortValues[0] as Number).toLong()
        val idsAtLast = hits.filter { (it.sortValues[0] as Number).toLong() == lastCreatedAt }.map { it.id }.toSet()
        val carried = if (previous?.createdAtMillis == lastCreatedAt) previous.idsAtCreatedAt else emptySet()
        return ResumeCursor(lastCreatedAt, carried + idsAtLast)
    }

    /** Bound on one resume pass, so a large backlog is worked through over several passes instead of in one burst. */
    const val MAX_TASKS_PER_RESUME = 100

    /**
     * Returned by `countOutstanding` when the count could not be taken, as distinct from a count of zero.
     *
     * Callers must treat it as "there may be work", because skipping on an unknown count would drop a cleanup on a
     * transient search failure, whereas recording a task that turns out to be empty costs one drain that removes it.
     */
    const val UNKNOWN_OUTSTANDING_COUNT = -1L

    /**
     * How long after a task was written its job is still allowed to exist without the task being considered stale.
     *
     * Covers the window between recording the task and the job delete committing -- see `applicabilityOf`. Generous
     * relative to that window, because the cost of waiting one resume interval is a delay, while the cost of
     * discarding a live task is a permanent leak.
     */
    val RECORD_COMMIT_GRACE: Duration = Duration.ofMinutes(1)

    /**
     * Consecutive work units that may fail without moving anything before the alerts they were retrying are given up
     * on. At the default resume interval of ten minutes this is well over an hour of retries -- long enough to ride out
     * a rejected bulk queue or a recovering shard, short enough that a range that can never be moved (a mapping
     * conflict in the history index, say) does not keep its task, and every pass's reads of it, forever.
     */
    const val MAX_FAILED_ATTEMPTS = 10

    // ---------------------------------------------------------------------------------------------------------------
    // Storage
    // ---------------------------------------------------------------------------------------------------------------

    private fun isIndexNotFound(e: Exception): Boolean = e is IndexNotFoundException || e.cause is IndexNotFoundException

    private suspend fun findTask(taskId: String): AlertCleanupTask? {
        return try {
            val response: GetResponse = client.suspendUntilStashed { get(GetRequest(CLEANUP_TASK_INDEX, taskId), it) }
            if (!response.isExists) return null
            val xcp = XContentType.JSON.xContent()
                .createParser(xContentRegistry, LoggingDeprecationHandler.INSTANCE, response.sourceAsString)
            xcp.nextToken()
            AlertCleanupTask.parse(xcp, response.seqNo, response.primaryTerm)
        } catch (e: IndexNotFoundException) {
            null
        } catch (e: Exception) {
            log.error("Failed to read alert cleanup task [$taskId].", e)
            null
        }
    }

    /**
     * Removes [task], guarded on the version it was read at.
     *
     * The task id is per job and scope, so a later save of the same job overwrites the document with a new task. An
     * unguarded delete at the end of the old task's range would remove that newer task, and the alerts it names would
     * never be moved. A version conflict therefore means there is more work, not a failure.
     */
    private suspend fun deleteTask(task: AlertCleanupTask): UnitOutcome {
        return try {
            val request = DeleteRequest(CLEANUP_TASK_INDEX, task.taskId)
                .setIfSeqNo(task.seqNo)
                .setIfPrimaryTerm(task.primaryTerm)
            client.suspendUntilStashed<DeleteResponse> { delete(request, it) }
            log.info("Alert cleanup task [${task.taskId}] is complete and has been removed.")
            UnitOutcome.COMPLETED
        } catch (e: VersionConflictEngineException) {
            log.info("Alert cleanup task [${task.taskId}] was replaced by a newer task; continuing with it.")
            UnitOutcome.CONTINUE
        } catch (e: Exception) {
            // A task left behind is re-offered by the periodic resume, finds nothing to move, and is removed then.
            log.error("Failed to remove completed alert cleanup task [${task.taskId}].", e)
            UnitOutcome.STOP
        }
    }

    private suspend fun createTaskIndexIfAbsent() {
        if (clusterService.state().routingTable().hasIndex(CLEANUP_TASK_INDEX)) return
        try {
            val request = CreateIndexRequest(CLEANUP_TASK_INDEX)
                .mapping(cleanupTaskMapping())
                .settings(Settings.builder().put("index.hidden", true).build())
            client.suspendUntilStashed<CreateIndexResponse> { admin().indices().create(request, it) }
        } catch (e: Exception) {
            if (e is ResourceAlreadyExistsException || e.cause is ResourceAlreadyExistsException) return
            throw e
        }
    }
}
