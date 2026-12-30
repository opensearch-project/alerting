/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.cleanup

import kotlinx.coroutines.runBlocking
import org.apache.logging.log4j.Level
import org.apache.logging.log4j.LogManager
import org.apache.lucene.search.TotalHits
import org.junit.Before
import org.mockito.Mockito
import org.mockito.Mockito.never
import org.mockito.Mockito.verify
import org.opensearch.OpenSearchStatusException
import org.opensearch.Version
import org.opensearch.action.DocWriteRequest
import org.opensearch.action.DocWriteResponse
import org.opensearch.action.bulk.BackoffPolicy
import org.opensearch.action.bulk.BulkItemResponse
import org.opensearch.action.bulk.BulkRequest
import org.opensearch.action.bulk.BulkResponse
import org.opensearch.action.delete.DeleteRequest
import org.opensearch.action.delete.DeleteResponse
import org.opensearch.action.get.GetRequest
import org.opensearch.action.get.GetResponse
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.index.IndexResponse
import org.opensearch.action.search.SearchRequest
import org.opensearch.action.search.SearchResponse
import org.opensearch.action.support.WriteRequest
import org.opensearch.action.update.UpdateRequest
import org.opensearch.action.update.UpdateResponse
import org.opensearch.alerting.alerts.AlertMover
import org.opensearch.alerting.core.lock.LockModel
import org.opensearch.alerting.core.lock.LockService
import org.opensearch.alerting.randomAlert
import org.opensearch.alerting.randomQueryLevelMonitor
import org.opensearch.alerting.randomWorkflow
import org.opensearch.cluster.ClusterState
import org.opensearch.cluster.node.DiscoveryNode
import org.opensearch.cluster.node.DiscoveryNodeRole
import org.opensearch.cluster.node.DiscoveryNodes
import org.opensearch.cluster.routing.IndexRoutingTable
import org.opensearch.cluster.routing.RoutingTable
import org.opensearch.cluster.routing.ShardRouting
import org.opensearch.cluster.routing.ShardRoutingState
import org.opensearch.cluster.routing.TestShardRouting
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.common.util.concurrent.ThreadContext
import org.opensearch.common.xcontent.XContentFactory
import org.opensearch.commons.alerting.model.Monitor
import org.opensearch.commons.alerting.model.ScheduledJob
import org.opensearch.core.action.ActionListener
import org.opensearch.core.common.bytes.BytesReference
import org.opensearch.core.index.Index
import org.opensearch.core.index.shard.ShardId
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.core.xcontent.ToXContent
import org.opensearch.index.IndexNotFoundException
import org.opensearch.index.engine.VersionConflictEngineException
import org.opensearch.index.query.BoolQueryBuilder
import org.opensearch.index.query.IdsQueryBuilder
import org.opensearch.index.query.RangeQueryBuilder
import org.opensearch.search.DocValueFormat
import org.opensearch.search.SearchHit
import org.opensearch.search.SearchHits
import org.opensearch.search.sort.FieldSortBuilder
import org.opensearch.search.sort.SortOrder
import org.opensearch.test.MockLogAppender
import org.opensearch.test.OpenSearchTestCase
import org.opensearch.threadpool.ThreadPool
import org.opensearch.transport.client.Client
import java.time.Instant
import org.mockito.Mockito.`when` as whenever

/**
 * Unit coverage for the cleanup task lifecycle: what gets recorded, what a work unit does with the lock it won, and what
 * happens when the task turns out not to apply or another node has already moved its cursor on.
 *
 * The lock is a real [LockService] driven through the mocked client rather than a test double, because the properties
 * being asserted -- that a node which loses the race does nothing, and that a work unit hands the lock back -- are
 * properties of that service's documents, not of this service's calls into it.
 */
class AlertCleanupServiceTests : OpenSearchTestCase() {

    private lateinit var client: Client
    private lateinit var clusterService: ClusterService
    private lateinit var lockService: LockService
    private lateinit var monitor: Monitor
    private lateinit var threadContext: ThreadContext

    /** The caller's user header as seen when each task write was dispatched; null means it had been stashed. */
    private val userSeenAtTaskWrite = mutableListOf<String?>()

    private val searchRequests = mutableListOf<SearchRequest>()
    private val getRequests = mutableListOf<GetRequest>()
    private val indexRequests = mutableListOf<IndexRequest>()
    private val updateRequests = mutableListOf<UpdateRequest>()
    private val deleteRequests = mutableListOf<DeleteRequest>()
    private val searchResponses = ArrayDeque<SearchResponse>()
    private val bulkResponses = ArrayDeque<BulkResponse>()

    /**
     * Stands in for the indices this service reads, keyed by index name, and written through by the index and delete
     * stubs so that a second work unit sees what the first one persisted.
     */
    private val documents = mutableMapOf<String, String>()

    /** Fails writes to the cleanup task index when set, standing in for a cursor another node has already advanced. */
    private var cursorWriteFailure: Exception? = null

    /** The lock index's routing, or null while it does not exist. Set to stand in for shards that are still recovering. */
    private var lockIndexRouting: IndexRoutingTable? = null

    /** Served in place of the next reads of the lock index, one per entry, for a lock index that cannot yet be read. */
    private val lockReadFailures = ArrayDeque<Exception>()

    /** Served in place of the next reads of the config index, one per entry, so a job's existence cannot be confirmed. */
    private val jobReadFailures = ArrayDeque<Exception>()

    /** Served in place of the next deletes from the cleanup task index, one per entry, for a task that was replaced. */
    private val taskDeleteFailures = ArrayDeque<Exception>()

    /** Served in place of the next searches, one per entry, ahead of any queued response. */
    private val searchFailures = ArrayDeque<Exception>()

    /** The shards of the cleanup task index. By default its primary is on this node, so the resume pass runs here. */
    private var taskIndexShards: List<ShardRouting> = emptyList()

    /** Deletes of cleanup tasks, as opposed to deletes of their lock documents. */
    private val taskDeletes get() = deleteRequests.filter { it.index() == AlertCleanupService.CLEANUP_TASK_INDEX }

    /** Deletes of cleanup lock documents. */
    private val lockDeletes get() = deleteRequests.filter { it.index() == LockService.LOCK_INDEX_NAME }

    /** Cursor writes only; the lock's own documents go through the same client. */
    private val cursorWrites get() = indexRequests.filter { it.index() == AlertCleanupService.CLEANUP_TASK_INDEX }

    /** One per attempt to acquire the cleanup lock, won or lost. */
    private val lockAttempts get() = getRequests.filter { it.index() == LockService.LOCK_INDEX_NAME }.map { it.id() }

    /** One per lock handed back; a release is an update that sets `released`. */
    private val lockReleases get() = updateRequests.filter { it.index() == LockService.LOCK_INDEX_NAME }

    @Before
    fun setup() {
        client = Mockito.mock(Client::class.java)
        clusterService = Mockito.mock(ClusterService::class.java)
        monitor = randomQueryLevelMonitor().copy(id = JOB_ID)
        threadContext = ThreadContext(Settings.EMPTY)
        val threadPool = Mockito.mock(ThreadPool::class.java)
        whenever(threadPool.threadContext).thenReturn(threadContext)
        whenever(client.threadPool()).thenReturn(threadPool)
        userSeenAtTaskWrite.clear()

        searchRequests.clear()
        getRequests.clear()
        indexRequests.clear()
        updateRequests.clear()
        deleteRequests.clear()
        searchResponses.clear()
        bulkResponses.clear()
        documents.clear()
        cursorWriteFailure = null
        lockIndexRouting = null
        lockReadFailures.clear()
        taskDeleteFailures.clear()
        searchFailures.clear()
        taskIndexShards = listOf(taskIndexPrimaryOn(dataNode))

        val routingTable = Mockito.mock(RoutingTable::class.java)
        whenever(routingTable.hasIndex(Mockito.anyString())).thenReturn(true)
        // Null means the lock index has not been created yet, which LockService handles itself.
        whenever(routingTable.index(Mockito.anyString())).thenAnswer { lockIndexRouting }
        whenever(routingTable.allShards(AlertCleanupService.CLEANUP_TASK_INDEX)).thenAnswer { taskIndexShards }
        val clusterState = Mockito.mock(ClusterState::class.java)
        whenever(clusterState.routingTable()).thenReturn(routingTable)
        whenever(clusterState.nodes).thenReturn(nodes())
        whenever(clusterService.state()).thenReturn(clusterState)
        whenever(clusterService.localNode()).thenReturn(dataNode)

        whenever(client.search(Mockito.any(SearchRequest::class.java), Mockito.any())).thenAnswer { invocation ->
            searchRequests.add(invocation.arguments[0] as SearchRequest)
            @Suppress("UNCHECKED_CAST")
            val listener = invocation.arguments[1] as ActionListener<SearchResponse>
            if (searchFailures.isNotEmpty()) {
                listener.onFailure(searchFailures.removeFirst())
            } else if (searchResponses.isEmpty()) {
                listener.onFailure(OpenSearchStatusException("no page queued", RestStatus.INTERNAL_SERVER_ERROR))
            } else {
                listener.onResponse(searchResponses.removeFirst())
            }
        }
        whenever(client.bulk(Mockito.any(BulkRequest::class.java), Mockito.any())).thenAnswer { invocation ->
            @Suppress("UNCHECKED_CAST")
            (invocation.arguments[1] as ActionListener<BulkResponse>).onResponse(bulkResponses.removeFirst())
        }
        whenever(client.get(Mockito.any(GetRequest::class.java), Mockito.any())).thenAnswer { invocation ->
            val request = invocation.arguments[0] as GetRequest
            getRequests.add(request)
            val index = request.index() ?: ""
            @Suppress("UNCHECKED_CAST")
            val listener = invocation.arguments[1] as ActionListener<GetResponse>
            if (index == LockService.LOCK_INDEX_NAME && lockReadFailures.isNotEmpty()) {
                listener.onFailure(lockReadFailures.removeFirst())
            } else if (index == ScheduledJob.SCHEDULED_JOBS_INDEX && jobReadFailures.isNotEmpty()) {
                listener.onFailure(jobReadFailures.removeFirst())
            } else {
                listener.onResponse(getResponse(documents[index]))
            }
        }
        whenever(client.index(Mockito.any(IndexRequest::class.java), Mockito.any())).thenAnswer { invocation ->
            val request = invocation.arguments[0] as IndexRequest
            indexRequests.add(request)
            if (request.index() == AlertCleanupService.CLEANUP_TASK_INDEX) userSeenAtTaskWrite.add(threadContext.getHeader(USER_HEADER))
            @Suppress("UNCHECKED_CAST")
            val listener = invocation.arguments[1] as ActionListener<IndexResponse>
            val failure = cursorWriteFailure
            if (failure != null && request.index() == AlertCleanupService.CLEANUP_TASK_INDEX) {
                listener.onFailure(failure)
            } else {
                val index: String = request.index()
                documents[index] = request.source().utf8ToString()
                listener.onResponse(IndexResponse(SHARD_ID, request.id(), SEQ_NO, PRIMARY_TERM, 1L, true))
            }
        }
        whenever(client.update(Mockito.any(UpdateRequest::class.java), Mockito.any())).thenAnswer { invocation ->
            val request = invocation.arguments[0] as UpdateRequest
            updateRequests.add(request)
            // A release rewrites the lock document, so the next acquisition must see it as released.
            val index: String = request.index()
            documents[index] = request.doc().source().utf8ToString()
            @Suppress("UNCHECKED_CAST")
            val listener = invocation.arguments[1] as ActionListener<UpdateResponse>
            listener.onResponse(UpdateResponse(SHARD_ID, request.id(), SEQ_NO, PRIMARY_TERM, 2L, DocWriteResponse.Result.UPDATED))
        }
        whenever(client.delete(Mockito.any(DeleteRequest::class.java), Mockito.any())).thenAnswer { invocation ->
            val request = invocation.arguments[0] as DeleteRequest
            deleteRequests.add(request)
            val index: String = request.index()
            @Suppress("UNCHECKED_CAST")
            val listener = invocation.arguments[1] as ActionListener<DeleteResponse>
            if (index == AlertCleanupService.CLEANUP_TASK_INDEX && taskDeleteFailures.isNotEmpty()) {
                listener.onFailure(taskDeleteFailures.removeFirst())
            } else {
                documents.remove(index)
                listener.onResponse(DeleteResponse(SHARD_ID, request.id(), SEQ_NO, PRIMARY_TERM, 2L, true))
            }
        }

        lockService = LockService(client, clusterService)
        AlertCleanupService.initialize(client, clusterService, lockService, NamedXContentRegistry.EMPTY)
        // The service is a singleton, so its settings-driven state has to be reset for each test.
        AlertCleanupService.multiTenancyEnabled = false
        // A retried work unit would otherwise sleep for real between attempts.
        AlertCleanupService.retryPolicy = BackoffPolicy.noBackoff()
        AlertCleanupService.resumeCursor = null
        AlertCleanupService.resumeInFlight.set(false)
    }

    fun `test nothing is recorded for a monitor with no alerts to move`() {
        // Most deletes have no alerts to move at all; recording a task for each would churn the task index, and the lock
        // index behind it, with documents created only to be drained empty and removed again.
        searchResponses.add(countResponse(0L))

        val task = runBlocking {
            AlertCleanupService.recordMonitorCleanupTask(monitor, survivingTriggerIds = emptyList(), jobDeleted = true)
        }

        assertNull(task)
        assertTrue(cursorWrites.isEmpty())
    }

    fun `test a recorded task carries the monitor's own alert indices and the reason for the cleanup`() {
        searchResponses.add(countResponse(250L))

        val task = runBlocking {
            AlertCleanupService.recordMonitorCleanupTask(monitor, survivingTriggerIds = listOf("kept"), jobDeleted = false)
        }

        assertNotNull(task)
        val request = cursorWrites.single()
        assertEquals(AlertCleanupTask.taskId(monitor.id, CleanupScope.MONITOR), request.id())
        val source = request.source().utf8ToString()
        // The post-delete hook is handed an id and nothing else, so a monitor with custom alert indices can only be
        // cleaned up if the indices are captured here, while the monitor object is still in hand.
        assertTrue(source, source.contains("\"alert_index\":\"${monitor.dataSources.alertsIndex}\""))
        assertTrue(source, source.contains("\"job_deleted\":false"))
        assertTrue(source, source.contains("\"surviving_trigger_ids\":[\"kept\"]"))
    }

    fun `test a stale trigger-removal task is removed once nothing it owed is left`() {
        // Trigger T was removed (task: surviving=[A]) and then re-added with the same id while that task was still
        // outstanding. Left in place, the old task would move T's new ACTIVE alerts into history as DELETED.
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = false, survivingTriggerIds = listOf("A"))
        searchResponses.add(countResponse(0L))

        val task = runBlocking {
            AlertCleanupService.recordMonitorCleanupTask(monitor, survivingTriggerIds = listOf("A", "T"), jobDeleted = false)
        }

        assertNull(task)
        val delete = taskDeletes.single()
        assertEquals(TASK_ID, delete.id())
        assertEquals("The removal must not race a newer save", SEQ_NO, delete.ifSeqNo())
    }

    fun `test a zero count on delete leaves any recorded task alone`() {
        // Only a trigger-removal task can go stale this way; a delete's own task is the one the drain needs.
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)
        searchResponses.add(countResponse(0L))

        runBlocking { AlertCleanupService.recordMonitorCleanupTask(monitor, survivingTriggerIds = emptyList(), jobDeleted = true) }

        assertTrue(taskDeletes.isEmpty())
    }

    fun `test the task is written as the plugin, not as the user who deleted the monitor`() {
        // The delete API restores the caller's context before deleting, and a user with an alerting_full_access-style
        // role can neither count the alert index nor write the task index. Recorded as that user, the task is silently
        // dropped and a monitor with custom alert indices keeps its alerts ACTIVE forever.
        searchResponses.add(countResponse(5L))
        threadContext.putHeader(USER_HEADER, "alerting-full-access-user")

        runBlocking { AlertCleanupService.recordMonitorCleanupTask(monitor, survivingTriggerIds = emptyList(), jobDeleted = true) }

        assertEquals("The task write must be dispatched with the caller stashed", listOf<String?>(null), userSeenAtTaskWrite)
        assertEquals(
            "The caller's context must be back once the call returns",
            "alerting-full-access-user",
            threadContext.getHeader(USER_HEADER)
        )
    }

    fun `test nothing is recorded when multi-tenancy is enabled`() {
        AlertCleanupService.multiTenancyEnabled = true

        val task = runBlocking {
            AlertCleanupService.recordMonitorCleanupTask(monitor, survivingTriggerIds = emptyList(), jobDeleted = true)
        }

        assertNull(task)
        verify(client, never()).search(Mockito.any(SearchRequest::class.java), Mockito.any())
        verify(client, never()).index(Mockito.any(IndexRequest::class.java), Mockito.any())
    }

    fun `test a node that loses the race for the lock does nothing`() {
        // This is the normal outcome for every recipient of an announcement but one.
        documents[LockService.LOCK_INDEX_NAME] = heldLockJson()
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)

        runBlocking { AlertCleanupService.runTask(TASK_ID) }

        assertEquals(listOf(LockModel.generateLockId(TASK_ID)), lockAttempts)
        assertTrue("A node that lost the race must not drain", searchRequests.isEmpty())
        verify(client, never()).bulk(Mockito.any(BulkRequest::class.java), Mockito.any())
        assertTrue("A lock that was never won must not be released", lockReleases.isEmpty())
    }

    fun `test an id that owes no cleanup never touches the lock index`() {
        // A delete notification carries ids that owe nothing: a monitor's metadata document is deleted from the same
        // config index, both scopes are offered for every delete, and a job whose alerts were all closed never had a
        // task recorded. Asking for a lock for each of those would fill the lock index with documents for no work.
        runBlocking { AlertCleanupService.runTask(AlertCleanupTask.taskId("$JOB_ID-metadata", CleanupScope.MONITOR)) }

        assertTrue("No task exists, so no lock may be asked for", lockAttempts.isEmpty())
        assertTrue(indexRequests.isEmpty())
        assertTrue(searchRequests.isEmpty())
    }

    fun `test a lock index whose shards are still recovering is not asked for a lock`() {
        // The lock index is created by whichever node first needs a lock, so its peers routinely arrive while the shards
        // are recovering. A read against a recovering shard fails with a 503 that looks exactly like a lost race, so the
        // cleanup would be abandoned by every node that did not create the index.
        val recovering = Mockito.mock(IndexRoutingTable::class.java)
        whenever(recovering.allPrimaryShardsActive()).thenReturn(false)
        lockIndexRouting = recovering
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)

        runBlocking { AlertCleanupService.runTask(TASK_ID) }

        assertTrue("The lock must not be read while its shards cannot serve a read", lockAttempts.isEmpty())
        assertTrue("Nothing may be drained without the lock", searchRequests.isEmpty())
    }

    fun `test a task whose job still exists is discarded without touching any alert`() {
        // The task is written before the job document is removed, so a failure in between leaves a task naming a job
        // that is still live. Draining it would move a live monitor's alerts into history.
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)
        documents[ScheduledJob.SCHEDULED_JOBS_INDEX] = """{"monitor":{}}"""

        runBlocking { AlertCleanupService.runTask(TASK_ID) }

        assertEquals(listOf(TASK_ID), taskDeletes.map { it.id() })
        verify(client, never()).search(Mockito.any(SearchRequest::class.java), Mockito.any())
        verify(client, never()).bulk(Mockito.any(BulkRequest::class.java), Mockito.any())
    }

    fun `test a task recorded moments ago is kept even though its job is still there`() {
        // The task is written before the job document is removed, so for a short window every task names a live job.
        // Discarding on that evidence would leave the committed delete with no cleanup record at all -- the one failure
        // the write-first ordering exists to prevent, and the one nothing else can discover.
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true, createdAt = Instant.now())
        documents[ScheduledJob.SCHEDULED_JOBS_INDEX] = """{"monitor":{}}"""

        runBlocking { AlertCleanupService.runTask(TASK_ID) }

        assertTrue("A task inside the grace period must survive", taskDeletes.isEmpty())
        verify(client, never()).bulk(Mockito.any(BulkRequest::class.java), Mockito.any())
    }

    fun `test a task is kept when the config index cannot say whether the job is gone`() {
        // A 503 from a recovering config index says nothing about whether the job is there, so the task must not be
        // removed on the strength of it.
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)
        jobReadFailures.add(OpenSearchStatusException("shard is recovering", RestStatus.SERVICE_UNAVAILABLE))

        runBlocking { AlertCleanupService.runTask(TASK_ID) }

        assertTrue("An unreadable job must not cost the cleanup task", taskDeletes.isEmpty())
        verify(client, never()).bulk(Mockito.any(BulkRequest::class.java), Mockito.any())
    }

    fun `test a completed task is removed`() {
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)
        searchResponses.add(emptyPage())

        runBlocking { AlertCleanupService.runTask(TASK_ID) }

        assertEquals(listOf(TASK_ID), taskDeletes.map { it.id() })
        assertEquals("The lock must be handed back, not left to expire", 1, lockReleases.size)
        // Releasing only marks the lock released, so a completed task must also remove its lock document.
        assertEquals(listOf(LockModel.generateLockId(TASK_ID)), lockDeletes.map { it.id() })
        verify(client, never()).bulk(Mockito.any(BulkRequest::class.java), Mockito.any())
    }

    fun `test a completed task is removed only if it is still the version that was drained`() {
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)
        searchResponses.add(emptyPage())

        runBlocking { AlertCleanupService.runTask(TASK_ID) }

        // The task id is per job and scope, so a later save overwrites it with a newer task; an unguarded delete at the
        // end of the old range would remove that newer task and its alerts would never be moved.
        val delete = taskDeletes.single()
        assertEquals(SEQ_NO, delete.ifSeqNo())
        assertEquals(PRIMARY_TERM, delete.ifPrimaryTerm())
    }

    fun `test a task replaced during its drain is drained again rather than removed`() {
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)
        // The first delete loses to a newer task written over the same id; the second unit drains that task.
        taskDeleteFailures.add(VersionConflictEngineException(SHARD_ID, TASK_ID, "replaced"))
        searchResponses.add(emptyPage())
        searchResponses.add(emptyPage())

        runBlocking { AlertCleanupService.runTask(TASK_ID) }

        assertEquals("The newer task must get its own work unit", 2, lockAttempts.size)
        assertEquals("Both units drained the task they read", 2, searchRequests.size)
        assertEquals("Only the newer task's delete succeeded, so only its lock is removed", 1, lockDeletes.size)
    }

    fun `test a lock that cannot be read yet is retried rather than treated as a lost race`() {
        // A 503 from a lock index whose shards are still recovering is what every peer of the node that created that
        // index gets. It is indistinguishable from a held lock at the call site, so treating it as a lost race would
        // leave a task that no node is draining until the next resume pass came round.
        AlertCleanupService.retryPolicy = BackoffPolicy.constantBackoff(TimeValue.ZERO, 1)
        lockReadFailures.add(OpenSearchStatusException("shard is recovering", RestStatus.SERVICE_UNAVAILABLE))
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)
        searchResponses.add(emptyPage())

        runBlocking { AlertCleanupService.runTask(TASK_ID) }

        assertEquals("The lock must be asked for again after a retriable failure", 2, lockAttempts.size)
        assertEquals("The task must be drained by the node that retried", listOf(TASK_ID), taskDeletes.map { it.id() })
    }

    fun `test the advanced cursor is written back guarded on the version the task was read at`() {
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)
        // Exactly enough pages for one work unit, so the drain stops with the range beyond them still to do.
        repeat(AlertMover.MAX_PAGES_PER_WORK_UNIT) { page ->
            searchResponses.add(pageOf(seqNo = page.toLong()))
            bulkResponses.add(bulkResponse())
            bulkResponses.add(bulkResponse())
        }

        runBlocking { AlertCleanupService.runTask(TASK_ID) }

        // The next unit finds no page queued and records a failed attempt, so only the first write is this unit's.
        val cursorWrite = cursorWrites.first()
        // Moving alerts is idempotent, but advancing the cursor is not: a holder whose lock was taken over must not be
        // able to write a stale cursor over a newer one, or the range in between is never drained.
        assertEquals(SEQ_NO, cursorWrite.ifSeqNo())
        assertEquals(PRIMARY_TERM, cursorWrite.ifPrimaryTerm())
        val source = cursorWrite.source().utf8ToString()
        val lastSeqNoMoved = AlertMover.MAX_PAGES_PER_WORK_UNIT - 1
        assertTrue(source, source.contains("\"cursor\":$lastSeqNoMoved"))
        assertTrue(source, source.contains("\"moved_count\":${AlertMover.MAX_PAGES_PER_WORK_UNIT}"))
        assertTrue("A task with work left must survive the work unit", taskDeletes.isEmpty())
        // Bounded units are what keep a drain inside the lock's five-minute expiry, so the lock must go back between
        // them rather than being held for the whole backlog.
        assertTrue("Each work unit takes the lock and hands it back", lockReleases.size >= 1)
    }

    fun `test the task is yielded when another node has already advanced its cursor`() {
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)
        repeat(AlertMover.MAX_PAGES_PER_WORK_UNIT) { page ->
            searchResponses.add(pageOf(seqNo = page.toLong()))
            bulkResponses.add(bulkResponse())
            bulkResponses.add(bulkResponse())
        }
        cursorWriteFailure = VersionConflictEngineException(SHARD_ID, TASK_ID, "already advanced")

        runBlocking { AlertCleanupService.runTask(TASK_ID) }

        // The lock is free here, so a node that ignored the conflict would happily re-acquire and re-drain the same
        // range from a cursor the new owner has already moved past.
        assertEquals("The task must be handed back after the conflict", 1, lockAttempts.size)
        assertEquals(1, lockReleases.size)
        assertTrue("The task must be left in place for its new owner", deleteRequests.isEmpty())
    }

    fun `test the lock is released even when the work unit fails`() {
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)
        // No page is queued, so the drain's first search fails with a status the retry policy does not retry.

        runBlocking { AlertCleanupService.runTask(TASK_ID) }

        // A held lock is only handed on after five minutes, so failing to release one delays every other node's attempt
        // at the task by that much.
        assertEquals(1, lockReleases.size)
        val released = lockReleases.single().doc().source().utf8ToString()
        assertTrue(released, released.contains("\"released\":true"))
        assertTrue("A task that could not be drained must survive", taskDeletes.isEmpty())
        assertTrue("The lock of a task that is still outstanding must be kept", lockDeletes.isEmpty())
    }

    fun `test only data nodes are addressed for cleanup`() {
        // A paginated search plus two bulk operations per page is data-plane work, and a dedicated cluster manager
        // node's stability is what the cluster's ability to apply state depends on.
        assertEquals(listOf(dataNode.id), AlertCleanupService.nodeIdsForCleanup().toList())
    }

    fun `test nothing is announced when multi-tenancy is enabled`() {
        AlertCleanupService.multiTenancyEnabled = true

        AlertCleanupService.announce(JOB_ID)

        verify(clusterService, never()).state()
    }

    fun `test the resume pass does not run on a node that holds no data`() {
        whenever(clusterService.localNode()).thenReturn(clusterManagerNode)

        runBlocking { AlertCleanupService.resumeAbandonedTasks() }

        verify(client, never()).search(Mockito.any(SearchRequest::class.java), Mockito.any())
    }

    fun `test the resume pass offers every outstanding task to the cluster`() {
        val workflowTaskId = AlertCleanupTask.taskId("workflow-9", CleanupScope.WORKFLOW)
        searchResponses.add(taskListResponse(listOf(TASK_ID, workflowTaskId)))
        // Every lock is held elsewhere, so the pass only has to prove that it found both tasks and offered both.
        documents[LockService.LOCK_INDEX_NAME] = heldLockJson()
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)

        runBlocking { AlertCleanupService.resumeAbandonedTasks() }

        // Reading the task index is the whole of the discovery mechanism: nothing here infers orphanhood from alerts.
        assertEquals(AlertCleanupService.CLEANUP_TASK_INDEX, searchRequests.single().indices().single())
        assertEquals(
            listOf(LockModel.generateLockId(TASK_ID), LockModel.generateLockId(workflowTaskId)),
            lockAttempts
        )
    }

    fun `test the resume pass takes the oldest tasks first`() {
        // One pass is bounded, so a backlog larger than the bound is worked through over several passes. Without an
        // explicit order the same arbitrary subset can come back every time while the rest of the backlog never runs.
        searchResponses.add(taskListResponse(listOf(TASK_ID)))
        documents[LockService.LOCK_INDEX_NAME] = heldLockJson()
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)

        runBlocking { AlertCleanupService.resumeAbandonedTasks() }

        val sorts = searchRequests.single().source().sorts()
        assertEquals("The pass must impose an order on the backlog", 1, sorts?.size)
        val sort = sorts!!.single() as FieldSortBuilder
        assertEquals(AlertCleanupTask.CREATED_AT_FIELD, sort.fieldName)
        assertEquals(SortOrder.ASC, sort.order())
        assertEquals(AlertCleanupService.MAX_TASKS_PER_RESUME, searchRequests.single().source().size())
    }

    fun `test a resume pass does not start while another is still running on the node`() {
        AlertCleanupService.resumeInFlight.set(true)

        runBlocking { AlertCleanupService.resumeAbandonedTasks() }

        verify(client, never()).search(Mockito.any(SearchRequest::class.java), Mockito.any())
    }

    fun `test a resume pass hands the node back once it has finished`() {
        searchResponses.add(taskListResponse(emptyList<String>()))

        runBlocking { AlertCleanupService.resumeAbandonedTasks() }

        assertFalse("A finished pass must not block the next one", AlertCleanupService.resumeInFlight.get())
    }

    fun `test a delete without the job object reports the task the delete API already recorded`() {
        // The post-delete hook announces only when this returns something, so a task recorded by the delete API must be
        // reported even though nothing new is written here.
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)

        val tasks = runBlocking { AlertCleanupService.recordFallbackCleanupTasks(JOB_ID) }

        assertTrue("One task per scope is found", tasks.isNotEmpty())
        assertTrue("An existing task must not be overwritten", cursorWrites.isEmpty())
    }

    fun `test a delete that owes nothing reports no task so nothing is announced`() {
        // Both scopes count zero alerts, which is the common case for a metadata document or an alert-free job.
        searchResponses.add(countResponse(0L))
        searchResponses.add(countResponse(0L))

        val tasks = runBlocking { AlertCleanupService.recordFallbackCleanupTasks("$JOB_ID-metadata") }

        assertTrue(tasks.isEmpty())
    }

    fun `test the resume pass carries on past a full page of tasks that keep failing`() {
        // A task that cannot finish keeps its created_at, so once a full pass worth of them is stuck, a pass that always
        // started from the oldest task would never reach a newer one whose announcement was lost.
        val fullPage = (0 until AlertCleanupService.MAX_TASKS_PER_RESUME).map { "task-$it" to 1_000L + it }.toMutableList()
        // The last two share a created_at, which a range on created_at alone could not tell apart.
        fullPage[fullPage.size - 2] = "task-98" to 1_099L
        searchResponses.add(timedTaskListResponse(fullPage))
        searchResponses.add(timedTaskListResponse(listOf("task-newer" to 2_000L)))
        searchResponses.add(timedTaskListResponse(emptyList()))
        documents[LockService.LOCK_INDEX_NAME] = heldLockJson()
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)

        runBlocking { repeat(3) { AlertCleanupService.resumeAbandonedTasks() } }

        val second = searchRequests[1].source().query() as BoolQueryBuilder
        assertEquals(1_099L, (second.filter().single() as RangeQueryBuilder).from())
        assertEquals(setOf("task-98", "task-99"), (second.mustNot().single() as IdsQueryBuilder).ids())
        assertTrue(
            "A short page means the backlog was covered, so the next pass starts from the oldest task again",
            (searchRequests[2].source().query() as BoolQueryBuilder).filter().isEmpty()
        )
    }

    fun `test the resume pass runs only on the node that holds the task index primary`() {
        // Every data node schedules the pass. Run on all of them, each would read every outstanding task and its lock,
        // and lose the race on nearly all of them: data nodes x backlog reads per interval, for no extra progress.
        taskIndexShards = listOf(taskIndexPrimaryOn(clusterManagerNode), taskIndexReplicaOn(dataNode))
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)

        runBlocking { AlertCleanupService.resumeAbandonedTasks() }

        verify(client, never()).search(Mockito.any(SearchRequest::class.java), Mockito.any())
        assertTrue(lockAttempts.isEmpty())
    }

    fun `test an alert that fails to copy in an unfinished unit is retried rather than skipped`() {
        // Chunk 1 moves 19 of its 20 pages; the alert at seq 0 is rejected with a 429. Advancing the cursor past it would
        // leave it ACTIVE for good once a later unit reached the end of the range cleanly.
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)
        searchResponses.add(pageOf(seqNo = 0L))
        bulkResponses.add(failedBulkResponse(RestStatus.TOO_MANY_REQUESTS))
        (1 until AlertMover.MAX_PAGES_PER_WORK_UNIT).forEach { page ->
            searchResponses.add(pageOf(seqNo = page.toLong()))
            bulkResponses.add(bulkResponse())
            bulkResponses.add(bulkResponse())
        }
        // The next unit starts again just before the failed alert, moves it, and finds nothing after it.
        searchResponses.add(pageOf(seqNo = 0L))
        bulkResponses.add(bulkResponse())
        bulkResponses.add(bulkResponse())
        searchResponses.add(emptyPage())

        expectServiceLog(Level.WARN, "*failed to move some alerts*") { runBlocking { AlertCleanupService.runTask(TASK_ID) } }

        val rewound = cursorWrites.first().source().utf8ToString()
        assertTrue("The cursor must stop just before the failed alert", rewound.contains("\"cursor\":-1"))
        assertTrue(rewound, rewound.contains("\"failed_attempts\":0"))
        assertEquals("The failed alert must be searched for again", AlertMover.MAX_PAGES_PER_WORK_UNIT + 2, searchRequests.size)
        assertEquals(listOf(TASK_ID), taskDeletes.map { it.id() })
    }

    fun `test a range that can never be moved is given up after a bounded number of attempts`() {
        // Every copy is rejected with a 400 (a mapping conflict in the history index, say). Without a bound the task
        // stays forever and every resume pass re-reads and re-copies the same range.
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)

        repeat(AlertCleanupService.MAX_FAILED_ATTEMPTS) { attempt ->
            assertTrue("Given up after only $attempt attempt(s)", taskDeletes.isEmpty())
            searchResponses.add(pageOf(seqNo = 0L))
            searchResponses.add(emptyPage())
            bulkResponses.add(failedBulkResponse(RestStatus.BAD_REQUEST))
            runBlocking { AlertCleanupService.runTask(TASK_ID) }
        }

        assertEquals("The task must be given up on, not retried forever", listOf(TASK_ID), taskDeletes.map { it.id() })
        val attempts = cursorWrites.map { Regex("\"failed_attempts\":(\\d+)").find(it.source().utf8ToString())!!.groupValues[1].toInt() }
        assertEquals("Each failed unit is counted and persisted", (1 until AlertCleanupService.MAX_FAILED_ATTEMPTS).toList(), attempts)
    }

    fun `test a failure that leaves nothing to rewind to is counted towards giving up`() {
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)

        repeat(AlertCleanupService.MAX_FAILED_ATTEMPTS) {
            searchFailures.add(OpenSearchStatusException("search failed", RestStatus.INTERNAL_SERVER_ERROR))
            runBlocking { AlertCleanupService.runTask(TASK_ID) }
        }

        assertEquals(listOf(TASK_ID), taskDeletes.map { it.id() })
    }

    fun `test a task whose alert index no longer exists is removed`() {
        // The index and every alert in it are gone. A 404 is not retried, so without this the task would fail on every
        // resume pass forever.
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(jobDeleted = true)
        searchFailures.add(IndexNotFoundException("alerts"))

        runBlocking { AlertCleanupService.runTask(TASK_ID) }

        assertEquals(listOf(TASK_ID), taskDeletes.map { it.id() })
        verify(client, never()).bulk(Mockito.any(BulkRequest::class.java), Mockito.any())
    }

    fun `test a workflow delete drains the alerts its kept delegates raised in it`() {
        // With deleteDelegateMonitors=false a delegate survives, but the alerts it raised during the workflow's runs are
        // only ever loaded with the workflow id, while the workflow runs. Nothing else would move them.
        val taskId = AlertCleanupTask.taskId(WORKFLOW_ID, CleanupScope.WORKFLOW)
        documents[AlertCleanupService.CLEANUP_TASK_INDEX] = taskJson(
            jobDeleted = true,
            jobId = WORKFLOW_ID,
            scope = CleanupScope.WORKFLOW,
            delegateMonitorIds = listOf(DELEGATE_ID)
        )
        searchResponses.add(emptyPage()) // No chained alerts left.
        searchResponses.add(pageOf(seqNo = 0L))
        bulkResponses.add(bulkResponse())
        bulkResponses.add(bulkResponse())
        searchResponses.add(emptyPage())

        runBlocking { AlertCleanupService.runTask(taskId) }

        // The delegate's alerts are routed by its own id, not the workflow's.
        assertEquals(listOf(WORKFLOW_ID, DELEGATE_ID, DELEGATE_ID), searchRequests.map { it.routing() })
        val advanced = cursorWrites.single().source().utf8ToString()
        assertTrue(advanced, advanced.contains("\"phase\":1"))
        assertTrue("The cursor of one phase means nothing in the next", advanced.contains("\"cursor\":-1"))
        assertEquals(listOf(taskId), taskDeletes.map { it.id() })
    }

    fun `test a workflow delete owes a cleanup when only its kept delegates have alerts`() {
        val workflow = randomWorkflow(monitorIds = listOf(DELEGATE_ID)).copy(id = WORKFLOW_ID)
        searchResponses.add(countResponse(0L)) // Chained alerts.
        searchResponses.add(countResponse(5L)) // The delegate's alerts from the workflow's runs.

        val task = runBlocking {
            AlertCleanupService.recordWorkflowCleanupTask(
                workflow,
                survivingTriggerIds = emptyList(),
                jobDeleted = true,
                keptDelegateMonitorIds = listOf(DELEGATE_ID)
            )
        }

        assertNotNull("A zero count for the chained alerts alone must not drop the delegates' cleanup", task)
        assertEquals(listOf(DELEGATE_ID), task!!.delegateMonitorIds)
        assertEquals(listOf(WORKFLOW_ID, DELEGATE_ID), searchRequests.map { it.routing() })
    }

    fun `test a workflow save never drains its delegates' alerts`() {
        // The delegates are still running in the workflow, so their alerts are live.
        val workflow = randomWorkflow(monitorIds = listOf(DELEGATE_ID)).copy(id = WORKFLOW_ID)
        searchResponses.add(countResponse(5L))

        val task = runBlocking {
            AlertCleanupService.recordWorkflowCleanupTask(
                workflow,
                survivingTriggerIds = listOf("kept"),
                jobDeleted = false,
                keptDelegateMonitorIds = listOf(DELEGATE_ID)
            )
        }

        assertEquals(emptyList<String>(), task!!.delegateMonitorIds)
    }

    fun `test the task writes do not force a refresh`() {
        // Every read of a task is a realtime GET, and the task write sits on the delete API's synchronous path.
        searchResponses.add(countResponse(5L))

        runBlocking { AlertCleanupService.recordMonitorCleanupTask(monitor, survivingTriggerIds = emptyList(), jobDeleted = true) }

        assertEquals(WriteRequest.RefreshPolicy.NONE, cursorWrites.single().refreshPolicy)
    }

    private fun expectServiceLog(level: Level, message: String, block: () -> Unit) {
        val logger = AlertCleanupService::class.java.name
        MockLogAppender.createForLoggers(LogManager.getLogger(logger)).use { appender ->
            appender.addExpectation(MockLogAppender.SeenEventExpectation("cleanup log", logger, level, message))
            block()
            appender.assertAllExpectationsMatched()
        }
    }

    private fun taskIndexPrimaryOn(node: DiscoveryNode): ShardRouting =
        TestShardRouting.newShardRouting(TASK_INDEX_SHARD, node.id, true, ShardRoutingState.STARTED)

    private fun taskIndexReplicaOn(node: DiscoveryNode): ShardRouting =
        TestShardRouting.newShardRouting(TASK_INDEX_SHARD, node.id, false, ShardRoutingState.STARTED)

    private fun failedBulkResponse(status: RestStatus): BulkResponse = BulkResponse(
        arrayOf(
            BulkItemResponse(
                0,
                DocWriteRequest.OpType.INDEX,
                BulkItemResponse.Failure("history-write", "alert-0", OpenSearchStatusException("rejected", status), status)
            )
        ),
        1L
    )

    private fun taskJson(
        jobDeleted: Boolean,
        createdAt: Instant = Instant.ofEpochMilli(1_700_000_000_000L),
        survivingTriggerIds: List<String> = emptyList(),
        jobId: String = JOB_ID,
        scope: CleanupScope = CleanupScope.MONITOR,
        delegateMonitorIds: List<String> = emptyList(),
    ): String {
        val task = AlertCleanupTask(
            jobId = jobId,
            scope = scope,
            alertIndex = "alerts",
            alertHistoryIndex = "history-write",
            survivingTriggerIds = survivingTriggerIds,
            jobDeleted = jobDeleted,
            delegateMonitorIds = delegateMonitorIds,
            createdAt = createdAt
        )
        return BytesReference.bytes(task.toXContent(XContentFactory.jsonBuilder(), ToXContent.EMPTY_PARAMS)).utf8ToString()
    }

    /** A lock taken a moment ago and not released, which is what a node still working on a task leaves behind. */
    private fun heldLockJson(): String {
        val held = LockModel(TASK_ID, Instant.now(), false)
        return BytesReference.bytes(held.toXContent(XContentFactory.jsonBuilder(), ToXContent.EMPTY_PARAMS)).utf8ToString()
    }

    private fun getResponse(source: String?): GetResponse {
        val response = Mockito.mock(GetResponse::class.java)
        whenever(response.isExists).thenReturn(source != null)
        whenever(response.sourceAsString).thenReturn(source)
        whenever(response.seqNo).thenReturn(SEQ_NO)
        whenever(response.primaryTerm).thenReturn(PRIMARY_TERM)
        return response
    }

    private fun countResponse(total: Long) =
        searchResponse(SearchHits(emptyArray(), TotalHits(total, TotalHits.Relation.EQUAL_TO), 1.0f))

    private fun emptyPage() = countResponse(0L)

    private fun pageOf(seqNo: Long): SearchResponse {
        val source = randomAlert(monitor).toXContentWithUser(XContentFactory.jsonBuilder())
        val hit = SearchHit(seqNo.toInt(), "alert-$seqNo", emptyMap(), emptyMap()).apply {
            version(1L)
            setSeqNo(seqNo)
            setPrimaryTerm(1L)
            sourceRef(BytesReference.bytes(source))
        }
        return searchResponse(SearchHits(arrayOf(hit), TotalHits(500L, TotalHits.Relation.EQUAL_TO), 1.0f))
    }

    private fun taskListResponse(taskIds: List<String>): SearchResponse =
        timedTaskListResponse(taskIds.mapIndexed { index, id -> id to index.toLong() })

    /** Task ids with the created_at each is sorted on, which the resume pass reads back from the sort values. */
    private fun timedTaskListResponse(tasks: List<Pair<String, Long>>): SearchResponse {
        val hits = tasks.mapIndexed { index, (id, createdAt) ->
            SearchHit(index, id, emptyMap(), emptyMap()).apply { sortValues(arrayOf(createdAt), arrayOf(DocValueFormat.RAW)) }
        }.toTypedArray()
        return searchResponse(SearchHits(hits, TotalHits(tasks.size.toLong(), TotalHits.Relation.EQUAL_TO), 1.0f))
    }

    private fun searchResponse(hits: SearchHits): SearchResponse {
        val response = Mockito.mock(SearchResponse::class.java)
        whenever(response.hits).thenReturn(hits)
        return response
    }

    private fun bulkResponse(): BulkResponse = BulkResponse(
        arrayOf(
            BulkItemResponse(
                0,
                DocWriteRequest.OpType.INDEX,
                IndexResponse(SHARD_ID, "alert-0", 1L, 1L, 1L, true)
            )
        ),
        1L
    )

    private fun nodes(): DiscoveryNodes = DiscoveryNodes.builder()
        .add(dataNode)
        .add(clusterManagerNode)
        .localNodeId(dataNode.id)
        .clusterManagerNodeId(clusterManagerNode.id)
        .build()

    companion object {
        private const val JOB_ID = "monitor-1"
        private const val WORKFLOW_ID = "workflow-1"
        private const val DELEGATE_ID = "delegate-1"
        private val TASK_INDEX_SHARD = ShardId(Index(AlertCleanupService.CLEANUP_TASK_INDEX, "uuid"), 0)
        private const val USER_HEADER = "test_user"
        private const val SEQ_NO = 7L
        private const val PRIMARY_TERM = 3L
        private val TASK_ID = AlertCleanupTask.taskId(JOB_ID, CleanupScope.MONITOR)
        private val SHARD_ID = ShardId(Index("alerts", "uuid"), 0)

        private val dataNode = DiscoveryNode(
            "data-node",
            "data-node-id",
            buildNewFakeTransportAddress(),
            emptyMap(),
            setOf(DiscoveryNodeRole.DATA_ROLE),
            Version.CURRENT
        )
        private val clusterManagerNode = DiscoveryNode(
            "cluster-manager",
            "cluster-manager-id",
            buildNewFakeTransportAddress(),
            emptyMap(),
            setOf(DiscoveryNodeRole.CLUSTER_MANAGER_ROLE),
            Version.CURRENT
        )
    }
}
