/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.alerts

import org.apache.logging.log4j.LogManager
import org.opensearch.OpenSearchStatusException
import org.opensearch.action.bulk.BulkRequest
import org.opensearch.action.bulk.BulkResponse
import org.opensearch.action.delete.DeleteRequest
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.search.SearchRequest
import org.opensearch.action.search.SearchResponse
import org.opensearch.alerting.cleanup.AlertCleanupTask
import org.opensearch.alerting.util.suspendUntilStashed
import org.opensearch.common.xcontent.LoggingDeprecationHandler
import org.opensearch.common.xcontent.XContentFactory
import org.opensearch.common.xcontent.XContentHelper
import org.opensearch.common.xcontent.XContentType
import org.opensearch.commons.alerting.model.Alert
import org.opensearch.core.common.bytes.BytesReference
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.core.xcontent.XContentParser
import org.opensearch.core.xcontent.XContentParserUtils
import org.opensearch.index.VersionType
import org.opensearch.search.builder.SearchSourceBuilder
import org.opensearch.search.sort.FieldSortBuilder
import org.opensearch.transport.client.Client

private val log = LogManager.getLogger(AlertMover::class.java)

/**
 * What one bounded work unit accomplished.
 *
 * [nextCursor] is `null` when the drain is complete and the task may be removed. Otherwise it is the cursor the next
 * work unit must resume from, and it is written back to the task document before the lock is released.
 */
data class AlertDrainResult(
    val nextCursor: Long?,
    val movedCount: Long,
    /** Alerts still matching the task's query at the start of this work unit, including those moved by it. */
    val remainingAtStart: Long,
    /**
     * Failures accumulated across the pages of this work unit, or `null`. Carries the failure's status so the caller's
     * `BackoffPolicy.retry` can engage on `TOO_MANY_REQUESTS`; the work unit is safe to re-run either way.
     */
    val failure: OpenSearchStatusException?,
    /**
     * The lowest `_seq_no` among the alerts that failed to copy or delete, or `null` if none did. The caller rewinds
     * the persisted cursor to just before it so that a later unit retries those alerts instead of skipping them.
     */
    val lowestFailedSeqNo: Long? = null,
) {
    val finished: Boolean get() = nextCursor == null
}

class AlertMover {
    companion object {
        /**
         * The number of alerts moved to the history index per round trip. [drainAlerts] pages within a work unit, so
         * this only bounds the size of each search/bulk pair.
         */
        const val MOVE_ALERTS_PAGE_SIZE = 100

        /**
         * Pages moved under a single lock acquisition before the cursor is persisted and the lock released.
         *
         * The cleanup lock is handed to any claimant once it is five minutes old and its holder has no way to refresh
         * it, so a work unit must finish comfortably inside that window. 20 pages is 2,000 alerts -- up to 20 searches
         * and 40 bulk calls, far short of five minutes, while still amortising the lock round trips over a backlog of
         * tens of thousands.
         */
        const val MAX_PAGES_PER_WORK_UNIT = 20

        /**
         * Moves up to [maxPages] pages of the alerts named by [task] into its history index as [Alert.State.DELETED],
         * resuming from [AlertCleanupTask.cursor].
         *
         * Pagination uses `search_after` on `_seq_no` (the same idiom as JobSweeper.sweepShard) rather than a plain
         * `size`, so the drain is bounded by neither the default search size of 10 nor `index.max_result_window`, does
         * not depend on the deletes from the previous page being visible to the next search, and -- because `_seq_no`
         * is a stable, strictly increasing document property -- can be stopped after any page and resumed later from
         * the same position by a different node.
         *
         * Failures from every page are accumulated and returned once at the end so that a single poison document does
         * not head-of-line block the remaining pages. Re-running a work unit is harmless: copies use
         * `VersionType.EXTERNAL_GTE` and successfully copied alerts are removed from the live index.
         */
        suspend fun drainAlerts(
            client: Client,
            task: AlertCleanupTask,
            maxPages: Int = MAX_PAGES_PER_WORK_UNIT,
        ): AlertDrainResult {
            val boolQuery = task.query()
            var searchAfter: Long? = task.cursor
            var remainingAtStart = -1L
            var movedCount = 0L
            var pages = 0
            val failureMessages = mutableListOf<String>()
            var retryCause: Throwable? = null
            var failureStatus: RestStatus? = null
            var lowestFailedSeqNo: Long? = null
            val seqNoById = mutableMapOf<String, Long>()

            fun recordFailures(response: BulkResponse, verb: String) {
                val failedItems = response.items.filter { it.isFailed }
                if (failedItems.isEmpty()) return
                failedItems.mapNotNull { seqNoById[it.id] }.minOrNull()?.let { lowest ->
                    lowestFailedSeqNo = minOf(lowest, lowestFailedSeqNo ?: lowest)
                }
                failureMessages.add("Failed to $verb alerts for [${task.taskId}]: ${response.buildFailureMessage()}")
                val throttled = failedItems.firstOrNull { it.status() == RestStatus.TOO_MANY_REQUESTS }
                if (throttled != null) {
                    // Prefer a throttling status/cause so the caller's retry policy engages.
                    retryCause = throttled.failure?.cause
                    failureStatus = RestStatus.TOO_MANY_REQUESTS
                } else if (failureStatus == null) {
                    failureStatus = failedItems.first().status()
                }
            }

            while (searchAfter != null && pages < maxPages) {
                pages++
                val activeAlertsQuery = SearchSourceBuilder.searchSource()
                    .query(boolQuery)
                    .version(true)
                    .seqNoAndPrimaryTerm(true)
                    .sort(FieldSortBuilder("_seq_no").unmappedType("long"))
                    .searchAfter(arrayOf(searchAfter))
                    .size(MOVE_ALERTS_PAGE_SIZE)
                    // Only the first page's total is used, as the count outstanding when the unit started.
                    .trackTotalHits(remainingAtStart < 0)

                val activeAlertsRequest = SearchRequest(task.alertIndex)
                    .routing(task.routing)
                    .source(activeAlertsQuery)
                val response: SearchResponse = client.suspendUntilStashed { search(activeAlertsRequest, it) }

                if (remainingAtStart < 0) remainingAtStart = response.hits.totalHits?.value ?: 0L

                val hits = response.hits.hits
                // Nothing left to move: the drain is complete.
                if (hits.isEmpty()) {
                    searchAfter = null
                    break
                }

                // Advance the cursor before doing any work so that a page whose documents all fail to copy cannot
                // cause an infinite loop within this unit. `_seq_no` is strictly increasing, so a non-advancing cursor
                // ends the drain.
                //
                // An alert that fails to copy or delete stays in the live index behind this cursor. It is not lost:
                // its `_seq_no` is reported as [AlertDrainResult.lowestFailedSeqNo], and the caller persists a cursor
                // rewound to just before it, so a later unit retries it. The number of retries is bounded and
                // persisted by the caller (AlertCleanupService.MAX_FAILED_ATTEMPTS), after which the alert is given up
                // on with an error log. A document that `Alert.parse` cannot read is skipped below for the same reason
                // without any retry, because it can never succeed.
                hits.forEach { seqNoById[it.id] = it.seqNo }
                val nextSearchAfter = hits.last().seqNo
                searchAfter = if (nextSearchAfter > searchAfter!!) nextSearchAfter else null

                val indexRequests = hits.mapNotNull { hit ->
                    // A document that cannot be parsed will never parse, so it is skipped rather than reported as a
                    // failure: a failure keeps the range for a retry that can never succeed, and a page made up only
                    // of such documents would never let the cursor be persisted. The skip is logged with the alert id.
                    val alert = try {
                        Alert.parse(alertContentParser(hit.sourceRef), hit.id, hit.version)
                    } catch (e: Exception) {
                        log.error("Skipping alert [${hit.id}] for [${task.taskId}]: its document cannot be parsed.", e)
                        return@mapNotNull null
                    }
                    IndexRequest(task.alertHistoryIndex)
                        .routing(task.routing)
                        .source(alert.copy(state = Alert.State.DELETED).toXContentWithUser(XContentFactory.jsonBuilder()))
                        .version(hit.version)
                        .versionType(VersionType.EXTERNAL_GTE)
                        .id(hit.id)
                }
                if (indexRequests.isEmpty()) continue
                val copyResponse: BulkResponse = client.suspendUntilStashed { bulk(BulkRequest().add(indexRequests), it) }
                recordFailures(copyResponse, "copy")

                val deleteRequests = copyResponse.items.filterNot { it.isFailed }.map {
                    DeleteRequest(task.alertIndex, it.id)
                        .routing(task.routing)
                        .version(it.version)
                        .versionType(VersionType.EXTERNAL_GTE)
                }
                if (deleteRequests.isEmpty()) continue

                val deleteResponse: BulkResponse = client.suspendUntilStashed { bulk(BulkRequest().add(deleteRequests), it) }
                recordFailures(deleteResponse, "delete")
                movedCount += deleteResponse.items.count { !it.isFailed }
            }

            log.info(
                "Moved $movedCount alert(s) from ${task.alertIndex} to ${task.alertHistoryIndex} for " +
                    "[${task.taskId}] in $pages page(s); ${if (searchAfter == null) "drain complete" else "resuming at $searchAfter"}."
            )

            return AlertDrainResult(
                nextCursor = searchAfter,
                movedCount = movedCount,
                remainingAtStart = if (remainingAtStart < 0) 0L else remainingAtStart,
                failure = if (failureMessages.isEmpty()) {
                    null
                } else {
                    OpenSearchStatusException(
                        failureMessages.joinToString("; "),
                        failureStatus ?: RestStatus.INTERNAL_SERVER_ERROR,
                        retryCause
                    )
                },
                lowestFailedSeqNo = lowestFailedSeqNo
            )
        }

        private fun alertContentParser(bytesReference: BytesReference): XContentParser {
            val xcp = XContentHelper.createParser(
                NamedXContentRegistry.EMPTY, LoggingDeprecationHandler.INSTANCE,
                bytesReference, XContentType.JSON
            )
            XContentParserUtils.ensureExpectedToken(XContentParser.Token.START_OBJECT, xcp.nextToken(), xcp)
            return xcp
        }
    }
}
