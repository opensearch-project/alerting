/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.cleanup

import org.opensearch.commons.alerting.model.Alert
import org.opensearch.core.xcontent.ToXContent
import org.opensearch.core.xcontent.ToXContentObject
import org.opensearch.core.xcontent.XContentBuilder
import org.opensearch.core.xcontent.XContentParser
import org.opensearch.core.xcontent.XContentParserUtils.ensureExpectedToken
import org.opensearch.index.query.BoolQueryBuilder
import org.opensearch.index.query.QueryBuilders
import org.opensearch.index.seqno.SequenceNumbers
import java.time.Instant

/**
 * Which family of alerts a task drains.
 *
 * A delete notification carries only a job id, and a monitor id and a workflow id are drawn from the same space, so
 * both scopes are recorded for every delete and each drains independently. A scope whose query matches nothing
 * finishes on its first work unit.
 */
enum class CleanupScope { MONITOR, WORKFLOW }

/**
 * A durable record of alerts that must be moved to the history index because the job (or trigger) that owned them no
 * longer exists.
 *
 * The task is what makes cleanup recoverable. It is written by the shard copy that acted as primary for the
 * delete/update, before any alert is touched, and removed only once the drain has finished. Any node that finds a task
 * whose lock has expired resumes it from [cursor] -- nothing has to inspect the alerts index and guess which alerts
 * look abandoned, because the task names the job exactly.
 */
data class AlertCleanupTask(
    val jobId: String,
    val scope: CleanupScope,
    val alertIndex: String,
    val alertHistoryIndex: String,
    /**
     * Triggers that still exist on the job. Alerts belonging to any *other* trigger are drained. Empty means the job
     * itself is gone (or has no triggers left), so every alert of the job is drained.
     */
    val survivingTriggerIds: List<String>,
    /**
     * Whether the job itself was deleted, as opposed to a trigger being removed from a job that survives.
     *
     * Recorded explicitly rather than inferred from an empty [survivingTriggerIds], which is also what removing a
     * monitor's last remaining trigger produces. It selects whether the drain confirms the job is gone before touching
     * anything -- see AlertCleanupService.applicabilityOf.
     */
    val jobDeleted: Boolean,
    /**
     * Delegate monitors that survive the deletion of the workflow this task names. Each one's alerts raised during that
     * workflow's runs (`workflow_id == jobId`, `monitor_id == delegate`) are drained after the workflow's chained alerts,
     * one [phase] per delegate. Nothing else revisits them: [org.opensearch.alerting.AlertService] loads them with the
     * workflow id only while that workflow runs. Empty for every other kind of task.
     */
    val delegateMonitorIds: List<String> = emptyList(),
    /**
     * What is being drained: `0` is the job's own alerts, and `i > 0` is the alerts of `delegateMonitorIds[i - 1]`.
     * Each phase is routed by a different id, so [cursor] -- a `_seq_no` -- is only meaningful within one phase and is
     * reset when the phase advances.
     */
    val phase: Int = 0,
    /** `_seq_no` of the last alert of the last completed page. `-1` means nothing has been drained yet. */
    val cursor: Long = NO_CURSOR,
    val movedCount: Long = 0L,
    val createdAt: Instant = Instant.now(),
    /**
     * Consecutive work units that ended with a failure and moved nothing. Bounds the retries of a range that can never
     * be moved -- see AlertCleanupService.MAX_FAILED_ATTEMPTS. Reset by any unit that makes progress.
     */
    val failedAttempts: Int = 0,
    /**
     * Version of the document this task was read from, used to guard the cursor write with
     * `setIfSeqNo`/`setIfPrimaryTerm`.
     *
     * Moving alerts is idempotent, but advancing the cursor is not: a holder that has lost the lock without noticing
     * must not be able to overwrite a takeover's cursor, because a cursor that jumps forward past a range that was
     * never drained reproduces the leak this whole mechanism exists to close. Not persisted.
     */
    val seqNo: Long = SequenceNumbers.UNASSIGNED_SEQ_NO,
    val primaryTerm: Long = SequenceNumbers.UNASSIGNED_PRIMARY_TERM,
) : ToXContentObject {

    /** Document id of this task, and the id the cleanup lock is keyed on. */
    val taskId: String get() = taskId(jobId, scope)

    /**
     * The routing of the alerts in the current [phase]: a job's own alerts are routed by the job id, and a delegate's
     * workflow-run alerts by the delegate's monitor id (AlertService.saveAlerts).
     */
    val routing: String get() = routingOf(phase)

    /** The number of phases this task drains, the job's own alerts included. */
    val phaseCount: Int get() = 1 + delegateMonitorIds.size

    /** This task moved on to its next phase, or `null` if the current phase is the last. */
    fun nextPhase(): AlertCleanupTask? =
        if (phase + 1 >= phaseCount) null else copy(phase = phase + 1, cursor = NO_CURSOR, failedAttempts = 0)

    /** The routing and query of every phase from the current one on, for counting what is still owed. */
    fun remainingPhases(): List<Pair<String, BoolQueryBuilder>> = (phase until phaseCount).map { routingOf(it) to queryOf(it) }

    /** The alerts the current [phase] is responsible for. */
    fun query(): BoolQueryBuilder = queryOf(phase)

    private fun routingOf(phase: Int): String = if (phase == 0) jobId else delegateMonitorIds[phase - 1]

    /**
     * For [CleanupScope.WORKFLOW], phase 0 is the chained alerts only. A delegate monitor's alerts also carry the
     * workflow id (see AlertService.composeMonitorErrorAlert/composeQueryLevelAlert), and the `monitor_id == ""`
     * filter -- the same discriminator AlertService.searchAlerts(workflow, ...) uses -- keeps a workflow *save* from
     * moving the alerts of delegates that are still running in it. A workflow *delete* drains those in later phases,
     * one per surviving delegate, and only the ones raised by that workflow: a delegate's standalone alerts carry an
     * empty workflow id.
     */
    private fun queryOf(phase: Int): BoolQueryBuilder {
        if (phase > 0) {
            return QueryBuilders.boolQuery()
                .filter(QueryBuilders.termQuery(Alert.WORKFLOW_ID_FIELD, jobId))
                .filter(QueryBuilders.termQuery(Alert.MONITOR_ID_FIELD, delegateMonitorIds[phase - 1]))
        }
        val query = when (scope) {
            CleanupScope.MONITOR ->
                QueryBuilders.boolQuery()
                    .filter(QueryBuilders.termQuery(Alert.MONITOR_ID_FIELD, jobId))
            CleanupScope.WORKFLOW ->
                QueryBuilders.boolQuery()
                    .must(QueryBuilders.termQuery(Alert.WORKFLOW_ID_FIELD, jobId))
                    .must(QueryBuilders.termQuery(Alert.MONITOR_ID_FIELD, ""))
        }
        if (survivingTriggerIds.isNotEmpty()) {
            query.mustNot(QueryBuilders.termsQuery(Alert.TRIGGER_ID_FIELD, survivingTriggerIds))
        }
        return query
    }

    override fun toXContent(builder: XContentBuilder, params: ToXContent.Params): XContentBuilder {
        return builder.startObject()
            .field(JOB_ID_FIELD, jobId)
            .field(SCOPE_FIELD, scope.name)
            .field(ALERT_INDEX_FIELD, alertIndex)
            .field(ALERT_HISTORY_INDEX_FIELD, alertHistoryIndex)
            .field(SURVIVING_TRIGGER_IDS_FIELD, survivingTriggerIds.toTypedArray())
            .field(JOB_DELETED_FIELD, jobDeleted)
            .field(DELEGATE_MONITOR_IDS_FIELD, delegateMonitorIds.toTypedArray())
            .field(PHASE_FIELD, phase)
            .field(FAILED_ATTEMPTS_FIELD, failedAttempts)
            .field(CURSOR_FIELD, cursor)
            .field(MOVED_COUNT_FIELD, movedCount)
            .field(CREATED_AT_FIELD, createdAt.toEpochMilli())
            .endObject()
    }

    companion object {
        const val JOB_ID_FIELD = "job_id"
        const val SCOPE_FIELD = "scope"
        const val ALERT_INDEX_FIELD = "alert_index"
        const val ALERT_HISTORY_INDEX_FIELD = "alert_history_index"
        const val SURVIVING_TRIGGER_IDS_FIELD = "surviving_trigger_ids"
        const val JOB_DELETED_FIELD = "job_deleted"
        const val DELEGATE_MONITOR_IDS_FIELD = "delegate_monitor_ids"
        const val PHASE_FIELD = "phase"
        const val FAILED_ATTEMPTS_FIELD = "failed_attempts"
        const val CURSOR_FIELD = "cursor"
        const val MOVED_COUNT_FIELD = "moved_count"
        const val CREATED_AT_FIELD = "created_at"

        /** Cursor value meaning "no page has completed yet". `_seq_no` starts at 0, so -1 sorts before every alert. */
        const val NO_CURSOR = -1L

        /**
         * The task id, which is also what the cleanup lock is keyed on.
         *
         * Deliberately *not* the job id. `"<jobId>-lock"` is the monitor's execution lock, and the delete path deletes
         * that document as one of its steps (DeleteMonitorService.deleteLock) -- a cleanup lock sharing that key would
         * contend with a run in flight and then be deleted out from under the cleanup.
         */
        fun taskId(jobId: String, scope: CleanupScope): String = "alert-cleanup-${scope.name.lowercase()}-$jobId"

        fun parse(
            xcp: XContentParser,
            seqNo: Long = SequenceNumbers.UNASSIGNED_SEQ_NO,
            primaryTerm: Long = SequenceNumbers.UNASSIGNED_PRIMARY_TERM,
        ): AlertCleanupTask {
            lateinit var jobId: String
            lateinit var scope: CleanupScope
            lateinit var alertIndex: String
            lateinit var alertHistoryIndex: String
            val survivingTriggerIds = mutableListOf<String>()
            var jobDeleted = false
            val delegateMonitorIds = mutableListOf<String>()
            var phase = 0
            var failedAttempts = 0
            var cursor = NO_CURSOR
            var movedCount = 0L
            var createdAt = Instant.now()

            ensureExpectedToken(XContentParser.Token.START_OBJECT, xcp.currentToken(), xcp)
            while (xcp.nextToken() != XContentParser.Token.END_OBJECT) {
                val fieldName = xcp.currentName()
                xcp.nextToken()
                when (fieldName) {
                    JOB_ID_FIELD -> jobId = xcp.text()
                    SCOPE_FIELD -> scope = CleanupScope.valueOf(xcp.text())
                    ALERT_INDEX_FIELD -> alertIndex = xcp.text()
                    ALERT_HISTORY_INDEX_FIELD -> alertHistoryIndex = xcp.text()
                    SURVIVING_TRIGGER_IDS_FIELD -> {
                        ensureExpectedToken(XContentParser.Token.START_ARRAY, xcp.currentToken(), xcp)
                        while (xcp.nextToken() != XContentParser.Token.END_ARRAY) {
                            survivingTriggerIds.add(xcp.text())
                        }
                    }
                    JOB_DELETED_FIELD -> jobDeleted = xcp.booleanValue()
                    DELEGATE_MONITOR_IDS_FIELD -> {
                        ensureExpectedToken(XContentParser.Token.START_ARRAY, xcp.currentToken(), xcp)
                        while (xcp.nextToken() != XContentParser.Token.END_ARRAY) {
                            delegateMonitorIds.add(xcp.text())
                        }
                    }
                    PHASE_FIELD -> phase = xcp.intValue()
                    FAILED_ATTEMPTS_FIELD -> failedAttempts = xcp.intValue()
                    CURSOR_FIELD -> cursor = xcp.longValue()
                    MOVED_COUNT_FIELD -> movedCount = xcp.longValue()
                    CREATED_AT_FIELD -> createdAt = Instant.ofEpochMilli(xcp.longValue())
                }
            }

            return AlertCleanupTask(
                jobId = jobId,
                scope = scope,
                alertIndex = alertIndex,
                alertHistoryIndex = alertHistoryIndex,
                survivingTriggerIds = survivingTriggerIds,
                jobDeleted = jobDeleted,
                delegateMonitorIds = delegateMonitorIds,
                phase = phase,
                cursor = cursor,
                movedCount = movedCount,
                createdAt = createdAt,
                failedAttempts = failedAttempts,
                seqNo = seqNo,
                primaryTerm = primaryTerm
            )
        }
    }
}
