
/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.transport

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import org.apache.logging.log4j.LogManager
import org.apache.lucene.search.join.ScoreMode
import org.opensearch.OpenSearchException
import org.opensearch.OpenSearchStatusException
import org.opensearch.action.ActionRequest
import org.opensearch.action.delete.DeleteRequest
import org.opensearch.action.delete.DeleteResponse
import org.opensearch.action.get.GetRequest
import org.opensearch.action.get.GetResponse
import org.opensearch.action.search.SearchRequest
import org.opensearch.action.search.SearchResponse
import org.opensearch.action.support.ActionFilters
import org.opensearch.action.support.HandledTransportAction
import org.opensearch.action.support.WriteRequest.RefreshPolicy
import org.opensearch.alerting.AlertingPlugin
import org.opensearch.alerting.ResourceSharingUtils
import org.opensearch.alerting.cleanup.AlertCleanupService
import org.opensearch.alerting.core.lock.LockModel
import org.opensearch.alerting.core.lock.LockService
import org.opensearch.alerting.opensearchapi.addFilter
import org.opensearch.alerting.opensearchapi.suspendUntil
import org.opensearch.alerting.service.DeleteMonitorService
import org.opensearch.alerting.settings.AlertingSettings
import org.opensearch.alerting.util.ScheduledJobUtils.Companion.WORKFLOW_DELEGATE_PATH
import org.opensearch.alerting.util.ScheduledJobUtils.Companion.WORKFLOW_MONITOR_PATH
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.inject.Inject
import org.opensearch.common.settings.Settings
import org.opensearch.common.xcontent.LoggingDeprecationHandler
import org.opensearch.common.xcontent.XContentHelper
import org.opensearch.common.xcontent.XContentType
import org.opensearch.commons.alerting.action.AlertingActions
import org.opensearch.commons.alerting.action.DeleteWorkflowRequest
import org.opensearch.commons.alerting.action.DeleteWorkflowResponse
import org.opensearch.commons.alerting.model.CompositeInput
import org.opensearch.commons.alerting.model.Monitor
import org.opensearch.commons.alerting.model.MonitorMetadata
import org.opensearch.commons.alerting.model.ScheduledJob
import org.opensearch.commons.alerting.model.Workflow
import org.opensearch.commons.alerting.model.WorkflowMetadata
import org.opensearch.commons.alerting.util.AlertingException
import org.opensearch.commons.authuser.User
import org.opensearch.commons.utils.TenantContext
import org.opensearch.commons.utils.recreateObject
import org.opensearch.core.action.ActionListener
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.core.xcontent.XContentParser
import org.opensearch.index.IndexNotFoundException
import org.opensearch.index.query.QueryBuilders
import org.opensearch.index.reindex.BulkByScrollResponse
import org.opensearch.index.reindex.DeleteByQueryAction
import org.opensearch.index.reindex.DeleteByQueryRequestBuilder
import org.opensearch.search.builder.SearchSourceBuilder
import org.opensearch.tasks.Task
import org.opensearch.transport.TransportService
import org.opensearch.transport.client.Client

private val scope: CoroutineScope = CoroutineScope(Dispatchers.IO)
/**
 * Transport class that deletes the workflow.
 * If the deleteDelegateMonitor flag is set to true, deletes the workflow delegates that are not part of another workflow
 */
class TransportDeleteWorkflowAction @Inject constructor(
    transportService: TransportService,
    val client: Client,
    actionFilters: ActionFilters,
    val clusterService: ClusterService,
    val settings: Settings,
    val xContentRegistry: NamedXContentRegistry,
    val lockService: LockService
) : HandledTransportAction<ActionRequest, DeleteWorkflowResponse>(
    AlertingActions.DELETE_WORKFLOW_ACTION_NAME, transportService, actionFilters, ::DeleteWorkflowRequest
),
    SecureTransportAction {
    private val log = LogManager.getLogger(javaClass)

    @Volatile override var filterByEnabled = AlertingSettings.FILTER_BY_BACKEND_ROLES.get(settings)
    @Volatile override var filterByAccessStrategy = AlertingSettings.FILTER_BY_BACKEND_ROLES_ACCESS_STRATEGY.get(settings)

    private val multiTenancyEnabled = AlertingSettings.MULTI_TENANCY_ENABLED.get(settings)

    init {
        listenFilterBySettingChange(clusterService)
    }

    override fun doExecute(task: Task, request: ActionRequest, actionListener: ActionListener<DeleteWorkflowResponse>) {
        if (multiTenancyEnabled) {
            actionListener.onFailure(
                AlertingException.wrap(
                    OpenSearchStatusException(
                        "Workflow operations are not allowed when multi-tenancy is enabled.",
                        RestStatus.METHOD_NOT_ALLOWED
                    )
                )
            )
            return
        }

        val transformedRequest = request as? DeleteWorkflowRequest
            ?: recreateObject(request) { DeleteWorkflowRequest(it) }

        val user = readUserFromThreadContext(client)
        val deleteRequest = DeleteRequest(ScheduledJob.SCHEDULED_JOBS_INDEX, transformedRequest.workflowId)
            .setRefreshPolicy(RefreshPolicy.IMMEDIATE)

        val useRsc = ResourceSharingUtils.shouldUseResourceAuthz(ResourceSharingUtils.WORKFLOW_RESOURCE_TYPE)
        if (!useRsc && !validateUserBackendRoles(user, actionListener)) {
            return
        }

        val tenantId = client.threadPool().threadContext.getHeader(AlertingPlugin.TENANT_ID_HEADER)
        // The handler's config (system/resource) index reads and deletes run on the plugin subject.
        // We intentionally do NOT restore the caller's context here: the security plugin's
        // ResourceIndexListener.postDelete cleans up the deleted resource's share entry by resource id
        // only (it does not read the caller), and restoring the caller would instead make these
        // internal-index operations run as the caller -- which the security plugin denies when
        // resource-sharing is off, spuriously yielding 404/403.
        scope.launch(TenantContext(tenantId)) {
            DeleteWorkflowHandler(
                client,
                actionListener,
                deleteRequest,
                transformedRequest.deleteDelegateMonitors,
                user,
                transformedRequest.workflowId
            ).resolveUserAndStart()
        }
    }

    inner class DeleteWorkflowHandler(
        private val client: Client,
        private val actionListener: ActionListener<DeleteWorkflowResponse>,
        private val deleteRequest: DeleteRequest,
        private val deleteDelegateMonitors: Boolean?,
        private val user: User?,
        private val workflowId: String,
    ) {
        suspend fun resolveUserAndStart() {
            try {
                val workflow: Workflow = getWorkflow() ?: return

                val useRsc = ResourceSharingUtils.shouldUseResourceAuthz(ResourceSharingUtils.WORKFLOW_RESOURCE_TYPE)
                // when resource sharing is enabled, security plugin gates access at the index layer
                val canDelete = useRsc ||
                    user == null ||
                    !doFilterForUser(user) ||
                    checkUserPermissionsWithResource(
                        user,
                        workflow.user,
                        actionListener,
                        "workflow",
                        workflowId
                    )

                if (canDelete) {
                    val delegateMonitorIds = (workflow.inputs[0] as CompositeInput).getMonitorIds()
                    var deletableMonitors = listOf<Monitor>()
                    val delegateMonitors = getDeletableDelegates(workflowId, delegateMonitorIds, user)
                    // User can only delete the delegate monitors only in the case if all monitors can be deleted
                    // if there are monitors in this workflow that are referenced in other workflows, we cannot delete the monitors.
                    // We will not partially delete monitors. we delete them all or fail the request.
                    if (deleteDelegateMonitors == true) {
                        deletableMonitors = delegateMonitors
                        val monitorsDiff = delegateMonitorIds.toMutableList()
                        monitorsDiff.removeAll(deletableMonitors.map { it.id })

                        if (monitorsDiff.isNotEmpty()) {
                            actionListener.onFailure(
                                AlertingException(
                                    "Not allowed to delete ${monitorsDiff.joinToString()} monitors",
                                    RestStatus.FORBIDDEN,
                                    IllegalStateException()
                                )
                            )
                            return
                        }
                    }

                    // Recorded before the workflow document goes: the alert indices for its chained alerts are resolved
                    // from a delegate monitor, and the delegates may themselves be deleted below. Delegates that are kept
                    // still hold the alerts they raised in this workflow's runs, which nothing loads once it is gone.
                    AlertCleanupService.recordWorkflowCleanupTask(
                        workflow = workflow,
                        survivingTriggerIds = emptyList(),
                        jobDeleted = true,
                        keptDelegateMonitorIds = if (deleteDelegateMonitors == true) emptyList() else delegateMonitorIds
                    )

                    val deleteResponse = deleteWorkflow(deleteRequest)
                    var deleteWorkflowResponse = DeleteWorkflowResponse(deleteResponse.id, deleteResponse.version)

                    val workflowMetadataId = WorkflowMetadata.getId(workflow.id)

                    val metadataIdsToDelete = mutableListOf(workflowMetadataId)

                    if (deleteDelegateMonitors == true) {
                        val failedMonitorIds = tryDeletingMonitors(deletableMonitors, RefreshPolicy.IMMEDIATE)
                        // Update delete workflow response
                        deleteWorkflowResponse.nonDeletedMonitors = failedMonitorIds
                    }

                    // Delete monitors workflow metadata
                    // Monitor metadata will be in workflowId-metadata-monitorId-metadata format
                    metadataIdsToDelete.addAll(delegateMonitors.map { MonitorMetadata.getId(it, workflowMetadataId) })
                    try {
                        // Delete the monitors workflow metadata
                        val deleteMonitorWorkflowMetadataResponse: BulkByScrollResponse = client.suspendUntil {
                            DeleteByQueryRequestBuilder(this, DeleteByQueryAction.INSTANCE)
                                .source(ScheduledJob.SCHEDULED_JOBS_INDEX)
                                .filter(QueryBuilders.idsQuery().addIds(*metadataIdsToDelete.toTypedArray()))
                                .execute(it)
                        }
                    } catch (t: Exception) {
                        log.error("Failed to delete delegate monitor metadata. But proceeding with workflow deletion $workflowId", t)
                    }
                    try {
                        // Delete the workflow lock
                        client.suspendUntil<Client, Boolean> { lockService.deleteLock(LockModel.generateLockId(workflowId), it) }
                    } catch (t: Exception) {
                        log.error("Failed to delete workflow lock for $workflowId")
                    }
                    actionListener.onResponse(deleteWorkflowResponse)
                } else {
                    actionListener.onFailure(
                        AlertingException(
                            "Not allowed to delete this workflow!",
                            RestStatus.FORBIDDEN,
                            IllegalStateException()
                        )
                    )
                }
            } catch (t: Exception) {
                if (t is IndexNotFoundException) {
                    actionListener.onFailure(
                        OpenSearchStatusException(
                            "Workflow not found.",
                            RestStatus.NOT_FOUND
                        )
                    )
                } else {
                    log.error("Failed to delete workflow $workflowId", t)
                    actionListener.onFailure(AlertingException.wrap(t))
                }
            }
        }

        /**
         * Tries to delete the given list of the monitors. Return value contains all the monitorIds for which deletion failed
         * @param monitorIds list of monitor ids to be deleted
         * @param refreshPolicy
         * @return list of the monitors that were not deleted
         */
        private suspend fun tryDeletingMonitors(monitors: List<Monitor>, refreshPolicy: RefreshPolicy): List<String> {
            val nonDeletedMonitorIds = mutableListOf<String>()
            for (monitor in monitors) {
                try {
                    DeleteMonitorService.deleteMonitor(monitor, refreshPolicy)
                } catch (ex: Exception) {
                    log.error("failed to delete delegate monitor ${monitor.id} for $workflowId")
                    nonDeletedMonitorIds.add(monitor.id)
                }
            }
            return nonDeletedMonitorIds
        }

        /**
         * Returns lit of monitor ids belonging only to a given workflow.
         * if filterBy is enabled, it filters and returns only those monitors which user has permission to delete.
         * @param workflowIdToBeDeleted Id of the workflow that should be deleted
         * @param monitorIds List of delegate monitor ids (underlying monitor ids)
         */
        private suspend fun getDeletableDelegates(workflowIdToBeDeleted: String, monitorIds: List<String>, user: User?): List<Monitor> {
            // Retrieve monitors belonging to another workflows
            val queryBuilder = QueryBuilders.boolQuery().mustNot(QueryBuilders.termQuery("_id", workflowIdToBeDeleted)).filter(
                QueryBuilders.nestedQuery(
                    WORKFLOW_DELEGATE_PATH,
                    QueryBuilders.boolQuery().must(
                        QueryBuilders.termsQuery(
                            WORKFLOW_MONITOR_PATH,
                            monitorIds
                        )
                    ),
                    ScoreMode.None
                )
            )

            val searchRequest = SearchRequest()
                .indices(ScheduledJob.SCHEDULED_JOBS_INDEX)
                .source(SearchSourceBuilder().query(queryBuilder))

            val searchResponse: SearchResponse = client.suspendUntil { search(searchRequest, it) }

            val workflows = searchResponse.hits.hits.map { hit ->
                val xcp = XContentHelper.createParser(
                    xContentRegistry, LoggingDeprecationHandler.INSTANCE,
                    hit.sourceRef, XContentType.JSON
                ).also { it.nextToken() }
                lateinit var workflow: Workflow
                while (xcp.nextToken() != XContentParser.Token.END_OBJECT) {
                    xcp.nextToken()
                    when (xcp.currentName()) {
                        "workflow" -> workflow = Workflow.parse(xcp)
                    }
                }
                workflow.copy(id = hit.id, version = hit.version)
            }
            val workflowMonitors = workflows.flatMap { (it.inputs[0] as CompositeInput).getMonitorIds() }.distinct()
            // Monitors that can be deleted -> all workflow delegates - monitors belonging to different workflows
            val deletableMonitorIds = monitorIds.minus(workflowMonitors.toSet())

            // filtering further to get the list of monitors that user has permission to delete if filterby is enabled and user is not null
            val query = QueryBuilders.boolQuery().filter(QueryBuilders.termsQuery("_id", deletableMonitorIds))
            val searchSource = SearchSourceBuilder().query(query)
            val monitorSearchRequest = SearchRequest(ScheduledJob.SCHEDULED_JOBS_INDEX).source(searchSource)

            if (user != null && filterByEnabled) {
                addFilter(user, monitorSearchRequest.source(), "monitor.user.backend_roles.keyword")
            }

            val searchMonitorResponse: SearchResponse = client.suspendUntil { search(monitorSearchRequest, it) }
            if (searchMonitorResponse.isTimedOut) {
                throw OpenSearchException("Cannot determine that the ${ScheduledJob.SCHEDULED_JOBS_INDEX} index is healthy")
            }
            val deletableMonitors = mutableListOf<Monitor>()
            for (hit in searchMonitorResponse.hits) {
                XContentType.JSON.xContent().createParser(
                    xContentRegistry,
                    LoggingDeprecationHandler.INSTANCE, hit.sourceAsString
                ).use { hitsParser ->
                    val monitor = ScheduledJob.parse(hitsParser, hit.id, hit.version) as Monitor
                    deletableMonitors.add(monitor)
                }
            }

            return deletableMonitors
        }

        private suspend fun getWorkflow(): Workflow? {
            val getRequest = GetRequest(ScheduledJob.SCHEDULED_JOBS_INDEX, workflowId)

            val getResponse: GetResponse = client.suspendUntil { get(getRequest, it) }
            if (!getResponse.isExists) {
                handleWorkflowMissing()
                return null
            }

            return parseWorkflow(getResponse)
        }

        private fun handleWorkflowMissing() {
            actionListener.onFailure(
                AlertingException.wrap(
                    OpenSearchStatusException("Workflow not found.", RestStatus.NOT_FOUND)
                )
            )
        }

        private fun parseWorkflow(getResponse: GetResponse): Workflow {
            val xcp = XContentHelper.createParser(
                xContentRegistry, LoggingDeprecationHandler.INSTANCE,
                getResponse.sourceAsBytesRef, XContentType.JSON
            )
            return ScheduledJob.parse(xcp, getResponse.id, getResponse.version) as Workflow
        }

        private suspend fun deleteWorkflow(deleteRequest: DeleteRequest): DeleteResponse {
            log.debug("Deleting the workflow with id ${deleteRequest.id()}")
            return client.suspendUntil { delete(deleteRequest, it) }
        }

        private suspend fun deleteWorkflowMetadata(workflow: Workflow) {
            val deleteRequest = DeleteRequest(ScheduledJob.SCHEDULED_JOBS_INDEX, WorkflowMetadata.getId(workflow.id))
            val deleteResponse: DeleteResponse = client.suspendUntil { delete(deleteRequest, it) }
        }
    }
}
