/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.transport

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import kotlinx.coroutines.newSingleThreadContext
import kotlinx.coroutines.withContext
import org.apache.logging.log4j.LogManager
import org.opensearch.OpenSearchStatusException
import org.opensearch.action.admin.cluster.health.ClusterHealthRequest
import org.opensearch.action.admin.cluster.health.ClusterHealthResponse
import org.opensearch.action.admin.indices.mapping.get.GetMappingsRequest
import org.opensearch.action.admin.indices.mapping.get.GetMappingsResponse
import org.opensearch.action.admin.indices.resolve.ResolveIndexAction
import org.opensearch.action.support.ActionFilters
import org.opensearch.action.support.HandledTransportAction
import org.opensearch.action.support.IndicesOptions
import org.opensearch.alerting.AlertingPlugin
import org.opensearch.alerting.ResourceSharingUtils
import org.opensearch.alerting.action.GetRemoteIndexesAction
import org.opensearch.alerting.action.GetRemoteIndexesRequest
import org.opensearch.alerting.action.GetRemoteIndexesResponse
import org.opensearch.alerting.action.GetRemoteIndexesResponse.ClusterIndexes
import org.opensearch.alerting.action.GetRemoteIndexesResponse.ClusterIndexes.ClusterIndex
import org.opensearch.alerting.opensearchapi.suspendUntil
import org.opensearch.alerting.settings.AlertingSettings
import org.opensearch.alerting.settings.AlertingSettings.Companion.CROSS_CLUSTER_MONITORING_ENABLED
import org.opensearch.alerting.util.CrossClusterMonitorUtils
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.inject.Inject
import org.opensearch.common.settings.Settings
import org.opensearch.commons.alerting.util.AlertingException
import org.opensearch.commons.utils.TenantContext
import org.opensearch.core.action.ActionListener
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.tasks.Task
import org.opensearch.transport.TransportService
import org.opensearch.transport.client.Client
import java.time.Duration
import java.time.Instant

private val log = LogManager.getLogger(TransportGetRemoteIndexesAction::class.java)
private val scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

class TransportGetRemoteIndexesAction @Inject constructor(
    val transportService: TransportService,
    val client: Client,
    actionFilters: ActionFilters,
    val xContentRegistry: NamedXContentRegistry,
    val clusterService: ClusterService,
    settings: Settings,
) : HandledTransportAction<GetRemoteIndexesRequest, GetRemoteIndexesResponse>(
    GetRemoteIndexesAction.NAME,
    transportService,
    actionFilters,
    ::GetRemoteIndexesRequest
),
    SecureTransportAction {

    @Volatile override var filterByEnabled = AlertingSettings.FILTER_BY_BACKEND_ROLES.get(settings)
    @Volatile override var filterByAccessStrategy = AlertingSettings.FILTER_BY_BACKEND_ROLES_ACCESS_STRATEGY.get(settings)

    @Volatile private var remoteMonitoringEnabled = CROSS_CLUSTER_MONITORING_ENABLED.get(settings)

    private val multiTenancyEnabled = AlertingSettings.MULTI_TENANCY_ENABLED.get(settings)

    init {
        clusterService.clusterSettings.addSettingsUpdateConsumer(CROSS_CLUSTER_MONITORING_ENABLED) { remoteMonitoringEnabled = it }
        listenFilterBySettingChange(clusterService)
    }

    override fun doExecute(
        task: Task,
        request: GetRemoteIndexesRequest,
        actionListener: ActionListener<GetRemoteIndexesResponse>
    ) {
        if (multiTenancyEnabled) {
            actionListener.onFailure(
                AlertingException.wrap(
                    OpenSearchStatusException(
                        "Remote index operations are not allowed when multi-tenancy is enabled.",
                        RestStatus.METHOD_NOT_ALLOWED
                    )
                )
            )
            return
        }

        log.debug("Remote monitoring enabled: {}", remoteMonitoringEnabled)
        if (!remoteMonitoringEnabled) {
            actionListener.onFailure(
                AlertingException.wrap(
                    OpenSearchStatusException("Remote monitoring is not enabled.", RestStatus.FORBIDDEN)
                )
            )
            return
        }

        val user = readUserFromThreadContext(client)
        val useRsc = ResourceSharingUtils.shouldUseResourceAuthz(ResourceSharingUtils.MONITOR_RESOURCE_TYPE)
        if (!useRsc && !validateUserBackendRoles(user, actionListener)) return

        if (!request.isValid()) {
            actionListener.onFailure(
                AlertingException.wrap(
                    OpenSearchStatusException(GetRemoteIndexesRequest.INVALID_PATTERN_MESSAGE, RestStatus.BAD_REQUEST)
                )
            )
            return
        }

        val tenantId = client.threadPool().threadContext.getHeader(AlertingPlugin.TENANT_ID_HEADER)
        client.threadPool().threadContext.stashContext().use {
            scope.launch(TenantContext(tenantId)) {
                try {
                    // Closed after use, so the dedicated thread does not outlive the call
                    newSingleThreadContext("GetRemoteIndexesActionThread").use { singleThreadContext ->
                        withContext(singleThreadContext) {
                            it.restore()
                            val clusterIndexesList = mutableListOf<ClusterIndexes>()

                            var resolveIndexResponse: ResolveIndexAction.Response? = null
                            try {
                                resolveIndexResponse = getRemoteClusters(request.indexes)
                            } catch (e: Exception) {
                                log.error("Failed to retrieve indexes for request $request", e)
                                actionListener.onFailure(AlertingException.wrap(e))
                                return@withContext
                            }

                            val resolvedIndexes: MutableList<String> = mutableListOf()
                            if (resolveIndexResponse != null) {
                                resolveIndexResponse.indices.forEach { resolvedIndexes.add(it.name) }
                                resolveIndexResponse.aliases.forEach { resolvedIndexes.add(it.name) }
                            }

                            val clusterIndexesMap = CrossClusterMonitorUtils.separateClusterIndexes(resolvedIndexes, clusterService)

                            clusterIndexesMap.forEach { (clusterName, indexes) ->
                                val targetClient = CrossClusterMonitorUtils.getClientForCluster(clusterName, client, clusterService)

                                val startTime = Instant.now()
                                var clusterHealthResponse: ClusterHealthResponse? = null
                                try {
                                    clusterHealthResponse = getHealthStatuses(targetClient, indexes)
                                } catch (e: Exception) {
                                    log.error("Failed to retrieve health statuses for request $request", e)
                                    actionListener.onFailure(AlertingException.wrap(e))
                                    return@withContext
                                }
                                val endTime = Instant.now()
                                val latency = Duration.between(startTime, endTime).toMillis()

                                var mappingsResponse: GetMappingsResponse? = null
                                if (request.includeMappings) {
                                    try {
                                        mappingsResponse = getIndexMappings(targetClient, indexes)
                                    } catch (e: Exception) {
                                        log.error("Failed to retrieve mappings for request $request", e)
                                        actionListener.onFailure(AlertingException.wrap(e))
                                        return@withContext
                                    }
                                }

                                val clusterIndexList = mutableListOf<ClusterIndex>()
                                if (clusterHealthResponse != null) {
                                    indexes.forEach {
                                        clusterIndexList.add(
                                            ClusterIndex(
                                                indexName = it,
                                                indexHealth = clusterHealthResponse.indices[it]?.status,
                                                mappings = mappingsResponse?.mappings?.get(it)
                                            )
                                        )
                                    }
                                }

                                clusterIndexesList.add(
                                    ClusterIndexes(
                                        clusterName = clusterName,
                                        clusterHealth = clusterHealthResponse?.status,
                                        hubCluster = clusterName == clusterService.clusterName.value(),
                                        indexes = clusterIndexList,
                                        latency = latency
                                    )
                                )
                            }
                            actionListener.onResponse(GetRemoteIndexesResponse(clusterIndexes = clusterIndexesList))
                        }
                    }
                } catch (e: Exception) {
                    log.error("Failed to retrieve remote indexes for request $request", e)
                    actionListener.onFailure(AlertingException.wrap(e))
                }
            }
        }
    }

    private suspend fun getRemoteClusters(parsedIndexes: List<String>): ResolveIndexAction.Response {
        val resolveRequest = ResolveIndexAction.Request(
            parsedIndexes.toTypedArray(),
            ResolveIndexAction.Request.DEFAULT_INDICES_OPTIONS
        )

        return client.suspendUntil {
            admin().indices().resolveIndex(resolveRequest, it)
        }
    }
    private suspend fun getHealthStatuses(targetClient: Client, parsedIndexesNames: List<String>): ClusterHealthResponse {
        val clusterHealthRequest = ClusterHealthRequest()
            .indices(*parsedIndexesNames.toTypedArray())
            .indicesOptions(IndicesOptions.lenientExpandHidden())

        return targetClient.suspendUntil {
            admin().cluster().health(clusterHealthRequest, it)
        }
    }

    private suspend fun getIndexMappings(targetClient: Client, parsedIndexNames: List<String>): GetMappingsResponse {
        val getMappingsRequest = GetMappingsRequest().indices(*parsedIndexNames.toTypedArray())
        return targetClient.suspendUntil {
            admin().indices().getMappings(getMappingsRequest, it)
        }
    }
}
