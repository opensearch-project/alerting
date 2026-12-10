/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting

import kotlinx.coroutines.runBlocking
import org.opensearch.action.ActionRequest
import org.opensearch.alerting.action.ExecuteMonitorAction
import org.opensearch.alerting.action.ExecuteWorkflowAction
import org.opensearch.alerting.action.GetDestinationsAction
import org.opensearch.alerting.action.GetEmailAccountAction
import org.opensearch.alerting.action.GetEmailGroupAction
import org.opensearch.alerting.action.GetRemoteIndexesAction
import org.opensearch.alerting.action.SearchEmailAccountAction
import org.opensearch.alerting.action.SearchEmailGroupAction
import org.opensearch.alerting.alerts.AlertIndices
import org.opensearch.alerting.alerts.AlertIndices.Companion.ALL_ALERT_INDEX_PATTERN
import org.opensearch.alerting.alerts.AlertIndices.Companion.ALL_FINDING_INDEX_PATTERN
import org.opensearch.alerting.cleanup.AlertCleanupService
import org.opensearch.alerting.cleanup.action.AlertCleanupAction
import org.opensearch.alerting.cleanup.action.TransportAlertCleanupAction
import org.opensearch.alerting.comments.CommentsIndices
import org.opensearch.alerting.comments.CommentsIndices.Companion.ALL_COMMENTS_INDEX_PATTERN
import org.opensearch.alerting.core.JobSweeper
import org.opensearch.alerting.core.ScheduledJobIndices
import org.opensearch.alerting.core.action.node.ScheduledJobsStatsAction
import org.opensearch.alerting.core.action.node.ScheduledJobsStatsTransportAction
import org.opensearch.alerting.core.lock.LockService
import org.opensearch.alerting.core.resthandler.RestScheduledJobStatsHandler
import org.opensearch.alerting.core.schedule.JobScheduler
import org.opensearch.alerting.core.settings.LegacyOpenDistroScheduledJobSettings
import org.opensearch.alerting.core.settings.ScheduledJobSettings
import org.opensearch.alerting.remote.monitors.RemoteMonitorRegistry
import org.opensearch.alerting.resthandler.RestAcknowledgeAlertAction
import org.opensearch.alerting.resthandler.RestAcknowledgeChainedAlertAction
import org.opensearch.alerting.resthandler.RestDeleteAlertingCommentAction
import org.opensearch.alerting.resthandler.RestDeleteMonitorAction
import org.opensearch.alerting.resthandler.RestDeleteWorkflowAction
import org.opensearch.alerting.resthandler.RestExecuteMonitorAction
import org.opensearch.alerting.resthandler.RestExecuteWorkflowAction
import org.opensearch.alerting.resthandler.RestGetAlertsAction
import org.opensearch.alerting.resthandler.RestGetDestinationsAction
import org.opensearch.alerting.resthandler.RestGetEmailAccountAction
import org.opensearch.alerting.resthandler.RestGetEmailGroupAction
import org.opensearch.alerting.resthandler.RestGetFindingsAction
import org.opensearch.alerting.resthandler.RestGetMonitorAction
import org.opensearch.alerting.resthandler.RestGetRemoteIndexesAction
import org.opensearch.alerting.resthandler.RestGetWorkflowAction
import org.opensearch.alerting.resthandler.RestGetWorkflowAlertsAction
import org.opensearch.alerting.resthandler.RestIndexAlertingCommentAction
import org.opensearch.alerting.resthandler.RestIndexMonitorAction
import org.opensearch.alerting.resthandler.RestIndexWorkflowAction
import org.opensearch.alerting.resthandler.RestSearchAlertingCommentAction
import org.opensearch.alerting.resthandler.RestSearchEmailAccountAction
import org.opensearch.alerting.resthandler.RestSearchEmailGroupAction
import org.opensearch.alerting.resthandler.RestSearchMonitorAction
import org.opensearch.alerting.script.TriggerScript
import org.opensearch.alerting.service.AssumeRoleCredentialsCache
import org.opensearch.alerting.service.DeleteMonitorService
import org.opensearch.alerting.service.ExternalSchedulerService
import org.opensearch.alerting.service.MonitorJobPoller
import org.opensearch.alerting.settings.AlertingSettings
import org.opensearch.alerting.settings.AlertingSettings.Companion.DOC_LEVEL_MONITOR_SHARD_FETCH_SIZE
import org.opensearch.alerting.settings.AlertingSettings.Companion.MULTI_TENANCY_ENABLED
import org.opensearch.alerting.settings.AlertingSettings.Companion.REMOTE_METADATA_ENDPOINT
import org.opensearch.alerting.settings.AlertingSettings.Companion.REMOTE_METADATA_REGION
import org.opensearch.alerting.settings.AlertingSettings.Companion.REMOTE_METADATA_SERVICE_NAME
import org.opensearch.alerting.settings.AlertingSettings.Companion.REMOTE_METADATA_STORE_TYPE
import org.opensearch.alerting.settings.DestinationSettings
import org.opensearch.alerting.settings.LegacyOpenDistroAlertingSettings
import org.opensearch.alerting.settings.LegacyOpenDistroDestinationSettings
import org.opensearch.alerting.spi.RemoteMonitorRunnerExtension
import org.opensearch.alerting.transport.TransportAcknowledgeAlertAction
import org.opensearch.alerting.transport.TransportAcknowledgeChainedAlertAction
import org.opensearch.alerting.transport.TransportDeleteAlertingCommentAction
import org.opensearch.alerting.transport.TransportDeleteMonitorAction
import org.opensearch.alerting.transport.TransportDeleteWorkflowAction
import org.opensearch.alerting.transport.TransportDocLevelMonitorFanOutAction
import org.opensearch.alerting.transport.TransportExecuteMonitorAction
import org.opensearch.alerting.transport.TransportExecuteWorkflowAction
import org.opensearch.alerting.transport.TransportGetAlertsAction
import org.opensearch.alerting.transport.TransportGetDestinationsAction
import org.opensearch.alerting.transport.TransportGetEmailAccountAction
import org.opensearch.alerting.transport.TransportGetEmailGroupAction
import org.opensearch.alerting.transport.TransportGetFindingsSearchAction
import org.opensearch.alerting.transport.TransportGetMonitorAction
import org.opensearch.alerting.transport.TransportGetRemoteIndexesAction
import org.opensearch.alerting.transport.TransportGetWorkflowAction
import org.opensearch.alerting.transport.TransportGetWorkflowAlertsAction
import org.opensearch.alerting.transport.TransportIndexAlertingCommentAction
import org.opensearch.alerting.transport.TransportIndexMonitorAction
import org.opensearch.alerting.transport.TransportIndexWorkflowAction
import org.opensearch.alerting.transport.TransportSearchAlertingCommentAction
import org.opensearch.alerting.transport.TransportSearchEmailAccountAction
import org.opensearch.alerting.transport.TransportSearchEmailGroupAction
import org.opensearch.alerting.transport.TransportSearchMonitorAction
import org.opensearch.alerting.util.DocLevelMonitorQueries
import org.opensearch.alerting.util.MustacheTemplateService
import org.opensearch.alerting.util.PluginClient
import org.opensearch.alerting.util.WriteAliasRepair
import org.opensearch.alerting.util.destinationmigration.DestinationMigrationCoordinator
import org.opensearch.cluster.metadata.IndexNameExpressionResolver
import org.opensearch.cluster.node.DiscoveryNodes
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.ClusterSettings
import org.opensearch.common.settings.IndexScopedSettings
import org.opensearch.common.settings.Setting
import org.opensearch.common.settings.Settings
import org.opensearch.common.settings.SettingsFilter
import org.opensearch.commons.alerting.action.AlertingActions
import org.opensearch.commons.alerting.action.DocLevelMonitorFanOutAction
import org.opensearch.commons.alerting.aggregation.bucketselectorext.BucketSelectorExtAggregationBuilder
import org.opensearch.commons.alerting.aggregation.bucketselectorext.BucketSelectorIndices
import org.opensearch.commons.alerting.model.BucketLevelTrigger
import org.opensearch.commons.alerting.model.ChainedAlertTrigger
import org.opensearch.commons.alerting.model.ClusterMetricsInput
import org.opensearch.commons.alerting.model.DocLevelMonitorInput
import org.opensearch.commons.alerting.model.DocumentLevelTrigger
import org.opensearch.commons.alerting.model.Monitor
import org.opensearch.commons.alerting.model.PPLInput
import org.opensearch.commons.alerting.model.PPLTrigger
import org.opensearch.commons.alerting.model.QueryLevelTrigger
import org.opensearch.commons.alerting.model.ScheduledJob
import org.opensearch.commons.alerting.model.ScheduledJob.Companion.SCHEDULED_JOBS_INDEX
import org.opensearch.commons.alerting.model.SearchInput
import org.opensearch.commons.alerting.model.Workflow
import org.opensearch.commons.alerting.model.remote.monitors.RemoteMonitorTrigger
import org.opensearch.commons.utils.scheduler.JobQueueAccountIdProvider
import org.opensearch.core.action.ActionResponse
import org.opensearch.core.common.io.stream.NamedWriteableRegistry
import org.opensearch.core.common.io.stream.StreamInput
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.core.xcontent.XContentParser
import org.opensearch.env.Environment
import org.opensearch.env.NodeEnvironment
import org.opensearch.identity.PluginSubject
import org.opensearch.index.IndexModule
import org.opensearch.indices.SystemIndexDescriptor
import org.opensearch.monitor.jvm.JvmStats
import org.opensearch.painless.spi.Allowlist
import org.opensearch.painless.spi.AllowlistLoader
import org.opensearch.painless.spi.PainlessExtension
import org.opensearch.percolator.PercolatorPluginExt
import org.opensearch.plugins.ActionPlugin
import org.opensearch.plugins.ExtensiblePlugin
import org.opensearch.plugins.IdentityAwarePlugin
import org.opensearch.plugins.ReloadablePlugin
import org.opensearch.plugins.RestoreListenerPlugin
import org.opensearch.plugins.ScriptPlugin
import org.opensearch.plugins.SearchPlugin
import org.opensearch.plugins.SystemIndexPlugin
import org.opensearch.remote.metadata.client.SdkClient
import org.opensearch.remote.metadata.client.impl.SdkClientFactory
import org.opensearch.remote.metadata.common.CommonValue.REMOTE_METADATA_ENDPOINT_KEY
import org.opensearch.remote.metadata.common.CommonValue.REMOTE_METADATA_REGION_KEY
import org.opensearch.remote.metadata.common.CommonValue.REMOTE_METADATA_SERVICE_NAME_KEY
import org.opensearch.remote.metadata.common.CommonValue.REMOTE_METADATA_TYPE_KEY
import org.opensearch.remote.metadata.common.CommonValue.TENANT_AWARE_KEY
import org.opensearch.repositories.RepositoriesService
import org.opensearch.rest.RestController
import org.opensearch.rest.RestHandler
import org.opensearch.script.ScriptContext
import org.opensearch.script.ScriptService
import org.opensearch.snapshots.RestoreContext
import org.opensearch.threadpool.ThreadPool
import org.opensearch.transport.client.Client
import org.opensearch.watcher.ResourceWatcherService
import java.util.function.Supplier

/**
 * Entry point of the OpenDistro for Elasticsearch alerting plugin
 * This class initializes the [RestGetMonitorAction], [RestDeleteMonitorAction], [RestIndexMonitorAction] rest handlers.
 * It also adds [Monitor.XCONTENT_REGISTRY], [SearchInput.XCONTENT_REGISTRY], [QueryLevelTrigger.XCONTENT_REGISTRY],
 * [BucketLevelTrigger.XCONTENT_REGISTRY], [ClusterMetricsInput.XCONTENT_REGISTRY] to the [NamedXContentRegistry] so that we are able to deserialize the custom named objects.
 */
internal class AlertingPlugin : PainlessExtension, ActionPlugin, ScriptPlugin, ReloadablePlugin,
    SearchPlugin, SystemIndexPlugin, IdentityAwarePlugin, RestoreListenerPlugin, PercolatorPluginExt() {

    private var pluginClient: PluginClient? = null
    private lateinit var writeAliasRepair: WriteAliasRepair

    override fun getContextAllowlists(): Map<ScriptContext<*>, List<Allowlist>> {
        val whitelist = AllowlistLoader.loadFromResourceFiles(javaClass, "org.opensearch.alerting.txt")
        return mapOf(TriggerScript.CONTEXT to listOf(whitelist))
    }

    companion object {
        @JvmField val OPEN_SEARCH_DASHBOARDS_USER_AGENT = "OpenSearch-Dashboards"
        @JvmField val UI_METADATA_EXCLUDE = arrayOf("monitor.${Monitor.UI_METADATA_FIELD}")
        @JvmField val TENANT_ID_HEADER = "x-tenant-id"
        @JvmField val TENANT_ID_METADATA_KEY = "tenant_id"
        @JvmField val MONITOR_BASE_URI = "/_plugins/_alerting/monitors"
        @JvmField val WORKFLOW_BASE_URI = "/_plugins/_alerting/workflows"
        @JvmField val REMOTE_BASE_URI = "/_plugins/_alerting/remote"
        @JvmField val DESTINATION_BASE_URI = "/_plugins/_alerting/destinations"
        @JvmField val LEGACY_OPENDISTRO_MONITOR_BASE_URI = "/_opendistro/_alerting/monitors"
        @JvmField val LEGACY_OPENDISTRO_DESTINATION_BASE_URI = "/_opendistro/_alerting/destinations"
        @JvmField val EMAIL_ACCOUNT_BASE_URI = "$DESTINATION_BASE_URI/email_accounts"
        @JvmField val EMAIL_GROUP_BASE_URI = "$DESTINATION_BASE_URI/email_groups"
        @JvmField val LEGACY_OPENDISTRO_EMAIL_ACCOUNT_BASE_URI = "$LEGACY_OPENDISTRO_DESTINATION_BASE_URI/email_accounts"
        @JvmField val LEGACY_OPENDISTRO_EMAIL_GROUP_BASE_URI = "$LEGACY_OPENDISTRO_DESTINATION_BASE_URI/email_groups"
        @JvmField val FINDING_BASE_URI = "/_plugins/_alerting/findings"
        @JvmField val COMMENTS_BASE_URI = "/_plugins/_alerting/comments"

        @JvmField val ALERTING_JOB_TYPES = listOf("monitor", "workflow")
    }

    lateinit var runner: MonitorRunnerService
    lateinit var scheduler: JobScheduler
    lateinit var sweeper: JobSweeper
    lateinit var scheduledJobIndices: ScheduledJobIndices
    lateinit var commentsIndices: CommentsIndices
    lateinit var docLevelMonitorQueries: DocLevelMonitorQueries
    lateinit var threadPool: ThreadPool
    lateinit var alertIndices: AlertIndices
    lateinit var clusterService: ClusterService
    lateinit var destinationMigrationCoordinator: DestinationMigrationCoordinator
    var monitorTypeToMonitorRunners: MutableMap<String, RemoteMonitorRegistry> = mutableMapOf()

    override fun getRestHandlers(
        settings: Settings,
        restController: RestController,
        clusterSettings: ClusterSettings,
        indexScopedSettings: IndexScopedSettings,
        settingsFilter: SettingsFilter,
        indexNameExpressionResolver: IndexNameExpressionResolver?,
        nodesInCluster: Supplier<DiscoveryNodes>
    ): List<RestHandler> {
        return listOf(
            RestGetMonitorAction(),
            RestDeleteMonitorAction(),
            RestIndexMonitorAction(),
            RestIndexWorkflowAction(),
            RestSearchMonitorAction(settings, clusterService),
            RestExecuteMonitorAction(),
            RestExecuteWorkflowAction(),
            RestAcknowledgeAlertAction(),
            RestAcknowledgeChainedAlertAction(),
            RestScheduledJobStatsHandler("_alerting"),
            RestSearchEmailAccountAction(),
            RestGetEmailAccountAction(),
            RestSearchEmailGroupAction(),
            RestGetEmailGroupAction(),
            RestGetDestinationsAction(),
            RestGetAlertsAction(),
            RestGetWorkflowAlertsAction(),
            RestGetFindingsAction(),
            RestGetWorkflowAction(),
            RestDeleteWorkflowAction(),
            RestGetRemoteIndexesAction(),
            RestIndexAlertingCommentAction(),
            RestSearchAlertingCommentAction(),
            RestDeleteAlertingCommentAction(),
        )
    }

    override fun getActions(): List<ActionPlugin.ActionHandler<out ActionRequest, out ActionResponse>> {
        return listOf(
            ActionPlugin.ActionHandler(ScheduledJobsStatsAction.INSTANCE, ScheduledJobsStatsTransportAction::class.java),
            ActionPlugin.ActionHandler(AlertCleanupAction.INSTANCE, TransportAlertCleanupAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.INDEX_MONITOR_ACTION_TYPE, TransportIndexMonitorAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.GET_MONITOR_ACTION_TYPE, TransportGetMonitorAction::class.java),
            ActionPlugin.ActionHandler(ExecuteMonitorAction.INSTANCE, TransportExecuteMonitorAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.SEARCH_MONITORS_ACTION_TYPE, TransportSearchMonitorAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.DELETE_MONITOR_ACTION_TYPE, TransportDeleteMonitorAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.ACKNOWLEDGE_ALERTS_ACTION_TYPE, TransportAcknowledgeAlertAction::class.java),
            ActionPlugin.ActionHandler(
                AlertingActions.ACKNOWLEDGE_CHAINED_ALERTS_ACTION_TYPE, TransportAcknowledgeChainedAlertAction::class.java
            ),
            ActionPlugin.ActionHandler(GetEmailAccountAction.INSTANCE, TransportGetEmailAccountAction::class.java),
            ActionPlugin.ActionHandler(SearchEmailAccountAction.INSTANCE, TransportSearchEmailAccountAction::class.java),
            ActionPlugin.ActionHandler(GetEmailGroupAction.INSTANCE, TransportGetEmailGroupAction::class.java),
            ActionPlugin.ActionHandler(SearchEmailGroupAction.INSTANCE, TransportSearchEmailGroupAction::class.java),
            ActionPlugin.ActionHandler(GetDestinationsAction.INSTANCE, TransportGetDestinationsAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.GET_ALERTS_ACTION_TYPE, TransportGetAlertsAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.GET_WORKFLOW_ALERTS_ACTION_TYPE, TransportGetWorkflowAlertsAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.GET_FINDINGS_ACTION_TYPE, TransportGetFindingsSearchAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.INDEX_WORKFLOW_ACTION_TYPE, TransportIndexWorkflowAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.GET_WORKFLOW_ACTION_TYPE, TransportGetWorkflowAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.DELETE_WORKFLOW_ACTION_TYPE, TransportDeleteWorkflowAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.INDEX_COMMENT_ACTION_TYPE, TransportIndexAlertingCommentAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.SEARCH_COMMENTS_ACTION_TYPE, TransportSearchAlertingCommentAction::class.java),
            ActionPlugin.ActionHandler(AlertingActions.DELETE_COMMENT_ACTION_TYPE, TransportDeleteAlertingCommentAction::class.java),
            ActionPlugin.ActionHandler(ExecuteWorkflowAction.INSTANCE, TransportExecuteWorkflowAction::class.java),
            ActionPlugin.ActionHandler(GetRemoteIndexesAction.INSTANCE, TransportGetRemoteIndexesAction::class.java),
            ActionPlugin.ActionHandler(DocLevelMonitorFanOutAction.INSTANCE, TransportDocLevelMonitorFanOutAction::class.java),
        )
    }

    override fun getNamedXContent(): List<NamedXContentRegistry.Entry> {
        return listOf(
            Monitor.XCONTENT_REGISTRY,
            SearchInput.XCONTENT_REGISTRY,
            DocLevelMonitorInput.XCONTENT_REGISTRY,
            PPLInput.XCONTENT_REGISTRY,
            QueryLevelTrigger.XCONTENT_REGISTRY,
            BucketLevelTrigger.XCONTENT_REGISTRY,
            ClusterMetricsInput.XCONTENT_REGISTRY,
            DocumentLevelTrigger.XCONTENT_REGISTRY,
            ChainedAlertTrigger.XCONTENT_REGISTRY,
            RemoteMonitorTrigger.XCONTENT_REGISTRY,
            PPLTrigger.XCONTENT_REGISTRY,
            Workflow.XCONTENT_REGISTRY
        )
    }

    override fun createComponents(
        client: Client,
        clusterService: ClusterService,
        threadPool: ThreadPool,
        resourceWatcherService: ResourceWatcherService,
        scriptService: ScriptService,
        xContentRegistry: NamedXContentRegistry,
        environment: Environment,
        nodeEnvironment: NodeEnvironment,
        namedWriteableRegistry: NamedWriteableRegistry,
        indexNameExpressionResolver: IndexNameExpressionResolver,
        repositoriesServiceSupplier: Supplier<RepositoriesService>
    ): Collection<Any> {
        // Need to figure out how to use the OpenSearch DI classes rather than handwiring things here.
        val settings = environment.settings()
        val lockService = LockService(client, clusterService)
        // Built here so AlertIndices and CommentsIndices can repair write aliases as this plugin. assignSubject gives it its identity.
        val pluginClientInstance = PluginClient(client)
        this.pluginClient = pluginClientInstance
        this.writeAliasRepair = WriteAliasRepair(pluginClientInstance, clusterService)
        alertIndices = AlertIndices(settings, client, threadPool, clusterService, writeAliasRepair = writeAliasRepair)

        val sdkClient: SdkClient = SdkClientFactory.createSdkClient(
            client,
            xContentRegistry,
            mapOf(
                REMOTE_METADATA_TYPE_KEY to REMOTE_METADATA_STORE_TYPE.get(settings),
                REMOTE_METADATA_ENDPOINT_KEY to REMOTE_METADATA_ENDPOINT.get(settings),
                REMOTE_METADATA_REGION_KEY to REMOTE_METADATA_REGION.get(settings),
                REMOTE_METADATA_SERVICE_NAME_KEY to REMOTE_METADATA_SERVICE_NAME.get(settings),
                TENANT_AWARE_KEY to MULTI_TENANCY_ENABLED.get(settings).toString()
            ),
            client.threadPool().executor(ThreadPool.Names.GENERIC)
        )

        // Initialized before the runner, whose registerConsumers() supplies its settings-driven fields.
        AlertCleanupService.initialize(client, clusterService, lockService, xContentRegistry)

        val alertService = AlertService(client, xContentRegistry, alertIndices, sdkClient)
        val triggerService = TriggerService(scriptService)
        runner = MonitorRunnerService
            .registerClusterService(clusterService)
            .registerClient(client)
            .registerNamedXContentRegistry(xContentRegistry)
            .registerindexNameExpressionResolver(indexNameExpressionResolver)
            .registerScriptService(scriptService)
            .registerSettings(settings)
            .registerThreadPool(threadPool)
            .registerAlertIndices(alertIndices)
            .registerInputService(
                InputService(
                    client,
                    scriptService,
                    namedWriteableRegistry,
                    xContentRegistry,
                    clusterService,
                    settings,
                    indexNameExpressionResolver
                )
            )
            .registerTriggerService(triggerService)
            .registerAlertService(alertService)
            .registerMustacheTemplateService(MustacheTemplateService(scriptService, settings))
            .registerDocLevelMonitorQueries(DocLevelMonitorQueries(client, clusterService))
            .registerJvmStats(JvmStats.jvmStats())
            .registerWorkflowService(WorkflowService(client, xContentRegistry))
            .registerLockService(lockService)
            .registerConsumers()
            .registerDestinationSettings()
            .registerRemoteMonitors(monitorTypeToMonitorRunners)
        scheduledJobIndices = ScheduledJobIndices(client.admin(), clusterService)
        commentsIndices = CommentsIndices(environment.settings(), client, threadPool, clusterService, writeAliasRepair)
        docLevelMonitorQueries = DocLevelMonitorQueries(client, clusterService)
        scheduler = JobScheduler(threadPool, runner)
        sweeper = JobSweeper(environment.settings(), client, clusterService, threadPool, xContentRegistry, scheduler, ALERTING_JOB_TYPES)
        destinationMigrationCoordinator = DestinationMigrationCoordinator(client, clusterService, threadPool, scheduledJobIndices)
        this.threadPool = threadPool
        this.clusterService = clusterService

        MonitorMetadataService.initialize(
            client,
            clusterService,
            xContentRegistry,
            settings,
            sdkClient
        )

        WorkflowMetadataService.initialize(
            client,
            clusterService,
            xContentRegistry,
            settings
        )

        DeleteMonitorService.initialize(client, lockService, sdkClient)

        // Backstop for a cleanup whose announcement was lost, or whose executor left the cluster mid-drain. Every node
        // schedules it, and only the node holding the cleanup task index's primary runs it.
        AlertCleanupService.scheduleResume(threadPool, AlertingSettings.ALERT_CLEANUP_RESUME_INTERVAL.get(settings))

        val providerType = AlertingSettings.JOB_QUEUE_ACCOUNT_PROVIDER_TYPE.get(settings)
        val monitorJobPoller = MonitorJobPoller(
            xContentRegistry,
            client,
            MULTI_TENANCY_ENABLED.get(settings),
            if (providerType.isNotEmpty()) JobQueueAccountIdProvider.find(providerType, settings) else null,
            REMOTE_METADATA_REGION.get(settings) ?: "",
            AlertingSettings.JOB_QUEUE_NAME.get(settings) ?: "",
            AlertingSettings.TARGET_TYPE_TO_SERVICE_NAME.get(settings).let {
                it.keySet().associateWith { key -> it.get(key) }
            },
            AlertingSettings.TENANT_ACCOUNT_ID_HEADER.get(settings) ?: "",
            AlertingSettings.TENANT_RESOURCE_ID_HEADER.get(settings).let {
                it.keySet().associateWith { key -> it.get(key) }
            }
        )

        ExternalSchedulerService.initialize(settings)
        if (AlertingSettings.EXTERNAL_SCHEDULER_ENABLED.get(settings)) {
            val region = REMOTE_METADATA_REGION.get(settings)
            val roleName = AlertingSettings.EXTERNAL_SCHEDULER_ROLE_NAME.get(settings)
            if (!region.isNullOrBlank() && roleName.isNotBlank()) {
                ExternalSchedulerService.credentialsCache = AssumeRoleCredentialsCache(
                    region,
                    "arn:aws:iam::%s:role/$roleName"
                )
            }
        }

        return listOf(
            sweeper,
            scheduler,
            runner,
            scheduledJobIndices,
            commentsIndices,
            docLevelMonitorQueries,
            destinationMigrationCoordinator,
            lockService,
            alertService,
            triggerService,
            sdkClient,
            monitorJobPoller,
            pluginClientInstance
        )
    }

    override fun assignSubject(pluginSubject: PluginSubject) {
        pluginClient?.setSubject(pluginSubject)
    }

    // Core calls this on its generic thread pool and logs anything it throws, so the repair can block that thread until it is done
    override fun onRestore(context: RestoreContext) = runBlocking { writeAliasRepair.repair(context) }

    override fun getSettings(): List<Setting<*>> {
        return listOf(
            ScheduledJobSettings.REQUEST_TIMEOUT,
            ScheduledJobSettings.SWEEP_BACKOFF_MILLIS,
            ScheduledJobSettings.SWEEP_BACKOFF_RETRY_COUNT,
            ScheduledJobSettings.SWEEP_PERIOD,
            ScheduledJobSettings.SWEEP_PAGE_SIZE,
            ScheduledJobSettings.SWEEPER_ENABLED,
            ScheduledJobSettings.SWEEP_ORPHAN_RECONCILIATION_ENABLED,
            LegacyOpenDistroScheduledJobSettings.REQUEST_TIMEOUT,
            LegacyOpenDistroScheduledJobSettings.SWEEP_BACKOFF_MILLIS,
            LegacyOpenDistroScheduledJobSettings.SWEEP_BACKOFF_RETRY_COUNT,
            LegacyOpenDistroScheduledJobSettings.SWEEP_PERIOD,
            LegacyOpenDistroScheduledJobSettings.SWEEP_PAGE_SIZE,
            LegacyOpenDistroScheduledJobSettings.SWEEPER_ENABLED,
            AlertingSettings.INPUT_TIMEOUT,
            AlertingSettings.INDEX_TIMEOUT,
            AlertingSettings.BULK_TIMEOUT,
            AlertingSettings.ALERT_BACKOFF_MILLIS,
            AlertingSettings.ALERT_BACKOFF_COUNT,
            AlertingSettings.MOVE_ALERTS_BACKOFF_MILLIS,
            AlertingSettings.MOVE_ALERTS_BACKOFF_COUNT,
            AlertingSettings.ALERT_CLEANUP_RESUME_INTERVAL,
            AlertingSettings.ALERT_HISTORY_ENABLED,
            AlertingSettings.ALERT_HISTORY_ROLLOVER_PERIOD,
            AlertingSettings.ALERT_HISTORY_INDEX_MAX_AGE,
            AlertingSettings.ALERT_HISTORY_MAX_DOCS,
            AlertingSettings.ALERT_HISTORY_RETENTION_PERIOD,
            AlertingSettings.ALERTING_MAX_MONITORS,
            AlertingSettings.MAX_TRIGGERS_PER_MONITOR,
            AlertingSettings.PERCOLATE_QUERY_DOCS_SIZE_MEMORY_PERCENTAGE_LIMIT,
            AlertingSettings.DOC_LEVEL_MONITOR_FAN_OUT_NODES,
            DOC_LEVEL_MONITOR_SHARD_FETCH_SIZE,
            AlertingSettings.PERCOLATE_QUERY_MAX_NUM_DOCS_IN_MEMORY,
            AlertingSettings.DOC_LEVEL_MONITOR_FANOUT_MAX_DURATION,
            AlertingSettings.DOC_LEVEL_MONITOR_EXECUTION_MAX_DURATION,
            AlertingSettings.REQUEST_TIMEOUT,
            AlertingSettings.MAX_ACTION_THROTTLE_VALUE,
            AlertingSettings.FILTER_BY_BACKEND_ROLES,
            AlertingSettings.EXCLUDED_BACKEND_ROLES,
            AlertingSettings.FILTER_BY_BACKEND_ROLES_ACCESS_STRATEGY,
            AlertingSettings.MAX_ACTIONABLE_ALERT_COUNT,
            LegacyOpenDistroAlertingSettings.INPUT_TIMEOUT,
            LegacyOpenDistroAlertingSettings.INDEX_TIMEOUT,
            LegacyOpenDistroAlertingSettings.BULK_TIMEOUT,
            LegacyOpenDistroAlertingSettings.ALERT_BACKOFF_MILLIS,
            LegacyOpenDistroAlertingSettings.ALERT_BACKOFF_COUNT,
            LegacyOpenDistroAlertingSettings.MOVE_ALERTS_BACKOFF_MILLIS,
            LegacyOpenDistroAlertingSettings.MOVE_ALERTS_BACKOFF_COUNT,
            LegacyOpenDistroAlertingSettings.ALERT_HISTORY_ENABLED,
            LegacyOpenDistroAlertingSettings.ALERT_HISTORY_ROLLOVER_PERIOD,
            LegacyOpenDistroAlertingSettings.ALERT_HISTORY_INDEX_MAX_AGE,
            LegacyOpenDistroAlertingSettings.ALERT_HISTORY_MAX_DOCS,
            LegacyOpenDistroAlertingSettings.ALERT_HISTORY_RETENTION_PERIOD,
            LegacyOpenDistroAlertingSettings.ALERTING_MAX_MONITORS,
            LegacyOpenDistroAlertingSettings.REQUEST_TIMEOUT,
            LegacyOpenDistroAlertingSettings.MAX_ACTION_THROTTLE_VALUE,
            LegacyOpenDistroAlertingSettings.FILTER_BY_BACKEND_ROLES,
            AlertingSettings.DOC_LEVEL_MONITOR_FETCH_ONLY_QUERY_FIELDS_ENABLED,
            DestinationSettings.EMAIL_USERNAME,
            DestinationSettings.EMAIL_PASSWORD,
            DestinationSettings.ALLOW_LIST,
            DestinationSettings.HOST_DENY_LIST,
            LegacyOpenDistroDestinationSettings.EMAIL_USERNAME,
            LegacyOpenDistroDestinationSettings.EMAIL_PASSWORD,
            LegacyOpenDistroDestinationSettings.ALLOW_LIST,
            LegacyOpenDistroDestinationSettings.HOST_DENY_LIST,
            AlertingSettings.FINDING_HISTORY_ENABLED,
            AlertingSettings.FINDING_HISTORY_MAX_DOCS,
            AlertingSettings.FINDING_HISTORY_INDEX_MAX_AGE,
            AlertingSettings.FINDING_HISTORY_ROLLOVER_PERIOD,
            AlertingSettings.FINDING_HISTORY_RETENTION_PERIOD,
            AlertingSettings.FINDINGS_INDEXING_BATCH_SIZE,
            AlertingSettings.CROSS_CLUSTER_MONITORING_ENABLED,
            AlertingSettings.ALERTING_COMMENTS_ENABLED,
            AlertingSettings.COMMENTS_HISTORY_MAX_DOCS,
            AlertingSettings.COMMENTS_HISTORY_INDEX_MAX_AGE,
            AlertingSettings.COMMENTS_HISTORY_ROLLOVER_PERIOD,
            AlertingSettings.COMMENTS_HISTORY_RETENTION_PERIOD,
            AlertingSettings.COMMENTS_MAX_CONTENT_SIZE,
            AlertingSettings.MAX_COMMENTS_PER_ALERT,
            AlertingSettings.MAX_COMMENTS_PER_NOTIFICATION,
            AlertingSettings.NOTIFICATION_CONTEXT_RESULTS_ALLOWED_ROLES,
            AlertingSettings.MULTI_TENANCY_ENABLED,
            AlertingSettings.REMOTE_METADATA_STORE_TYPE,
            AlertingSettings.REMOTE_METADATA_ENDPOINT,
            AlertingSettings.REMOTE_METADATA_REGION,
            AlertingSettings.REMOTE_METADATA_SERVICE_NAME,
            AlertingSettings.MAX_PPL_TRIGGERS_PER_MONITOR,
            AlertingSettings.PPL_QUERY_EXECUTION_MAX_DURATION,
            AlertingSettings.PPL_MAX_QUERY_LENGTH,
            AlertingSettings.PPL_QUERY_RESULTS_MAX_DATAROWS,
            AlertingSettings.PPL_QUERY_RESULTS_MAX_SIZE,
            AlertingSettings.NOTIFICATION_SUBJECT_SOURCE_MAX_LENGTH,
            AlertingSettings.NOTIFICATION_MESSAGE_SOURCE_MAX_LENGTH,
            AlertingSettings.MULTI_TENANT_TRIGGER_EVAL_ENABLED,
            AlertingSettings.EXTERNAL_SCHEDULER_ENABLED,
            AlertingSettings.EXTERNAL_SCHEDULER_ACCOUNT_ID,
            AlertingSettings.JOB_QUEUE_NAME,
            AlertingSettings.JOB_QUEUE_MESSAGE_GROUP_KEY_NAME,
            AlertingSettings.EXTERNAL_SCHEDULER_ROLE_NAME,
            AlertingSettings.EXTERNAL_SCHEDULER_EXECUTION_ROLE_NAME,
            AlertingSettings.JOB_QUEUE_ACCOUNT_ID,
            AlertingSettings.JOB_QUEUE_ACCOUNT_PROVIDER_TYPE,
            AlertingSettings.TARGET_TYPE_TO_SERVICE_NAME,
            AlertingSettings.TENANT_ACCOUNT_ID_HEADER,
            AlertingSettings.TENANT_RESOURCE_ID_HEADER
        )
    }

    override fun onIndexModule(indexModule: IndexModule) {
        if (indexModule.index.name == ScheduledJob.SCHEDULED_JOBS_INDEX) {
            indexModule.addIndexOperationListener(sweeper)
        }
    }

    override fun getContexts(): List<ScriptContext<*>> {
        return listOf(TriggerScript.CONTEXT)
    }

    override fun getSystemIndexDescriptors(settings: Settings): Collection<SystemIndexDescriptor> {
        return listOf(
            SystemIndexDescriptor(ALL_ALERT_INDEX_PATTERN, "Alerting Plugin system index pattern"),
            SystemIndexDescriptor(ALL_FINDING_INDEX_PATTERN, "Alerting Findings system index pattern"),
            SystemIndexDescriptor(SCHEDULED_JOBS_INDEX, "Alerting Plugin Configuration index"),
            SystemIndexDescriptor(ALL_COMMENTS_INDEX_PATTERN, "Alerting Comments system index pattern"),
            SystemIndexDescriptor("${ScheduledJob.DOC_LEVEL_QUERIES_INDEX}*", "Alerting doc-level query index pattern"),
            SystemIndexDescriptor(LockService.LOCK_INDEX_NAME, "Alerting job lock index"),
            SystemIndexDescriptor(AlertCleanupService.CLEANUP_TASK_INDEX, "Alerting alert cleanup task index")
        )
    }

    override fun reload(settings: Settings) {
        runner.reloadDestinationSettings(settings)
    }

    override fun getPipelineAggregations(): List<SearchPlugin.PipelineAggregationSpec> {
        return listOf(
            SearchPlugin.PipelineAggregationSpec(
                BucketSelectorExtAggregationBuilder.NAME,
                { sin: StreamInput -> BucketSelectorExtAggregationBuilder(sin) },
                { parser: XContentParser, agg_name: String -> BucketSelectorExtAggregationBuilder.parse(agg_name, parser) }
            ).addResultReader({ sin: StreamInput -> BucketSelectorIndices(sin) })
        )
    }

    override fun loadExtensions(loader: ExtensiblePlugin.ExtensionLoader) {
        for (monitorExtension in loader.loadExtensions(RemoteMonitorRunnerExtension::class.java)) {
            val monitorTypesToMonitorRunners = monitorExtension.getMonitorTypesToMonitorRunners()

            for (monitorTypeToMonitorRunner in monitorTypesToMonitorRunners) {
                val monitorType = monitorTypeToMonitorRunner.key
                val monitorRunner = monitorTypeToMonitorRunner.value

                if (!this.monitorTypeToMonitorRunners.containsKey(monitorType)) {
                    val monitorRegistry = RemoteMonitorRegistry(monitorType, monitorRunner)
                    this.monitorTypeToMonitorRunners[monitorType] = monitorRegistry
                }
            }
        }
    }
}
