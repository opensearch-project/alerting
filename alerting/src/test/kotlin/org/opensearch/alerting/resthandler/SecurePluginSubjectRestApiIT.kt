/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.resthandler

import org.apache.hc.core5.http.ContentType
import org.apache.hc.core5.http.io.entity.StringEntity
import org.junit.After
import org.junit.Before
import org.junit.BeforeClass
import org.opensearch.alerting.ALERTING_BASE_URI
import org.opensearch.alerting.ALERTING_FULL_ACCESS_ROLE
import org.opensearch.alerting.AlertingPlugin.Companion.EMAIL_ACCOUNT_BASE_URI
import org.opensearch.alerting.AlertingPlugin.Companion.EMAIL_GROUP_BASE_URI
import org.opensearch.alerting.AlertingRestTestCase
import org.opensearch.alerting.WORKFLOW_ALERTING_BASE_URI
import org.opensearch.alerting.makeRequest
import org.opensearch.alerting.randomAlert
import org.opensearch.alerting.randomDocumentLevelMonitor
import org.opensearch.alerting.randomQueryLevelMonitor
import org.opensearch.alerting.randomWorkflow
import org.opensearch.alerting.settings.AlertingSettings.Companion.ALERTING_COMMENTS_ENABLED
import org.opensearch.client.Request
import org.opensearch.client.RestClient
import org.opensearch.commons.alerting.model.Alert
import org.opensearch.commons.alerting.model.DocLevelMonitorInput
import org.opensearch.commons.alerting.model.DocLevelQuery
import org.opensearch.commons.alerting.model.Monitor
import org.opensearch.commons.alerting.model.ScheduledJob
import org.opensearch.commons.alerting.model.SearchInput
import org.opensearch.commons.rest.SecureRestClientBuilder
import org.opensearch.core.rest.RestStatus
import org.opensearch.index.query.QueryBuilders
import org.opensearch.search.builder.SearchSourceBuilder
import java.time.Instant
import java.time.OffsetDateTime
import java.util.concurrent.TimeUnit

/**
 * Checks that the API paths read and write alerting's system indices as the alerting plugin subject, for a user that
 * has only `alerting_full_access` and read access to the monitored index.
 *
 * The security plugin audits a request only when it evaluates it. It does not evaluate a local request with no user,
 * which a stashed context sends, so the plugin subject is the only way that a config, alerts or comments index request
 * appears in the audit log with the plugin principal as its effective user.
 *
 * Runs with and without `resource_sharing.enabled`. With resource sharing on, the sharing record of a monitor or a
 * workflow names the user that created it.
 */
class SecurePluginSubjectRestApiIT : AlertingRestTestCase() {

    companion object {
        @BeforeClass
        @JvmStatic
        fun setup() {
            org.junit.Assume.assumeTrue(System.getProperty("security", "false")!!.toBoolean())
        }

        private const val PLUGIN_PRINCIPAL = "plugin:org.opensearch.alerting.AlertingPlugin"
        private const val USER = "plugin_subject_user"
        private const val TEST_INDEX = "plugin_subject_test_index"
        private const val TEST_INDEX_ROLE = "plugin_subject_test_index_role"
        private const val AUDIT_INDEX_PATTERN = "security-auditlog-*"
        private const val COMMENTS_INDEX_PREFIX = ".opensearch-alerting-comments"
    }

    private var userClient: RestClient? = null
    private var auditConfig: Map<String, Any>? = null

    @Before
    fun setupUserAndAudit() {
        try {
            createTestIndex(TEST_INDEX)
        } catch (_: Exception) {
            // created by an earlier test in this class
        }
        createIndexRole(TEST_INDEX_ROLE, TEST_INDEX)
        putInternalUser(USER)
        mapUserToRole(ALERTING_FULL_ACCESS_ROLE, USER)
        mapUserToRole(TEST_INDEX_ROLE, USER)
        userClient = SecureRestClientBuilder(clusterHosts.toTypedArray(), isHttps(), USER, password)
            .setSocketTimeout(60000)
            .setConnectionRequestTimeout(180000)
            .build()
        auditConfig = enableTransportGrantedPrivilegesAudit()
    }

    @After
    fun cleanupUserAndAudit() {
        userClient?.close()
        auditConfig?.let { putAuditConfig(it) }
        deleteRoleMapping(TEST_INDEX_ROLE)
        deleteRoleMapping(ALERTING_FULL_ACCESS_ROLE)
        deleteRole(TEST_INDEX_ROLE)
        deleteUser(USER)
    }

    fun `test monitor create, update, get and delete run as the plugin subject`() {
        var since = Instant.now()
        val monitor = createMonitorAs(queryLevelMonitor())
        assertPluginSubjectRequest(since, "indices:data/write/index", ScheduledJob.SCHEDULED_JOBS_INDEX, docId = null)
        assertSharingRecordOwner(monitor.id)

        since = Instant.now()
        val updated = userClient!!.makeRequest(
            "PUT", "$ALERTING_BASE_URI/${monitor.id}?refresh=true", emptyMap(), monitor.copy(name = "renamed").toHttpEntity()
        )
        assertEquals(RestStatus.OK, updated.restStatus())
        assertPluginSubjectRequest(since, "indices:data/read/get", ScheduledJob.SCHEDULED_JOBS_INDEX, monitor.id)
        assertPluginSubjectRequest(since, "indices:data/write/index", ScheduledJob.SCHEDULED_JOBS_INDEX, monitor.id)

        since = Instant.now()
        val read = userClient!!.makeRequest("GET", "$ALERTING_BASE_URI/${monitor.id}")
        assertEquals(RestStatus.OK, read.restStatus())
        assertEquals("renamed", (read.asMap()["monitor"] as Map<*, *>)["name"])
        assertPluginSubjectRequest(since, "indices:data/read/get", ScheduledJob.SCHEDULED_JOBS_INDEX, monitor.id)

        since = Instant.now()
        val deleted = userClient!!.makeRequest("DELETE", "$ALERTING_BASE_URI/${monitor.id}?refresh=true")
        assertEquals(RestStatus.OK, deleted.restStatus())
        assertPluginSubjectRequest(since, "indices:data/write/delete", ScheduledJob.SCHEDULED_JOBS_INDEX, monitor.id)
        assertPluginSubjectRequest(since, "indices:data/write/delete", ScheduledJob.SCHEDULED_JOBS_INDEX, "${monitor.id}-metadata")
    }

    fun `test doc-level monitor update replaces its queries as the plugin subject`() {
        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val monitor = createMonitorAs(
            randomDocumentLevelMonitor(
                inputs = listOf(DocLevelMonitorInput("description", listOf(TEST_INDEX), listOf(docQuery))),
                triggers = listOf(),
                enabled = false,
                user = null
            )
        )

        val since = Instant.now()
        val updated = userClient!!.makeRequest(
            "PUT", "$ALERTING_BASE_URI/${monitor.id}?refresh=true", emptyMap(), monitor.copy(name = "renamed").toHttpEntity()
        )
        assertEquals(RestStatus.OK, updated.restStatus())
        assertPluginSubjectRequest(since, "indices:data/write/delete/byquery", ScheduledJob.DOC_LEVEL_QUERIES_INDEX, docId = null)
    }

    fun `test workflow create, update and get run as the plugin subject`() {
        val monitor = createMonitorAs(queryLevelMonitor())

        var since = Instant.now()
        val workflow = createWorkflowWithClient(
            userClient!!, randomWorkflow(monitorIds = listOf(monitor.id), enabled = false, user = null)
        )
        assertPluginSubjectRequest(since, "indices:data/write/index", ScheduledJob.SCHEDULED_JOBS_INDEX, docId = null)
        assertPluginSubjectRequest(since, "indices:data/write/index", ScheduledJob.SCHEDULED_JOBS_INDEX, "${workflow.id}-metadata")
        assertSharingRecordOwner(workflow.id)

        // The monitor lists the workflows that use it. That search keeps the caller's headers, so with resource sharing
        // on it returns only the workflows that the caller can see.
        since = Instant.now()
        val delegate = userClient!!.makeRequest("GET", "$ALERTING_BASE_URI/${monitor.id}")
        val associated = delegate.asMap()["associated_workflows"] as List<*>
        assertEquals(listOf(workflow.id), associated.map { (it as Map<*, *>)["id"] })
        assertPluginSubjectRequest(since, "indices:data/read/search", ScheduledJob.SCHEDULED_JOBS_INDEX, docId = null)

        since = Instant.now()
        val updated = userClient!!.makeRequest(
            "PUT", "$WORKFLOW_ALERTING_BASE_URI/${workflow.id}?refresh=true", emptyMap(), workflow.copy(name = "renamed").toHttpEntity()
        )
        assertEquals(RestStatus.OK, updated.restStatus())
        assertPluginSubjectRequest(since, "indices:data/read/get", ScheduledJob.SCHEDULED_JOBS_INDEX, workflow.id)
        assertPluginSubjectRequest(since, "indices:data/write/index", ScheduledJob.SCHEDULED_JOBS_INDEX, workflow.id)

        since = Instant.now()
        val read = userClient!!.makeRequest("GET", "$WORKFLOW_ALERTING_BASE_URI/${workflow.id}")
        assertEquals(RestStatus.OK, read.restStatus())
        assertEquals("renamed", (read.asMap()["workflow"] as Map<*, *>)["name"])
        assertPluginSubjectRequest(since, "indices:data/read/get", ScheduledJob.SCHEDULED_JOBS_INDEX, workflow.id)

        // The delete body moves to the plugin subject with the run paths, so only its result is checked here
        val deleted = userClient!!.makeRequest("DELETE", "$WORKFLOW_ALERTING_BASE_URI/${workflow.id}?refresh=true")
        assertEquals(RestStatus.OK, deleted.restStatus())
    }

    fun `test comment create and search run as the plugin subject`() {
        client().updateSettings(ALERTING_COMMENTS_ENABLED.key, "true")
        putAlertMappings()
        val monitor = createMonitorAs(queryLevelMonitor())
        val alert = createAlert(randomAlert(monitor).copy(state = Alert.State.ACTIVE))

        var since = Instant.now()
        createAlertComment(alert.id, "comment", userClient!!)
        assertPluginSubjectRequest(since, "indices:data/write/index", COMMENTS_INDEX_PREFIX, docId = null)

        since = Instant.now()
        val search = SearchSourceBuilder().query(QueryBuilders.matchAllQuery())
        val hits = searchAlertComments(search, userClient!!).map()["hits"] as Map<*, *>
        assertEquals(1, ((hits["total"] as Map<*, *>)["value"] as Number).toInt())
        assertPluginSubjectRequest(since, "indices:data/read/search", COMMENTS_INDEX_PREFIX, docId = null)
    }

    fun `test email account and email group search run as the plugin subject`() {
        val emailAccount = createRandomEmailAccount(refresh = true)
        val emailGroup = createRandomEmailGroup(refresh = true)

        listOf(EMAIL_ACCOUNT_BASE_URI to emailAccount.id, EMAIL_GROUP_BASE_URI to emailGroup.id).forEach { (uri, id) ->
            val since = Instant.now()
            val response = userClient!!.makeRequest(
                "POST", "$uri/_search", emptyMap(), StringEntity("""{"query": {"ids": {"values": ["$id"]}}}""", ContentType.APPLICATION_JSON)
            )
            assertEquals(RestStatus.OK, response.restStatus())
            val hits = ((response.asMap()["hits"] as Map<*, *>)["total"] as Map<*, *>)["value"] as Number
            // With resource sharing on, the security plugin filters a plugin subject search of the config index by the
            // caller's sharing principals, and email accounts and email groups have none
            assertEquals(if (isResourceSharingEnabled()) 0 else 1, hits.toInt())
            assertPluginSubjectRequest(since, "indices:data/read/search", ScheduledJob.SCHEDULED_JOBS_INDEX, docId = null)
        }
    }

    fun `test email account and email group get run as the plugin subject`() {
        val emailAccount = createRandomEmailAccount(refresh = true)
        val emailGroup = createRandomEmailGroup(refresh = true)

        var since = Instant.now()
        val account = userClient!!.makeRequest("GET", "$EMAIL_ACCOUNT_BASE_URI/${emailAccount.id}")
        assertEquals(RestStatus.OK, account.restStatus())
        assertPluginSubjectRequest(since, "indices:data/read/get", ScheduledJob.SCHEDULED_JOBS_INDEX, emailAccount.id)

        since = Instant.now()
        val group = userClient!!.makeRequest("GET", "$EMAIL_GROUP_BASE_URI/${emailGroup.id}")
        assertEquals(RestStatus.OK, group.restStatus())
        assertPluginSubjectRequest(since, "indices:data/read/get", ScheduledJob.SCHEDULED_JOBS_INDEX, emailGroup.id)
    }

    private fun queryLevelMonitor(): Monitor = randomQueryLevelMonitor(
        inputs = listOf(SearchInput(listOf(TEST_INDEX), SearchSourceBuilder().query(QueryBuilders.matchAllQuery()))),
        enabled = false
    )

    /** Creates [monitor] as [USER], without the admin read that the base helper does after the write. */
    private fun createMonitorAs(monitor: Monitor): Monitor {
        val response = userClient!!.makeRequest("POST", "$ALERTING_BASE_URI?refresh=true", emptyMap(), monitor.toHttpEntity())
        assertEquals(RestStatus.CREATED, response.restStatus())
        val id = response.asMap()["_id"] as String
        if (isResourceSharingEnabled()) waitForResourceSharingEntry(id)
        return monitor.copy(id = id)
    }

    /** With resource sharing on, the sharing record of [resourceId] names [USER] as the creator. */
    private fun assertSharingRecordOwner(resourceId: String) {
        if (!isResourceSharingEnabled()) return
        val source = adminClient().makeRequest("GET", "/$configSharingIndex/_doc/$resourceId").asMap()["_source"] as Map<*, *>
        assertEquals(USER, (source["created_by"] as Map<*, *>)["user"])
    }

    /**
     * Waits for an audit event, logged at or after [since], of a request that the plugin subject sent with [privilege] on
     * an index that starts with [index]. [docId] is the document id the request names; null matches a request with no id.
     */
    private fun assertPluginSubjectRequest(since: Instant, privilege: String, index: String, docId: String?) {
        var seen: List<Map<String, Any?>> = emptyList()
        try {
            assertBusy(
                {
                    seen = grantedEvents(since, PLUGIN_PRINCIPAL)
                    assertTrue(
                        seen.any { event ->
                            event["audit_request_privilege"] == privilege &&
                                event["audit_trace_doc_id"] == docId &&
                                indicesOf(event).any { it.startsWith(index) }
                        }
                    )
                },
                30,
                TimeUnit.SECONDS
            )
        } catch (e: AssertionError) {
            // The users of every granted event in the window show that the audit log records requests
            val usersInWindow = grantedEvents(since, null).groupingBy { it["audit_request_effective_user"] }.eachCount()
            throw AssertionError(
                "No audit event of [$privilege] on [$index] for doc [$docId] by $PLUGIN_PRINCIPAL since $since. Events by the " +
                    "plugin subject: ${seen.map { listOf(it["audit_request_privilege"], indicesOf(it), it["audit_trace_doc_id"]) }}. " +
                    "Granted events by user in the same window: $usersInWindow",
                e
            )
        }
    }

    /** Returns the granted-privileges audit events logged at or after [since], of [user] when it is not null. */
    @Suppress("UNCHECKED_CAST")
    private fun grantedEvents(since: Instant, user: String?): List<Map<String, Any?>> {
        adminClient().makeRequest("POST", "/$AUDIT_INDEX_PATTERN/_refresh")
        val userFilter = user?.let { """{ "match_phrase": { "audit_request_effective_user": "$it" } },""" }.orEmpty()
        val query = """
            {
              "size": 10000,
              "query": {
                "bool": {
                  "filter": [
                    $userFilter
                    { "match_phrase": { "audit_category": "GRANTED_PRIVILEGES" } }
                  ]
                }
              }
            }
        """.trimIndent()
        val response = adminClient().makeRequest(
            "POST", "/$AUDIT_INDEX_PATTERN/_search", emptyMap(), StringEntity(query, ContentType.APPLICATION_JSON)
        )
        val hits = (response.asMap()["hits"] as Map<String, Any>)["hits"] as List<Map<String, Any>>
        return hits.map { it["_source"] as Map<String, Any?> }
            .filter { !OffsetDateTime.parse(it["@timestamp"] as String).toInstant().isBefore(since) }
    }

    private fun indicesOf(event: Map<String, Any?>): List<String> =
        listOf("audit_trace_indices", "audit_trace_resolved_indices").flatMap { (event[it] as? List<*>).orEmpty().map(Any?::toString) }

    /**
     * Turns on the audit of granted transport requests, which the default audit configuration leaves out, and returns
     * the configuration to restore after the test.
     */
    @Suppress("UNCHECKED_CAST")
    private fun enableTransportGrantedPrivilegesAudit(): Map<String, Any> {
        val original = adminClient().makeRequest("GET", "/_plugins/_security/api/audit").asMap()["config"] as Map<String, Any>
        val audit = (original["audit"] as Map<String, Any>).toMutableMap()
        audit["enable_transport"] = true
        audit["resolve_indices"] = true
        // Newer security versions also read a combined list, so take the category out of every list that is set
        listOf("disabled_categories", "disabled_transport_categories").forEach { key ->
            (audit[key] as? List<*>)?.let { categories -> audit[key] = categories.filter { it != "GRANTED_PRIVILEGES" } }
        }
        putAuditConfig(original.toMutableMap().apply { put("enabled", true); put("audit", audit) })
        return original
    }

    private fun putAuditConfig(config: Map<String, Any>) {
        val body = org.opensearch.common.xcontent.XContentFactory.jsonBuilder().map(config).toString()
        val response = adminClient().makeRequest(
            "PUT", "/_plugins/_security/api/audit/config", emptyMap(), StringEntity(body, ContentType.APPLICATION_JSON)
        )
        assertEquals(RestStatus.OK, response.restStatus())
    }

    private fun putInternalUser(name: String) {
        val request = Request("PUT", "/_plugins/_security/api/internalusers/$name")
        request.setJsonEntity("""{ "password": "$password", "backend_roles": [], "attributes": {} }""")
        adminClient().performRequest(request)
    }

    /** Maps [user] to [role], which replaces any earlier mapping of the role. */
    private fun mapUserToRole(role: String, user: String) {
        val request = Request("PUT", "/_plugins/_security/api/rolesmapping/$role")
        request.setJsonEntity("""{ "backend_roles": [], "hosts": [], "users": ["$user"] }""")
        adminClient().performRequest(request)
    }
}
