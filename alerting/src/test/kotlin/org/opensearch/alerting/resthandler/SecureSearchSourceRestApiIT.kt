/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.resthandler

import org.junit.After
import org.junit.BeforeClass
import org.opensearch.alerting.AlertingRestTestCase
import org.opensearch.client.Request
import org.opensearch.client.ResponseException
import org.opensearch.client.RestClient
import org.opensearch.commons.rest.SecureRestClientBuilder

/**
 * Checks that the alerting search APIs accept only the reviewed parts of a search source, for a user whose role does
 * not cover the index that a query part would read.
 */
class SecureSearchSourceRestApiIT : AlertingRestTestCase() {

    companion object {
        @BeforeClass
        @JvmStatic
        fun setup() {
            org.junit.Assume.assumeTrue(System.getProperty("security", "false")!!.toBoolean())
        }

        private const val TARGET = "search-source-target"
        private const val ROLE = "search_source_role"
        private const val USER = "search_source_user"
        private const val USER_PASSWORD = "Search-S0urce-Passw0rd!"

        private val SEARCH_APIS = listOf(
            "_plugins/_alerting/monitors/_search",
            "_plugins/_alerting/comments/_search",
            "_plugins/_alerting/destinations/email_accounts/_search",
            "_plugins/_alerting/destinations/email_groups/_search"
        )
    }

    private var monitorId = ""

    private fun call(client: RestClient, method: String, path: String, body: String? = null): Pair<Int, String> {
        val request = Request(method, path)
        if (body != null) request.setJsonEntity(body)
        return try {
            val response = client.performRequest(request)
            Pair(response.statusLine.statusCode, response.entity?.content?.readAllBytes()?.let { String(it) } ?: "")
        } catch (e: ResponseException) {
            Pair(e.response.statusLine.statusCode, String(e.response.entity.content.readAllBytes()))
        }
    }

    private fun admin(method: String, path: String, body: String? = null): String {
        val (status, out) = call(client(), method, path, body)
        assertTrue("$method $path returned $status: $out", status in 200..299)
        return out
    }

    private fun hits(body: String): Int =
        Regex("\"total\"\\s*:\\s*\\{\\s*\"value\"\\s*:\\s*(\\d+)").find(body)?.groupValues?.get(1)?.toInt() ?: -1

    private fun lookup(docId: String) =
        """{"query":{"terms":{"_id":{"index":"$TARGET","id":"$docId","path":"ids"}}}}"""

    /** Creates a monitor, an index the role covers only through [indexPermissions], and the user with the role. */
    private fun setUpUser(indexPermissions: String) {
        admin("PUT", "_cluster/settings", """{"persistent":{"plugins.alerting.comments_enabled":true}}""")
        admin(
            "PUT", TARGET,
            """{"mappings":{"properties":{"ids":{"type":"keyword"},"team":{"type":"keyword"},
            "secret":{"type":"keyword"},"email":{"type":"keyword"}}}}"""
        )
        monitorId = Regex("\"_id\"\\s*:\\s*\"([^\"]+)\"").find(
            admin(
                "POST", "_plugins/_alerting/monitors",
                """{"type":"monitor","monitor_type":"query_level_monitor","name":"search-source-monitor","enabled":false,
                "schedule":{"period":{"interval":1,"unit":"MINUTES"}},
                "inputs":[{"search":{"indices":["$TARGET"],"query":{"size":0,"query":{"match_all":{}}}}}],"triggers":[]}"""
            )
        )!!.groupValues[1]
        admin("PUT", "$TARGET/_doc/team-a?refresh=true", """{"ids":["$monitorId"],"team":"a","secret":"s1","email":"a@example.com"}""")
        admin("PUT", "$TARGET/_doc/team-b?refresh=true", """{"ids":["$monitorId"],"team":"b","secret":"s2","email":"b@example.com"}""")
        admin(
            "PUT", "_plugins/_security/api/roles/$ROLE",
            """{"cluster_permissions":["cluster:admin/opendistro/alerting/*","cluster:admin/opensearch/alerting/*"],
            "index_permissions":[$indexPermissions]}"""
        )
        admin("PUT", "_plugins/_security/api/internalusers/$USER", """{"password":"$USER_PASSWORD","backend_roles":[]}""")
        admin("PUT", "_plugins/_security/api/rolesmapping/$ROLE", """{"users":["$USER"]}""")
    }

    private fun userClient(): RestClient =
        SecureRestClientBuilder(clusterHosts.toTypedArray(), isHttps(), USER, USER_PASSWORD).setSocketTimeout(60000).build()

    @After
    fun cleanUp() {
        call(client(), "DELETE", "_plugins/_security/api/rolesmapping/$ROLE")
        call(client(), "DELETE", "_plugins/_security/api/roles/$ROLE")
        call(client(), "DELETE", "_plugins/_security/api/internalusers/$USER")
        call(client(), "DELETE", TARGET)
    }

    fun `test every search API refuses a terms lookup on an index the user cannot read`() {
        setUpUser("")
        userClient().use { user ->
            assertEquals(403, call(user, "GET", "$TARGET/_search").first)
            for (api in SEARCH_APIS) {
                val (status, body) = call(user, "POST", api, lookup("team-a"))
                assertEquals("$api: $body", 400, status)
                assertTrue("$api: $body", body.contains("a terms query with a lookup"))
            }
        }
    }

    fun `test other parts that read documents are refused`() {
        setUpUser("")
        val refused = mapOf(
            """{"query":{"more_like_this":{"like":[{"_index":"$TARGET","_id":"team-a"}],"min_term_freq":1,"min_doc_freq":1}}}"""
                to "query [more_like_this]",
            """{"query":{"wrapper":{"query":"eyJtYXRjaF9hbGwiOnt9fQ=="}}}""" to "query [wrapper]",
            """{"post_filter":{"terms":{"_id":{"index":"$TARGET","id":"team-a","path":"ids"}}}}""" to "source field [post_filter]",
            """{"aggs":{"a":{"filter":{"terms":{"_id":{"index":"$TARGET","id":"team-a","path":"ids"}}}}}}"""
                to "a terms query with a lookup",
            """{"query":{"match_all":{}},"search_pipeline":{"request_processors":[{"filter_query":{"query":
            {"terms":{"_id":{"index":"$TARGET","id":"team-a","path":"ids"}}}}}]}}""" to "source field [search_pipeline]"
        )
        userClient().use { user ->
            for ((body, part) in refused) {
                val (status, out) = call(user, "POST", SEARCH_APIS[0], body)
                assertEquals("$body: $out", 400, status)
                assertTrue("$body: $out", out.contains(part))
            }
        }
    }

    fun `test the monitor list search of the dashboards plugin still finds the monitor`() {
        setUpUser("")
        userClient().use { user ->
            val (status, body) = call(
                user, "POST", SEARCH_APIS[0],
                """{"seq_no_primary_term":true,"version":true,"size":1000,"sort":[{"monitor.name.keyword":"desc"}],
                "query":{"bool":{"must":[{"bool":{"should":[{"bool":{"must":[{"wildcard":{"monitor.name.keyword":
                {"value":"*search-source*","case_insensitive":true}}}]}}],"minimum_should_match":1}},
                {"terms":{"_id":["$monitorId"]}}]}},
                "aggregations":{"associated_composite_monitors":{"nested":{"path":"workflow.inputs.composite_input.sequence.delegates"},
                "aggs":{"monitor_ids":{"terms":{"field":"workflow.inputs.composite_input.sequence.delegates.monitor_id"}}}}}}"""
            )
            assertEquals(body, 200, status)
            assertEquals(body, 1, hits(body))
        }
    }

    fun `test a user with document, field and masking rules on an index cannot read past them through a search API`() {
        setUpUser(
            """{"index_patterns":["$TARGET"],"dls":"{\"term\":{\"team\":\"a\"}}","fls":["~secret"],
            "masked_fields":["email"],"allowed_actions":["read"]}"""
        )
        userClient().use { user ->
            // Control: the role applies when the user reads the index directly.
            val (directStatus, direct) = call(user, "GET", "$TARGET/_search")
            assertEquals(direct, 200, directStatus)
            assertEquals(direct, 1, hits(direct))
            assertFalse(direct, direct.contains("\"secret\""))
            assertFalse(direct, direct.contains("a@example.com"))
            for (api in SEARCH_APIS) {
                for (docId in listOf("team-a", "team-b")) {
                    val (status, body) = call(user, "POST", api, lookup(docId))
                    assertEquals("$api $docId: $body", 400, status)
                }
            }
        }
    }
}
