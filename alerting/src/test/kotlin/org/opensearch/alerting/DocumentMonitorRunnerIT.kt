/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting

import org.apache.hc.core5.http.ContentType
import org.apache.hc.core5.http.io.entity.StringEntity
import org.junit.Assert
import org.opensearch.action.search.SearchResponse
import org.opensearch.alerting.core.lock.LockService
import org.opensearch.alerting.settings.AlertingSettings
import org.opensearch.client.Response
import org.opensearch.client.ResponseException
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.common.xcontent.json.JsonXContent
import org.opensearch.commons.alerting.model.Alert
import org.opensearch.commons.alerting.model.DataSources
import org.opensearch.commons.alerting.model.DocLevelMonitorInput
import org.opensearch.commons.alerting.model.DocLevelQuery
import org.opensearch.commons.alerting.model.IntervalSchedule
import org.opensearch.commons.alerting.model.Monitor
import org.opensearch.commons.alerting.model.action.ActionExecutionPolicy
import org.opensearch.commons.alerting.model.action.AlertCategory
import org.opensearch.commons.alerting.model.action.PerAlertActionScope
import org.opensearch.commons.alerting.model.action.PerExecutionActionScope
import org.opensearch.core.rest.RestStatus
import org.opensearch.script.Script
import org.opensearch.test.OpenSearchTestCase
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit
import java.time.temporal.ChronoUnit.MILLIS
import java.util.Locale
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class DocumentMonitorRunnerIT : AlertingRestTestCase() {

    fun `test execute monitor with dryrun with index pattern`() {

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val index = createTestIndex()

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(index + "*"), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = randomDocumentLevelMonitor(
            inputs = listOf(docLevelInput),
            triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
        )

        indexDoc(index, "1", testDoc)

        try {
            executeMonitor(monitor, params = DRYRUN_MONITOR)
            fail()
        } catch (e: Exception) {
            assertTrue(e.message!!.contains("Index patterns are not supported in doc level monitors"))
        }
    }

    fun `test execute monitor with dryrun`() {

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val index = createTestIndex()

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(index), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = randomDocumentLevelMonitor(
            inputs = listOf(docLevelInput),
            triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
        )

        indexDoc(index, "1", testDoc)

        val response = executeMonitor(monitor, params = DRYRUN_MONITOR)

        val output = entityAsMap(response)
        assertEquals(monitor.name, output["monitor_name"])

        assertEquals(1, output.objectMap("trigger_results").values.size)

        for (triggerResult in output.objectMap("trigger_results").values) {
            assertEquals(1, triggerResult.objectMap("action_results").values.size)
            for (alertActionResult in triggerResult.objectMap("action_results").values) {
                for (actionResult in alertActionResult.values) {
                    @Suppress("UNCHECKED_CAST") val actionOutput = (actionResult as Map<String, Map<String, String>>)["output"]
                        as Map<String, String>
                    assertEquals("Hello ${monitor.name}", actionOutput["subject"])
                    assertEquals("Hello ${monitor.name}", actionOutput["message"])
                }
            }
        }

        val alerts = searchAlerts(monitor)
        assertEquals("Alert saved for test monitor", 0, alerts.size)

        // ensure doc level query is deleted on dry run
        val request = """{
            "size": 10,
            "query": {
                "match_all": {}
            }
        }"""
        var httpResponse = adminClient().makeRequest(
            "GET", "/${monitor.dataSources.queryIndex}/_search",
            StringEntity(request, ContentType.APPLICATION_JSON)
        )
        assertEquals("Search failed", RestStatus.OK, httpResponse.restStatus())
        var searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, httpResponse.entity.content))
        searchResponse.hits.totalHits?.let { assertEquals("Query saved in query index", 0L, it.value) }
    }

    fun `test dryrun execute monitor with queryFieldNames set up with correct field`() {

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val index = createTestIndex()

        val docQuery =
            DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf(), queryFieldNames = listOf("test_field"))
        val docLevelInput = DocLevelMonitorInput("description", listOf(index), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = randomDocumentLevelMonitor(
            inputs = listOf(docLevelInput),
            triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
        )

        indexDoc(index, "1", testDoc)

        val response = executeMonitor(monitor, params = DRYRUN_MONITOR)

        val output = entityAsMap(response)
        assertEquals(monitor.name, output["monitor_name"])

        assertEquals(1, output.objectMap("trigger_results").values.size)

        for (triggerResult in output.objectMap("trigger_results").values) {
            assertEquals(1, triggerResult.objectMap("action_results").values.size)
            for (alertActionResult in triggerResult.objectMap("action_results").values) {
                for (actionResult in alertActionResult.values) {
                    @Suppress("UNCHECKED_CAST") val actionOutput = (actionResult as Map<String, Map<String, String>>)["output"]
                        as Map<String, String>
                    assertEquals("Hello ${monitor.name}", actionOutput["subject"])
                    assertEquals("Hello ${monitor.name}", actionOutput["message"])
                }
            }
        }

        val alerts = searchAlerts(monitor)
        assertEquals("Alert saved for test monitor", 0, alerts.size)
    }

    fun `test seq_no calculation correctness when docs are deleted`() {
        adminClient().updateSettings(AlertingSettings.DOC_LEVEL_MONITOR_SHARD_FETCH_SIZE.key, 2)
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val index = createTestIndex()

        val docQuery =
            DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(index), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(
                    randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action))
                )
            )
        )
        assertNotNull(monitor.id)

        indexDoc(index, "1", testDoc)
        indexDoc(index, "2", testDoc)
        indexDoc(index, "3", testDoc)
        indexDoc(index, "4", testDoc)
        indexDoc(index, "5", testDoc)
        indexDoc(index, "11", testDoc)
        indexDoc(index, "21", testDoc)
        indexDoc(index, "31", testDoc)
        indexDoc(index, "41", testDoc)
        indexDoc(index, "51", testDoc)

        deleteDoc(index, "51")
        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)
        assertEquals(monitor.name, output["monitor_name"])

        for (triggerResult in output.objectMap("trigger_results").values) {
            assertEquals(9, triggerResult.objectMap("action_results").values.size)
        }
    }

    fun `test fanout execution reaches endtime before completing execution`() {
        var updateSettings =
            adminClient().updateSettings(AlertingSettings.DOC_LEVEL_MONITOR_FANOUT_MAX_DURATION.key, TimeValue.timeValueNanos(1))
        logger.info(updateSettings)
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val actionExecutionScope = PerExecutionActionScope()
        val actionExecutionPolicy = ActionExecutionPolicy(actionExecutionScope)
        val actions = (0..randomInt(10)).map {
            randomActionWithPolicy(
                template = randomTemplateScript("Hello {{ctx.monitor.name}}"),
                destinationId = createDestination().id,
                actionExecutionPolicy = actionExecutionPolicy
            )
        }

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = actions)
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "5", testDoc)

        var response = executeMonitor(monitor.id)

        var output = entityAsMap(response)

        assertEquals(monitor.name, output["monitor_name"])
        @Suppress("UNCHECKED_CAST")
        var inputResults = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        Assert.assertTrue(inputResults.isEmpty())

        updateSettings =
            adminClient().updateSettings(AlertingSettings.DOC_LEVEL_MONITOR_FANOUT_MAX_DURATION.key, TimeValue.timeValueMinutes(4))
        logger.info(updateSettings)
        OpenSearchTestCase.waitUntil({
            return@waitUntil true
        }, 2, TimeUnit.SECONDS)
        response = executeMonitor(monitor.id)
        output = entityAsMap(response)
        assertEquals(monitor.name, output["monitor_name"])
        inputResults = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        val matchingDocsToQuery = inputResults[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)
        assertTrue("Incorrect search result", matchingDocsToQuery.contains("1|$testIndex"))
        assertTrue("Incorrect search result", matchingDocsToQuery.contains("5|$testIndex"))
    }

    fun `test dryrun execute monitor with queryFieldNames set up with wrong field`() {

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val index = createTestIndex()
        // using wrong field name
        val docQuery = DocLevelQuery(
            query = "test_field:\"us-west-2\"",
            name = "3",
            fields = listOf(),
            queryFieldNames = listOf("wrong_field")
        )
        val docLevelInput = DocLevelMonitorInput("description", listOf(index), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = randomDocumentLevelMonitor(
            inputs = listOf(docLevelInput),
            triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
        )

        indexDoc(index, "1", testDoc)
        indexDoc(index, "2", testDoc)
        indexDoc(index, "3", testDoc)
        indexDoc(index, "4", testDoc)
        indexDoc(index, "5", testDoc)

        val response = executeMonitor(monitor, params = DRYRUN_MONITOR)

        val output = entityAsMap(response)
        assertEquals(monitor.name, output["monitor_name"])

        assertEquals(1, output.objectMap("trigger_results").values.size)

        for (triggerResult in output.objectMap("trigger_results").values) {
            assertEquals(0, triggerResult.objectMap("action_results").values.size)
            for (alertActionResult in triggerResult.objectMap("action_results").values) {
                for (actionResult in alertActionResult.values) {
                    @Suppress("UNCHECKED_CAST") val actionOutput = (actionResult as Map<String, Map<String, String>>)["output"]
                        as Map<String, String>
                    assertEquals("Hello ${monitor.name}", actionOutput["subject"])
                    assertEquals("Hello ${monitor.name}", actionOutput["message"])
                }
            }
        }

        val alerts = searchAlerts(monitor)
        assertEquals("Alert saved for test monitor", 0, alerts.size)
    }

    fun `test fetch_query_field_names setting is disabled by configuring queryFieldNames set up with wrong field still works`() {
        adminClient().updateSettings(AlertingSettings.DOC_LEVEL_MONITOR_FETCH_ONLY_QUERY_FIELDS_ENABLED.key, "false")
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val index = createTestIndex()
        // using wrong field name
        val docQuery = DocLevelQuery(
            query = "test_field:\"us-west-2\"",
            name = "3",
            fields = listOf(),
            queryFieldNames = listOf("wrong_field")
        )
        val docLevelInput = DocLevelMonitorInput("description", listOf(index), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = randomDocumentLevelMonitor(
            inputs = listOf(docLevelInput),
            triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
        )

        indexDoc(index, "1", testDoc)

        val response = executeMonitor(monitor, params = DRYRUN_MONITOR)

        val output = entityAsMap(response)
        assertEquals(monitor.name, output["monitor_name"])

        assertEquals(1, output.objectMap("trigger_results").values.size)

        for (triggerResult in output.objectMap("trigger_results").values) {
            assertEquals(1, triggerResult.objectMap("action_results").values.size)
            for (alertActionResult in triggerResult.objectMap("action_results").values) {
                for (actionResult in alertActionResult.values) {
                    @Suppress("UNCHECKED_CAST") val actionOutput = (actionResult as Map<String, Map<String, String>>)["output"]
                        as Map<String, String>
                    assertEquals("Hello ${monitor.name}", actionOutput["subject"])
                    assertEquals("Hello ${monitor.name}", actionOutput["message"])
                }
            }
        }

        val alerts = searchAlerts(monitor)
        assertEquals("Alert saved for test monitor", 0, alerts.size)
    }

    fun `test execute monitor returns search result with dryrun`() {
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger))

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "5", testDoc)

        val response = executeMonitor(monitor, params = DRYRUN_MONITOR)

        val output = entityAsMap(response)

        assertEquals(monitor.name, output["monitor_name"])
        @Suppress("UNCHECKED_CAST")
        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        val matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)
        assertTrue("Incorrect search result", matchingDocsToQuery.contains("1|$testIndex"))
        assertTrue("Incorrect search result", matchingDocsToQuery.contains("5|$testIndex"))

        // ensure doc level query is deleted on dry run
        val request = """{
            "size": 10,
            "query": {
                "match_all": {}
            }
        }"""
        var httpResponse = adminClient().makeRequest(
            "GET", "/${monitor.dataSources.queryIndex}/_search",
            StringEntity(request, ContentType.APPLICATION_JSON)
        )
        assertEquals("Search failed", RestStatus.OK, httpResponse.restStatus())
        var searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, httpResponse.entity.content))
        searchResponse.hits.totalHits?.let { assertEquals("Query saved in query index", 0L, it.value) }
    }

    fun `test execute monitor returns search result with dryrun then without dryrun ensure dry run query not saved`() {
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger))

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "2", testDoc)

        val response = executeMonitor(monitor, params = DRYRUN_MONITOR)

        val output = entityAsMap(response)

        assertEquals(monitor.name, output["monitor_name"])
        @Suppress("UNCHECKED_CAST")
        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        val matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)
        assertTrue("Incorrect search result", matchingDocsToQuery.contains("1|$testIndex"))
        assertTrue("Incorrect search result", matchingDocsToQuery.contains("2|$testIndex"))

        // ensure doc level query is deleted on dry run
        val request = """{
            "size": 10,
            "query": {
                "match_all": {}
            }
        }"""
        var httpResponse = adminClient().makeRequest(
            "GET", "/${monitor.dataSources.queryIndex}/_search",
            StringEntity(request, ContentType.APPLICATION_JSON)
        )
        assertEquals("Search failed", RestStatus.OK, httpResponse.restStatus())
        var searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, httpResponse.entity.content))
        searchResponse.hits.totalHits?.let { assertEquals(0L, it.value) }

        // create and execute second monitor not as dryrun
        val testIndex2 = createTestIndex("test1")
        val testTime2 = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc2 = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime2",
            "test_field" : "us-east-1"
        }"""

        val docQuery2 = DocLevelQuery(query = "test_field:\"us-east-1\"", name = "3", fields = listOf())
        val docLevelInput2 = DocLevelMonitorInput("description", listOf(testIndex2), listOf(docQuery2))

        val trigger2 = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor2 = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput2), triggers = listOf(trigger2)))
        assertNotNull(monitor2.id)

        indexDoc(testIndex2, "1", testDoc2)
        indexDoc(testIndex2, "5", testDoc2)

        val response2 = executeMonitor(monitor2.id)
        val output2 = entityAsMap(response2)

        assertEquals(monitor2.name, output2["monitor_name"])
        @Suppress("UNCHECKED_CAST")
        val searchResult2 = (output2.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        val matchingDocsToQuery2 = searchResult2[docQuery2.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery2.size)
        assertTrue("Incorrect search result", matchingDocsToQuery2.containsAll(listOf("1|$testIndex2", "5|$testIndex2")))

        val alerts = searchAlertsWithFilter(monitor2)
        assertEquals("Alert saved for test monitor", 2, alerts.size)

        val findings = searchFindings(monitor2)
        assertEquals("Findings saved for test monitor", 2, findings.size)
        val findings0 = findings[0].relatedDocIds.contains("1") || findings[0].relatedDocIds.contains("5")
        val findings1 = findings[1].relatedDocIds.contains("5") || findings[1].relatedDocIds.contains("1")
        assertTrue("Findings saved for test monitor", findings0)
        assertTrue("Findings saved for test monitor", findings1)

        // ensure query from second monitor was saved
        val expectedQueries = listOf("test_field_test1_${monitor2.id}:\"us-east-1\"")
        httpResponse = adminClient().makeRequest(
            "GET", "/${monitor.dataSources.queryIndex}/_search",
            StringEntity(request, ContentType.APPLICATION_JSON)
        )
        assertEquals("Search failed", RestStatus.OK, httpResponse.restStatus())
        searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, httpResponse.entity.content))
        searchResponse.hits.forEach { hit ->
            val query = ((hit.sourceAsMap["query"] as Map<String, Any>)["query_string"] as Map<String, Any>)["query"]
            assertTrue(expectedQueries.contains(query))
        }
        searchResponse.hits.totalHits?.let { assertEquals("Query saved in query index", 1L, it.value) }
    }

    fun `test execute monitor generates alerts and findings`() {
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "5", testDoc)

        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)

        assertEquals(monitor.name, output["monitor_name"])
        @Suppress("UNCHECKED_CAST")
        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        val matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)
        assertTrue("Incorrect search result", matchingDocsToQuery.containsAll(listOf("1|$testIndex", "5|$testIndex")))

        val alerts = searchAlertsWithFilter(monitor)
        assertEquals("Alert saved for test monitor", 2, alerts.size)

        val findings = searchFindings(monitor)
        assertEquals("Findings saved for test monitor", 2, findings.size)
        val findings0 = findings[0].relatedDocIds.contains("1") || findings[0].relatedDocIds.contains("5")
        val findings1 = findings[1].relatedDocIds.contains("5") || findings[1].relatedDocIds.contains("1")
        assertTrue("Findings saved for test monitor", findings0)
        assertTrue("Findings saved for test monitor", findings1)
    }

    fun `test monitor run generates no error alerts with versionconflictengineexception with locks`() {
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                name = "__lag-monitor-test__",
                inputs = listOf(docLevelInput),
                triggers = listOf(trigger),
                schedule = IntervalSchedule(interval = 1, unit = ChronoUnit.MINUTES)
            )
        )
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "5", testDoc)

        val inputMap = HashMap<String, Any>()
        inputMap["searchString"] = monitor.name
        OpenSearchTestCase.waitUntil({
            val responseMap = getAlerts(inputMap).asMap()
            val alerts = (responseMap["alerts"] as ArrayList<Map<String, Any>>)
            return@waitUntil alerts.isNotEmpty()
        }, 5, TimeUnit.MINUTES)

        val responseMap = getAlerts(inputMap).asMap()
        val alerts = (responseMap["alerts"] as ArrayList<Map<String, Any>>)
        alerts.forEach {
            assertTrue(it["error_message"] == null)
        }
    }

    @AwaitsFix(bugUrl = "")
    fun `test monitor run generate lock and monitor delete removes lock`() {
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(trigger),
                schedule = IntervalSchedule(interval = 1, unit = ChronoUnit.MINUTES)
            )
        )
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "5", testDoc)
        OpenSearchTestCase.waitUntil({
            val response = adminClient().makeRequest("HEAD", LockService.LOCK_INDEX_NAME)
            return@waitUntil (response.restStatus().status == 200)
        }, 240, TimeUnit.SECONDS)

        var response = adminClient().makeRequest("GET", LockService.LOCK_INDEX_NAME + "/_search")
        var responseMap = entityAsMap(response)
        var noOfLocks = ((responseMap["hits"] as Map<String, Any>)["hits"] as List<Any>).size
        assertEquals(1, noOfLocks)

        deleteMonitor(monitor)
        refreshIndex(LockService.LOCK_INDEX_NAME)
        response = adminClient().makeRequest("GET", LockService.LOCK_INDEX_NAME + "/_search")
        responseMap = entityAsMap(response)
        noOfLocks = ((responseMap["hits"] as Map<String, Any>)["hits"] as List<Any>).size
        assertEquals(0, noOfLocks)
    }

    fun `test execute monitor with tag as trigger condition generates alerts and findings`() {
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", tags = listOf("test_tag"), fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = Script("query[tag=test_tag]"))
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "5", testDoc)

        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)

        assertEquals(monitor.name, output["monitor_name"])
        @Suppress("UNCHECKED_CAST")
        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        val matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)
        assertTrue("Incorrect search result", matchingDocsToQuery.containsAll(listOf("1|$testIndex", "5|$testIndex")))

        val alerts = searchAlertsWithFilter(monitor)
        assertEquals("Alert saved for test monitor", 2, alerts.size)

        val findings = searchFindings(monitor)
        assertEquals("Findings saved for test monitor", 2, findings.size)
        val findings0 = findings[0].relatedDocIds.contains("1") || findings[0].relatedDocIds.contains("5")
        val findings1 = findings[1].relatedDocIds.contains("5") || findings[1].relatedDocIds.contains("1")
        assertTrue("Findings saved for test monitor", findings0)
        assertTrue("Findings saved for test monitor", findings1)
    }

    fun `test execute monitor input error`() {
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", tags = listOf("test_tag"), fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        deleteIndex(testIndex)

        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)
        assertEquals(monitor.name, output["monitor_name"])
        @Suppress("UNCHECKED_CAST")
        val inputResults = output.stringMap("input_results")
        assertTrue("Missing monitor error message", (inputResults?.get("error") as String).isNotEmpty())

        val alerts = searchAlerts(monitor)
        assertEquals("Alert not saved", 1, alerts.size)
        assertEquals("Alert status is incorrect", Alert.State.ERROR, alerts[0].state)
    }

    fun `test execute monitor generates alerts and findings with per alert execution for actions`() {
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val alertCategories = AlertCategory.values()
        val actionExecutionScope = PerAlertActionScope(
            actionableAlerts = (1..randomInt(alertCategories.size)).map { alertCategories[it - 1] }.toSet()
        )
        val actionExecutionPolicy = ActionExecutionPolicy(actionExecutionScope)
        val actions = (0..randomInt(10)).map {
            randomActionWithPolicy(
                template = randomTemplateScript("Hello {{ctx.monitor.name}}"),
                destinationId = createDestination().id,
                actionExecutionPolicy = actionExecutionPolicy
            )
        }

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = actions)
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "5", testDoc)

        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)

        assertEquals(monitor.name, output["monitor_name"])
        @Suppress("UNCHECKED_CAST")
        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        val matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)
        assertTrue("Incorrect search result", matchingDocsToQuery.containsAll(listOf("1|$testIndex", "5|$testIndex")))

        for (triggerResult in output.objectMap("trigger_results").values) {
            assertEquals(2, triggerResult.objectMap("action_results").values.size)
            for (alertActionResult in triggerResult.objectMap("action_results").values) {
                assertEquals(actions.size, alertActionResult.values.size)
                for (actionResult in alertActionResult.values) {
                    @Suppress("UNCHECKED_CAST") val actionOutput = (actionResult as Map<String, Map<String, String>>)["output"]
                        as Map<String, String>
                    assertEquals("Hello ${monitor.name}", actionOutput["subject"])
                    assertEquals("Hello ${monitor.name}", actionOutput["message"])
                }
            }
        }

        refreshAllIndices()

        val alerts = searchAlertsWithFilter(monitor)
        assertEquals("Alert saved for test monitor", 2, alerts.size)

        val findings = searchFindings(monitor)
        assertEquals("Findings saved for test monitor", 2, findings.size)
        assertTrue("Findings saved for test monitor", findings[1].relatedDocIds.contains("5"))
        assertTrue("Findings saved for test monitor", findings[0].relatedDocIds.contains("1"))
    }

    fun `test execute monitor generates alerts and findings with per trigger execution for actions`() {
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val actionExecutionScope = PerExecutionActionScope()
        val actionExecutionPolicy = ActionExecutionPolicy(actionExecutionScope)
        val actions = (0..randomInt(10)).map {
            randomActionWithPolicy(
                template = randomTemplateScript("Hello {{ctx.monitor.name}}"),
                destinationId = createDestination().id,
                actionExecutionPolicy = actionExecutionPolicy
            )
        }

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = actions)
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "5", testDoc)

        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)

        assertEquals(monitor.name, output["monitor_name"])
        @Suppress("UNCHECKED_CAST")
        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        val matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)
        assertTrue("Incorrect search result", matchingDocsToQuery.containsAll(listOf("1|$testIndex", "5|$testIndex")))

        for (triggerResult in output.objectMap("trigger_results").values) {
            assertEquals(2, triggerResult.objectMap("action_results").values.size)
            for (alertActionResult in triggerResult.objectMap("action_results").values) {
                assertEquals(actions.size, alertActionResult.values.size)
                for (actionResult in alertActionResult.values) {
                    @Suppress("UNCHECKED_CAST") val actionOutput = (actionResult as Map<String, Map<String, String>>)["output"]
                        as Map<String, String>
                    assertEquals("Hello ${monitor.name}", actionOutput["subject"])
                    assertEquals("Hello ${monitor.name}", actionOutput["message"])
                }
            }
        }

        val alerts = searchAlertsWithFilter(monitor)
        assertEquals("Alert saved for test monitor", 2, alerts.size)

        val findings = searchFindings(monitor)
        assertEquals("Findings saved for test monitor", 2, findings.size)
        val findings0 = findings[0].relatedDocIds.contains("1") || findings[0].relatedDocIds.contains("5")
        val findings1 = findings[1].relatedDocIds.contains("5") || findings[1].relatedDocIds.contains("1")
        assertTrue("Findings saved for test monitor", findings[1].relatedDocIds.contains("5"))
        assertTrue("Findings saved for test monitor", findings[0].relatedDocIds.contains("1"))
    }

    fun `test execute monitor with wildcard index that generates alerts and findings for EQUALS query operator`() {
        val testIndexPrefix = "test-index-${randomAlphaOfLength(10).lowercase(Locale.ROOT)}"
        val testQueryName = "wildcard-test-query"
        val testIndex = createTestIndex("${testIndexPrefix}1")
        val testIndex2 = createTestIndex("${testIndexPrefix}2")

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = testQueryName, fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf("${testIndexPrefix}1", "${testIndexPrefix}2"), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = Script("query[name=$testQueryName]"))
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex2, "5", testDoc)

        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)

        assertEquals(monitor.name, output["monitor_name"])
        @Suppress("UNCHECKED_CAST")
        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        val matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)
        assertTrue("Incorrect search result", matchingDocsToQuery.containsAll(listOf("1|$testIndex", "5|$testIndex2")))

        val alerts = searchAlertsWithFilter(monitor)
        assertEquals("Alert saved for test monitor", 2, alerts.size)

        val findings = searchFindings(monitor)
        assertEquals("Findings saved for test monitor", 2, findings.size)
        val foundFindings = findings.filter { it.relatedDocIds.contains("1") || it.relatedDocIds.contains("5") }
        assertEquals("Didn't find findings for docs 1 and 5", 2, foundFindings.size)
    }

    fun `test execute monitor for bulk index findings`() {
        val testIndexPrefix = "test-index-${randomAlphaOfLength(10).lowercase(Locale.ROOT)}"
        val testQueryName = "wildcard-test-query"
        val testIndex = createTestIndex("${testIndexPrefix}1")
        val testIndex2 = createTestIndex("${testIndexPrefix}2")

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = testQueryName, fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf("${testIndexPrefix}1", "${testIndexPrefix}2"), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = Script("query[name=$testQueryName]"))
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        for (i in 0 until 9) {
            indexDoc(testIndex, i.toString(), testDoc)
        }
        indexDoc(testIndex2, "3", testDoc)
        adminClient().updateSettings("plugins.alerting.alert_findings_indexing_batch_size", 2)

        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)

        assertEquals(monitor.name, output["monitor_name"])
        @Suppress("UNCHECKED_CAST")
        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        val matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Correct search result", 10, matchingDocsToQuery.size)
        assertTrue("Correct search result", matchingDocsToQuery.containsAll(listOf("1|$testIndex", "2|$testIndex", "3|$testIndex2")))

        val alerts = searchAlertsWithFilter(monitor)
        assertEquals("Alert saved for test monitor", 10, alerts.size)

        val findings = searchFindings(monitor)
        assertEquals("Findings saved for test monitor", 10, findings.size)
        val foundFindings =
            findings.filter { it.relatedDocIds.contains("1") || it.relatedDocIds.contains("2") || it.relatedDocIds.contains("3") }
        assertEquals("Found findings for all docs", 4, foundFindings.size)
    }

    // commenting out test since index patterns are not supported in doc level monitors
//    fun `test execute monitor with wildcard index that generates alerts and findings for NOT EQUALS query operator`() {
//        val testIndexPrefix = "test-index-${randomAlphaOfLength(10).lowercase(Locale.ROOT)}"
//        val testQueryName = "wildcard-test-query"
//        val testIndex = createTestIndex("${testIndexPrefix}1")
//        val testIndex2 = createTestIndex("${testIndexPrefix}2")
//
//        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
//        val testDoc = """{
//            "message" : "This is an error from IAD region",
//            "test_strict_date_time" : "$testTime",
//            "test_field" : "us-west-2"
//        }"""
//
//        val docQuery = DocLevelQuery(query = "NOT (test_field:\"us-west-1\")", name = testQueryName, fields = listOf())
//        val docLevelInput = DocLevelMonitorInput("description", listOf("${testIndexPrefix}1", "${testIndexPrefix}2"), listOf(docQuery))
//
//        val trigger = randomDocumentLevelTrigger(condition = Script("query[name=$testQueryName]"))
//        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
//        assertNotNull(monitor.id)
//
//        indexDoc(testIndex, "1", testDoc)
//        indexDoc(testIndex2, "5", testDoc)
//
//        val response = executeMonitor(monitor.id)
//
//        val output = entityAsMap(response)
//
//        assertEquals(monitor.name, output["monitor_name"])
//        @Suppress("UNCHECKED_CAST")
//        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
//        @Suppress("UNCHECKED_CAST")
//        val matchingDocsToQuery = searchResult[docQuery.id] as List<String>
//        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)
//        assertTrue("Incorrect search result", matchingDocsToQuery.containsAll(listOf("1|$testIndex", "5|$testIndex2")))
//
//        val alerts = searchAlertsWithFilter(monitor)
//        assertEquals("Alert saved for test monitor", 2, alerts.size)
//
//        val findings = searchFindings(monitor)
//        assertEquals("Findings saved for test monitor", 2, findings.size)
//        val foundFindings = findings.filter { it.relatedDocIds.contains("1") || it.relatedDocIds.contains("5") }
//        assertEquals("Didn't find findings for docs 1 and 5", 2, foundFindings.size)
//    }
// commenting out test since index patterns are not supported in doc level monitors
//    fun `test execute monitor with new index added after first execution that generates alerts and findings`() {
//        val testIndex = createTestIndex("test1")
//        val testIndex2 = createTestIndex("test2")
//        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
//        val testDoc = """{
//            "message" : "This is an error from IAD region",
//            "test_strict_date_time" : "$testTime",
//            "test_field" : "us-west-2"
//        }"""
//
//        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
//        val docLevelInput = DocLevelMonitorInput("description", listOf("test*"), listOf(docQuery))
//
//        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
//        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
//        assertNotNull(monitor.id)
//
//        indexDoc(testIndex, "1", testDoc)
//        indexDoc(testIndex2, "5", testDoc)
//        executeMonitor(monitor.id)
//
//        var alerts = searchAlertsWithFilter(monitor)
//        assertEquals("Alert saved for test monitor", 2, alerts.size)
//
//        var findings = searchFindings(monitor)
//        assertEquals("Findings saved for test monitor", 2, findings.size)
//
//        var foundFindings = findings.filter { it.relatedDocIds.contains("1") || it.relatedDocIds.contains("5") }
//        assertEquals("Findings saved for test monitor expected 1 and 5", 2, foundFindings.size)
//
//        // clear previous findings and alerts
//        deleteIndex(ALL_FINDING_INDEX_PATTERN)
//        deleteIndex(ALL_ALERT_INDEX_PATTERN)
//
//        val testIndex3 = createTestIndex("test3")
//        indexDoc(testIndex3, "10", testDoc)
//        indexDoc(testIndex, "14", testDoc)
//        indexDoc(testIndex2, "51", testDoc)
//
//        val response = executeMonitor(monitor.id)
//
//        val output = entityAsMap(response)
//
//        assertEquals(monitor.name, output["monitor_name"])
//        @Suppress("UNCHECKED_CAST")
//        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
//        @Suppress("UNCHECKED_CAST")
//        val matchingDocsToQuery = searchResult[docQuery.id] as List<String>
//        assertEquals("Incorrect search result", 3, matchingDocsToQuery.size)
//        assertTrue("Incorrect search result", matchingDocsToQuery.containsAll(listOf("14|$testIndex", "51|$testIndex2", "10|$testIndex3")))
//
//        alerts = searchAlertsWithFilter(monitor)
//        assertEquals("Alert saved for test monitor", 3, alerts.size)
//
//        findings = searchFindings(monitor)
//        assertEquals("Findings saved for test monitor", 3, findings.size)
//
//        foundFindings = findings.filter {
//            it.relatedDocIds.contains("14") || it.relatedDocIds.contains("51") || it.relatedDocIds.contains("10")
//        }
//        assertEquals("Findings saved for test monitor expected 14, 51 and 10", 3, foundFindings.size)
//    }
    // commenting out test since index patterns are not supported in doc level monitors
//    fun `test execute monitor with indices having fields with same name but different data types`() {
//        val testIndex = createTestIndex(
//            "test1",
//            """"properties": {
//                    "source.device.port": { "type": "long" },
//                    "source.device.hwd.id": { "type": "long" },
//                    "nested_field": {
//                      "type": "nested",
//                      "properties": {
//                        "test1": {
//                          "type": "keyword"
//                        }
//                      }
//                    },
//                    "my_join_field": {
//                      "type": "join",
//                      "relations": {
//                         "question": "answer"
//                      }
//                   },
//                   "test_field" : { "type" : "integer" }
//                }
//            """.trimIndent()
//        )
//        var testDoc = """{
//            "source" : { "device": {"port" : 12345 } },
//            "nested_field": { "test1": "some text" },
//            "test_field": 12345
//        }"""
//
//        val docQuery1 = DocLevelQuery(
//            query = "(source.device.port:12345 AND test_field:12345) OR source.device.hwd.id:12345",
//            name = "4",
//            fields = listOf()
//        )
//        val docQuery2 = DocLevelQuery(
//            query = "(source.device.port:\"12345\" AND test_field:\"12345\") OR source.device.hwd.id:\"12345\"",
//            name = "5",
//            fields = listOf()
//        )
//        val docLevelInput = DocLevelMonitorInput("description", listOf("test1"), listOf(docQuery1, docQuery2))
//
//        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
//        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
//        assertNotNull(monitor.id)
//
//        indexDoc(testIndex, "1", testDoc)
//        executeMonitor(monitor.id)
//
//        var alerts = searchAlertsWithFilter(monitor)
//        assertEquals("Alert saved for test monitor", 1, alerts.size)
//
//        var findings = searchFindings(monitor)
//        assertEquals("Findings saved for test monitor", 1, findings.size)
//
//        // clear previous findings and alerts
//        deleteIndex(ALL_FINDING_INDEX_PATTERN)
//        deleteIndex(ALL_ALERT_INDEX_PATTERN)
//
//        indexDoc(testIndex, "2", testDoc)
//
//        // no fields expanded as only index test1 is present
//        val oldExpectedQueries = listOf(
//            "(source.device.port_test__${monitor.id}:12345 AND test_field_test__${monitor.id}:12345) OR " +
//                "source.device.hwd.id_test__${monitor.id}:12345",
//            "(source.device.port_test__${monitor.id}:\"12345\" AND test_field_test__${monitor.id}:\"12345\") " +
//                "OR source.device.hwd.id_test__${monitor.id}:\"12345\""
//        )
//
//        val request = """{
//            "size": 10,
//            "query": {
//                "match_all": {}
//            }
//        }"""
//        var httpResponse = adminClient().makeRequest(
//            "GET", "/${monitor.dataSources.queryIndex}/_search",
//            StringEntity(request, ContentType.APPLICATION_JSON)
//        )
//        assertEquals("Search failed", RestStatus.OK, httpResponse.restStatus())
//        var searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, httpResponse.entity.content))
//        searchResponse.hits.forEach { hit ->
//            val query = ((hit.sourceAsMap["query"] as Map<String, Any>)["query_string"] as Map<String, Any>)["query"]
//            assertTrue(oldExpectedQueries.contains(query))
//        }
//
//        val testIndex2 = createTestIndex(
//            "test2",
//            """
//                "properties" : {
//                  "test_strict_date_time" : { "type" : "date", "format" : "strict_date_time" },
//                  "test_field" : { "type" : "keyword" },
//                  "number" : { "type" : "keyword" }
//                }
//            """.trimIndent()
//        )
//        testDoc = """{
//            "source" : { "device": {"port" : "12345" } },
//            "nested_field": { "test1": "some text" },
//            "test_field": "12345"
//        }"""
//        indexDoc(testIndex2, "1", testDoc)
//        executeMonitor(monitor.id)
//
//        // only fields source.device.port & test_field is expanded as they have same name but different data types
//        // in indices test1 & test2
//        val newExpectedQueries = listOf(
//            "(source.device.port_test2_${monitor.id}:12345 AND test_field_test2_${monitor.id}:12345) " +
//                "OR source.device.hwd.id_test__${monitor.id}:12345",
//            "(source.device.port_test1_${monitor.id}:12345 AND test_field_test1_${monitor.id}:12345) " +
//                "OR source.device.hwd.id_test__${monitor.id}:12345",
//            "(source.device.port_test2_${monitor.id}:\"12345\" AND test_field_test2_${monitor.id}:\"12345\") " +
//                "OR source.device.hwd.id_test__${monitor.id}:\"12345\"",
//            "(source.device.port_test1_${monitor.id}:\"12345\" AND test_field_test1_${monitor.id}:\"12345\") " +
//                "OR source.device.hwd.id_test__${monitor.id}:\"12345\""
//        )
//
//        alerts = searchAlertsWithFilter(monitor)
//        assertEquals("Alert saved for test monitor", 2, alerts.size)
//
//        findings = searchFindings(monitor)
//        assertEquals("Findings saved for test monitor", 2, findings.size)
//
//        httpResponse = adminClient().makeRequest(
//            "GET", "/${monitor.dataSources.queryIndex}/_search",
//            StringEntity(request, ContentType.APPLICATION_JSON)
//        )
//        assertEquals("Search failed", RestStatus.OK, httpResponse.restStatus())
//        searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, httpResponse.entity.content))
//        searchResponse.hits.forEach { hit ->
//            val query = ((hit.sourceAsMap["query"] as Map<String, Any>)["query_string"] as Map<String, Any>)["query"]
//            assertTrue(oldExpectedQueries.contains(query) || newExpectedQueries.contains(query))
//        }
//    }
    // commenting out test since index patterns are not supported in doc level monitors
//    fun `test execute monitor with indices having fields with same name but with different nesting`() {
//        val testIndex = createTestIndex(
//            "test1",
//            """"properties": {
//                    "nested_field": {
//                      "type": "nested",
//                      "properties": {
//                        "test1": {
//                          "type": "keyword"
//                        }
//                      }
//                    }
//                }
//            """.trimIndent()
//        )
//
//        val testIndex2 = createTestIndex(
//            "test2",
//            """"properties": {
//                      "nested_field": {
//                          "properties": {
//                            "test1": {
//                              "type": "keyword"
//                            }
//                          }
//                        }
//                    }
//            """.trimIndent()
//        )
//        val testDoc = """{
//            "nested_field": { "test1": "12345" }
//        }"""
//
//        val docQuery = DocLevelQuery(
//            query = "nested_field.test1:\"12345\"",
//            name = "5",
//            fields = listOf()
//        )
//        val docLevelInput = DocLevelMonitorInput("description", listOf("test1", "test2"), listOf(docQuery))
//
//        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
//        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
//        assertNotNull(monitor.id)
//
//        indexDoc(testIndex, "1", testDoc)
//        indexDoc(testIndex2, "1", testDoc)
//
//        executeMonitor(monitor.id)
//
//        // as mappings of source.id & test_field are different so, both of them expands
//        val expectedQueries = listOf(
//            "nested_field.test1_test__${monitor.id}:\"12345\""
//        )
//
//        val request = """{
//            "size": 10,
//            "query": {
//                "match_all": {}
//            }
//        }"""
//        var httpResponse = adminClient().makeRequest(
//            "GET", "/${monitor.dataSources.queryIndex}/_search",
//            StringEntity(request, ContentType.APPLICATION_JSON)
//        )
//        assertEquals("Search failed", RestStatus.OK, httpResponse.restStatus())
//        var searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, httpResponse.entity.content))
//        searchResponse.hits.forEach { hit ->
//            val query = ((hit.sourceAsMap["query"] as Map<String, Any>)["query_string"] as Map<String, Any>)["query"]
//            assertTrue(expectedQueries.contains(query))
//        }
//        val alerts = searchAlertsWithFilter(monitor)
//        assertEquals("Alert saved for test monitor", 2, alerts.size)
//
//        val findings = searchFindings(monitor)
//        assertEquals("Findings saved for test monitor", 2, findings.size)
//    }

    fun `test execute monitor with indices having fields with same name but different field mappings`() {
        val testIndex = createTestIndex(
            "test1",
            """"properties": {
                    "source": {
                        "properties": {
                            "id": {
                                "type":"text",
                                "analyzer":"whitespace" 
                            }
                        }
                    },
                   "test_field" : {
                        "type":"text",
                        "analyzer":"whitespace"
                    }
                }
            """.trimIndent()
        )

        val testIndex2 = createTestIndex(
            "test2",
            """"properties": {
                    "source": {
                        "properties": {
                            "id": {
                                "type":"text"
                            }
                        }
                    },
                   "test_field" : {
                        "type":"text"
                    }
                }
            """.trimIndent()
        )
        val testDoc = """{
            "source" : {"id" : "12345" },
            "nested_field": { "test1": "some text" },
            "test_field": "12345"
        }"""

        val docQuery = DocLevelQuery(
            query = "test_field:\"12345\" AND source.id:\"12345\"",
            name = "5",
            fields = listOf()
        )
        val docLevelInput = DocLevelMonitorInput("description", listOf("test1", "test2"), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex2, "1", testDoc)

        executeMonitor(monitor.id)

        val alerts = searchAlertsWithFilter(monitor)
        assertEquals("Alert saved for test monitor", 2, alerts.size)

        val findings = searchFindings(monitor)
        assertEquals("Findings saved for test monitor", 2, findings.size)

        // as mappings of source.id & test_field are different so, both of them expands
        val expectedQueries = listOf(
            "test_field_test2_${monitor.id}:\"12345\" AND source.id_test2_${monitor.id}:\"12345\"",
            "test_field_test1_${monitor.id}:\"12345\" AND source.id_test1_${monitor.id}:\"12345\""
        )

        val request = """{
            "size": 10,
            "query": {
                "match_all": {}
            }
        }"""
        var httpResponse = adminClient().makeRequest(
            "GET", "/${monitor.dataSources.queryIndex}/_search",
            StringEntity(request, ContentType.APPLICATION_JSON)
        )
        assertEquals("Search failed", RestStatus.OK, httpResponse.restStatus())
        var searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, httpResponse.entity.content))
        searchResponse.hits.forEach { hit ->
            val query = ((hit.sourceAsMap["query"] as Map<String, Any>)["query_string"] as Map<String, Any>)["query"]
            assertTrue(expectedQueries.contains(query))
        }
    }

    fun `test execute monitor with indices having fields with same name but different field mappings in multiple indices`() {
        val testIndex = createTestIndex(
            "test1",
            """"properties": {
                    "source": {
                        "properties": {
                            "device": {
                                "properties": {
                                    "hwd": {
                                        "properties": {
                                            "id": {
                                                "type":"text",
                                                "analyzer":"whitespace" 
                                            }
                                        }
                                    } 
                                }
                            }
                        }
                    },
                   "test_field" : {
                        "type":"text" 
                    }
                }
            """.trimIndent()
        )

        val testIndex2 = createTestIndex(
            "test2",
            """"properties": {
                    "test_field" : {
                        "type":"keyword"
                    }
                }
            """.trimIndent()
        )

        val testIndex4 = createTestIndex(
            "test4",
            """"properties": {
                   "source": {
                        "properties": {
                            "device": {
                                "properties": {
                                    "hwd": {
                                        "properties": {
                                            "id": {
                                                "type":"text"
                                            }
                                        }
                                    } 
                                }
                            }
                        }
                    },
                   "test_field" : {
                        "type":"text" 
                    }
                }
            """.trimIndent()
        )

        val testDoc1 = """{
            "source" : {"device" : {"hwd" : {"id" : "12345"}} },
            "nested_field": { "test1": "some text" }
        }"""
        val testDoc2 = """{
            "nested_field": { "test1": "some text" },
            "test_field": "12345"
        }"""

        val docQuery1 = DocLevelQuery(
            query = "test_field:\"12345\"",
            name = "4",
            fields = listOf()
        )
        val docQuery2 = DocLevelQuery(
            query = "source.device.hwd.id:\"12345\"",
            name = "5",
            fields = listOf()
        )

        val docLevelInput = DocLevelMonitorInput("description", listOf("test1", "test2", "test4"), listOf(docQuery1, docQuery2))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        indexDoc(testIndex4, "1", testDoc1)
        indexDoc(testIndex2, "1", testDoc2)
        indexDoc(testIndex, "1", testDoc1)
        indexDoc(testIndex, "2", testDoc2)

        executeMonitor(monitor.id)

        val alerts = searchAlertsWithFilter(monitor)
        assertEquals("Alert saved for test monitor", 4, alerts.size)

        val findings = searchFindings(monitor)
        assertEquals("Findings saved for test monitor", 4, findings.size)

        val request = """{
            "size": 0,
            "query": {
                "match_all": {}
            }
        }"""
        val httpResponse = adminClient().makeRequest(
            "GET", "/${monitor.dataSources.queryIndex}/_search",
            StringEntity(request, ContentType.APPLICATION_JSON)
        )
        assertEquals("Search failed", RestStatus.OK, httpResponse.restStatus())

        val searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, httpResponse.entity.content))
        searchResponse.hits.totalHits?.let { assertEquals(5L, it.value) }
    }

    fun `test no of queries generated for document-level monitor based on wildcard indexes`() {
        val testIndex = createTestIndex("test1")
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf("test1"), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        executeMonitor(monitor.id)

        val request = """{
            "size": 0,
            "query": {
                "match_all": {}
            }
        }"""
        var httpResponse = adminClient().makeRequest(
            "GET", "/${monitor.dataSources.queryIndex}/_search",
            StringEntity(request, ContentType.APPLICATION_JSON)
        )
        assertEquals("Search failed", RestStatus.OK, httpResponse.restStatus())

        var searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, httpResponse.entity.content))
        searchResponse.hits.totalHits?.let { assertEquals(1L, it.value) }

        val testIndex2 = createTestIndex("test2")
        indexDoc(testIndex2, "1", testDoc)
        executeMonitor(monitor.id)

        httpResponse = adminClient().makeRequest(
            "GET", "/${monitor.dataSources.queryIndex}/_search",
            StringEntity(request, ContentType.APPLICATION_JSON)
        )
        assertEquals("Search failed", RestStatus.OK, httpResponse.restStatus())

        searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, httpResponse.entity.content))
        searchResponse.hits.totalHits?.let { assertEquals(1L, it.value) }
    }

//    // commenting out test since we don't support index patterns in doc level monitor anymore
//    fun `test execute monitor with new index added after first execution that generates alerts and findings from new query`() {
//        val testIndex = createTestIndex("test1")
//        val testIndex2 = createTestIndex("test2")
//        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
//        val testDoc = """{
//            "message" : "This is an error from IAD region",
//            "test_strict_date_time" : "$testTime",
//            "test_field" : "us-west-2"
//        }"""
//
//        val docQuery1 = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
//        val docQuery2 = DocLevelQuery(query = "test_field_new:\"us-west-2\"", name = "4", fields = listOf())
//        val docLevelInput = DocLevelMonitorInput("description", listOf("test*"), listOf(docQuery1, docQuery2))
//
//        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
//        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
//        assertNotNull(monitor.id)
//
//        indexDoc(testIndex, "1", testDoc)
//        indexDoc(testIndex2, "5", testDoc)
//        executeMonitor(monitor.id)
//
//        var alerts = searchAlertsWithFilter(monitor)
//        assertEquals("Alert saved for test monitor", 2, alerts.size)
//
//        var findings = searchFindings(monitor)
//        assertEquals("Findings saved for test monitor", 2, findings.size)
//
//        var foundFindings = findings.filter { it.relatedDocIds.contains("1") || it.relatedDocIds.contains("5") }
//        assertEquals("Findings saved for test monitor expected 1 and 5", 2, foundFindings.size)
//
//        // clear previous findings and alerts
//        deleteIndex(ALL_FINDING_INDEX_PATTERN)
//        deleteIndex(ALL_ALERT_INDEX_PATTERN)
//
//        val testDocNew = """{
//            "message" : "This is an error from IAD region",
//            "test_strict_date_time" : "$testTime",
//            "test_field_new" : "us-west-2"
//        }"""
//
//        val testIndex3 = createTestIndex("test3")
//        indexDoc(testIndex3, "10", testDocNew)
//
//        val response = executeMonitor(monitor.id)
//
//        val output = entityAsMap(response)
//
//        assertEquals(monitor.name, output["monitor_name"])
//        @Suppress("UNCHECKED_CAST")
//        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
//        @Suppress("UNCHECKED_CAST")
//        val matchingDocsToQuery = searchResult[docQuery2.id] as List<String>
//        assertEquals("Incorrect search result", 1, matchingDocsToQuery.size)
//        assertTrue("Incorrect search result", matchingDocsToQuery.containsAll(listOf("10|$testIndex3")))
//
//        alerts = searchAlertsWithFilter(monitor)
//        assertEquals("Alert saved for test monitor", 1, alerts.size)
//
//        findings = searchFindings(monitor)
//        assertEquals("Findings saved for test monitor", 1, findings.size)
//
//        foundFindings = findings.filter {
//            it.relatedDocIds.contains("10")
//        }
//        assertEquals("Findings saved for test monitor expected 10", 1, foundFindings.size)
//    }

    fun `test document-level monitor when alias only has write index with 0 docs`() {
        // Monitor should execute, but create 0 findings.
        val alias = createTestAlias(includeWriteIndex = true)
        val aliasIndex = alias.keys.first()
        val query = randomDocLevelQuery(tags = listOf())
        val input = randomDocLevelMonitorInput(indices = listOf(aliasIndex), queries = listOf(query))
        val trigger = randomDocumentLevelTrigger(condition = Script("query[id=\"${query.id}\"]"))
        val monitor = createMonitor(randomDocumentLevelMonitor(enabled = false, inputs = listOf(input), triggers = listOf(trigger)))

        val response: Response
        try {
            response = executeMonitor(monitor.id)
        } catch (e: ResponseException) {
            assertNotNull("Expected an error message: $e", e.message)
            e.message?.let {
                assertTrue("Unexpected exception: $e", it.contains("""reason":"no such index [.opensearch-alerting-findings]"""))
            }
            assertEquals(404, e.response.statusLine.statusCode)
            return
        }

        val output = entityAsMap(response)
        val inputResults = output.stringMap("input_results")
        val errorMessage = inputResults?.get("error")
        @Suppress("UNCHECKED_CAST")
        val searchResult = (inputResults?.get("results") as List<Map<String, Any>>).firstOrNull()
        @Suppress("UNCHECKED_CAST")
        val findings = searchFindings()

        assertEquals(monitor.name, output["monitor_name"])
        assertNull("Unexpected monitor execution failure: $errorMessage", errorMessage)
        findings.findings.forEach {
            val queryIds = it.finding.docLevelQueries.map { query -> query.id }
            assertFalse("No findings should exist with queryId ${query.id}, but found: $it", queryIds.contains(query.id))
        }
    }

    fun `test update document-level monitor when alias has no write index`() {
        // With no write index on the alias, the monitor metadata is persisted with an empty last run context.
        // Updating the monitor must not fail casting that context to a mutable map.
        val alias = createTestAlias(numOfAliasIndices = 2, includeWriteIndex = false)
        val aliasName = alias.keys.first()
        val query = randomDocLevelQuery(tags = listOf())
        val input = randomDocLevelMonitorInput(indices = listOf(aliasName), queries = listOf(query))
        val trigger = randomDocumentLevelTrigger(condition = Script("query[id=\"${query.id}\"]"))
        val monitor = createMonitor(randomDocumentLevelMonitor(enabled = true, inputs = listOf(input), triggers = listOf(trigger)))

        val updatedMonitor = updateMonitor(monitor.copy(name = "${monitor.name}-updated"))
        assertEquals("${monitor.name}-updated", updatedMonitor.name)

        // A second update reads the metadata persisted by the first one.
        val updatedAgain = updateMonitor(updatedMonitor.copy(name = "${monitor.name}-updated-again"))
        assertEquals("${monitor.name}-updated-again", updatedAgain.name)
    }

    fun `test document-level monitor scans every backing index when index-alias has no write index`() {
        val aliasName = "test-alias-no-write-index"
        val firstIndex = "test-alias-no-write-index-000001"
        val secondIndex = "test-alias-no-write-index-000002"
        val mapping = """"properties": { "test_field": { "type": "keyword" } }"""
        val now = System.currentTimeMillis()
        // Creation dates precede the monitor period: neither index counts as created recently.
        createIndex(
            firstIndex,
            Settings.builder().put(IndexMetadata.SETTING_CREATION_DATE, now - TimeUnit.HOURS.toMillis(2)).build(),
            mapping
        )
        updateIndexAliases("""{ "add": { "index": "$firstIndex", "alias": "$aliasName" } }""")

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(aliasName), listOf(docQuery))
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                enabled = false,
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN))
            )
        )
        executeMonitor(monitor.id)

        val testDoc = """{ "test_field": "us-west-2" }"""
        val expectedDocIds = mutableListOf<String>()
        fun indexDocs(index: String, prefix: String, expectFindings: Boolean = true) {
            (1..3).forEach {
                indexDoc(index, "$prefix-$it", testDoc)
                if (expectFindings) expectedDocIds.add("$prefix-$it|$index")
            }
        }

        indexDocs(firstIndex, "first-index")
        executeMonitor(monitor.id)

        createIndex(
            secondIndex,
            Settings.builder().put(IndexMetadata.SETTING_CREATION_DATE, now - TimeUnit.HOURS.toMillis(1)).build(),
            mapping
        )
        // An index that is not created recently starts at its global checkpoint when it joins, like any other index the
        // monitor starts tracking, so documents written before it joined do not produce findings.
        indexDocs(secondIndex, "before-join", expectFindings = false)
        updateIndexAliases("""{ "add": { "index": "$secondIndex", "alias": "$aliasName" } }""")
        executeMonitor(monitor.id)

        indexDocs(secondIndex, "after-join")
        executeMonitor(monitor.id)

        updateIndexAliases("""{ "remove": { "index": "$firstIndex", "alias": "$aliasName" } }""")
        indexDocs(secondIndex, "sole-index")
        executeMonitor(monitor.id)

        val foundDocIds = searchFindings(mapOf("size" to "100")).findings
            .filter { it.finding.monitorId == monitor.id }
            .flatMap { it.finding.relatedDocIds.map { docId -> "$docId|${it.finding.index}" } }
        assertEquals(
            "Every matching document must produce exactly one finding",
            expectedDocIds.sorted(),
            foundDocIds.sorted()
        )
    }

    fun `test document-level monitor scans an older index that joins an index-alias without a write index`() {
        val aliasName = "test-alias-older-joins"
        val trackedIndex = "test-alias-older-joins-b"
        val newestIndex = "test-alias-older-joins-c"
        val olderIndex = "test-alias-older-joins-a"
        val mapping = """"properties": { "test_field": { "type": "keyword" } }"""
        val now = System.currentTimeMillis()
        fun createIndexAged(index: String, ageHours: Long) = createIndex(
            index,
            Settings.builder().put(IndexMetadata.SETTING_CREATION_DATE, now - TimeUnit.HOURS.toMillis(ageHours)).build(),
            mapping
        )
        createIndexAged(trackedIndex, 2)
        createIndexAged(newestIndex, 1)
        updateIndexAliases(
            """{ "add": { "index": "$trackedIndex", "alias": "$aliasName" } }""",
            """{ "add": { "index": "$newestIndex", "alias": "$aliasName" } }"""
        )
        val monitor = createMonitor(docLevelMonitorOn(listOf(aliasName)))
        executeMonitor(monitor.id)

        // The joining index was created before every tracked index.
        createIndexAged(olderIndex, 3)
        updateIndexAliases("""{ "add": { "index": "$olderIndex", "alias": "$aliasName" } }""")
        executeMonitor(monitor.id)

        val expectedDocIds = indexMatchingDocs(olderIndex, "after-join", 3) + indexMatchingDocs(trackedIndex, "control", 1)
        executeMonitor(monitor.id)
        executeMonitor(monitor.id)

        assertEquals(expectedDocIds.sorted(), findingDocIds(monitor.id).sorted())
    }

    fun `test document-level monitor does not rescan indices another entry tracks`() {
        val aliasWithoutWriteIndex = "test-shared-no-write-index"
        val aliasWithWriteIndex = "test-shared-write-index"
        val sharedIndex = "test-shared-x"
        val otherSharedIndex = "test-shared-y"
        val writeIndex = "test-shared-z"
        val mapping = """"properties": { "test_field": { "type": "keyword" } }"""
        val now = System.currentTimeMillis()
        // The write index is older than the shared indices.
        listOf(writeIndex to 3L, sharedIndex to 2L, otherSharedIndex to 1L).forEach { (index, ageHours) ->
            createIndex(
                index,
                Settings.builder().put(IndexMetadata.SETTING_CREATION_DATE, now - TimeUnit.HOURS.toMillis(ageHours)).build(),
                mapping
            )
        }
        updateIndexAliases(
            """{ "add": { "index": "$sharedIndex", "alias": "$aliasWithoutWriteIndex" } }""",
            """{ "add": { "index": "$otherSharedIndex", "alias": "$aliasWithoutWriteIndex" } }""",
            """{ "add": { "index": "$writeIndex", "alias": "$aliasWithoutWriteIndex" } }""",
            """{ "add": { "index": "$sharedIndex", "alias": "$aliasWithWriteIndex" } }""",
            """{ "add": { "index": "$otherSharedIndex", "alias": "$aliasWithWriteIndex" } }""",
            """{ "add": { "index": "$writeIndex", "alias": "$aliasWithWriteIndex", "is_write_index": true } }"""
        )
        val monitor = createMonitor(docLevelMonitorOn(listOf(aliasWithoutWriteIndex, aliasWithWriteIndex)))
        executeMonitor(monitor.id)

        val sharedDocIds = indexMatchingDocs(sharedIndex, "shared", 3)
        executeMonitor(monitor.id)
        val findingsAfterOneRun = findingDocIds(monitor.id).count { it in sharedDocIds }
        executeMonitor(monitor.id)
        executeMonitor(monitor.id)
        val findingsAfterThreeRuns = findingDocIds(monitor.id).count { it in sharedDocIds }

        assertTrue("Every shared document must produce a finding", findingsAfterOneRun >= sharedDocIds.size)
        assertEquals("Shared documents must not be rescanned on later runs", findingsAfterOneRun, findingsAfterThreeRuns)
    }

    fun `test index-alias that loses its write index does not rescan former write indices`() {
        val aliasName = "test-alias-loses-write-index"
        val indices = (1..4).map { "test-alias-loses-write-index-00000$it" }
        indices.forEachIndexed { i, index -> createIndexAgedHours(index, 5L - i) }
        updateIndexAliases("""{ "add": { "index": "${indices[0]}", "alias": "$aliasName", "is_write_index": true } }""")
        val monitor = createMonitor(docLevelMonitorOn(listOf(aliasName)))
        executeMonitor(monitor.id)

        val expectedDocIds = mutableListOf<String>()
        indices.forEachIndexed { i, index ->
            if (i > 0) {
                updateIndexAliases(
                    """{ "add": { "index": "${indices[i - 1]}", "alias": "$aliasName", "is_write_index": false } }""",
                    """{ "add": { "index": "$index", "alias": "$aliasName", "is_write_index": true } }"""
                )
                executeMonitor(monitor.id)
            }
            expectedDocIds += indexMatchingDocs(index, "doc-$i", 3)
            executeMonitor(monitor.id)
        }
        updateIndexAliases("""{ "add": { "index": "${indices.last()}", "alias": "$aliasName", "is_write_index": false } }""")
        executeMonitor(monitor.id)
        executeMonitor(monitor.id)

        assertEquals("Every document must produce exactly one finding", expectedDocIds.sorted(), findingDocIds(monitor.id).sorted())
    }

    fun `test write flag moved in two separate requests does not rescan older indices`() {
        val aliasName = "test-alias-two-step-move"
        val (a, b, c) = listOf("a", "b", "c").map { "test-alias-two-step-move-$it" }
        createIndexAgedHours(a, 3)
        createIndexAgedHours(b, 2)
        createIndexAgedHours(c, 1)
        updateIndexAliases("""{ "add": { "index": "$a", "alias": "$aliasName", "is_write_index": true } }""")
        val monitor = createMonitor(docLevelMonitorOn(listOf(aliasName)))
        executeMonitor(monitor.id)
        val expectedDocIds = indexMatchingDocs(a, "a", 3).toMutableList()
        executeMonitor(monitor.id)
        updateIndexAliases(
            """{ "add": { "index": "$a", "alias": "$aliasName", "is_write_index": false } }""",
            """{ "add": { "index": "$b", "alias": "$aliasName", "is_write_index": true } }"""
        )
        executeMonitor(monitor.id)
        expectedDocIds += indexMatchingDocs(b, "b", 3)
        executeMonitor(monitor.id)
        updateIndexAliases("""{ "add": { "index": "$b", "alias": "$aliasName", "is_write_index": false } }""")
        executeMonitor(monitor.id) // A run lands between the two requests.
        updateIndexAliases("""{ "add": { "index": "$c", "alias": "$aliasName", "is_write_index": true } }""")
        executeMonitor(monitor.id)
        expectedDocIds += indexMatchingDocs(c, "c", 3)
        executeMonitor(monitor.id)
        executeMonitor(monitor.id)

        assertEquals("Every document must produce exactly one finding", expectedDocIds.sorted(), findingDocIds(monitor.id).sorted())
    }

    fun `test index-alias that loses its write index does not run actions again for alerted documents`() {
        val aliasName = "test-alias-loses-write-index-actions"
        val (a, b) = listOf("a", "b").map { "test-alias-loses-write-index-actions-$it" }
        createIndexAgedHours(a, 2)
        createIndexAgedHours(b, 1)
        updateIndexAliases("""{ "add": { "index": "$a", "alias": "$aliasName", "is_write_index": true } }""")
        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                enabled = false,
                inputs = listOf(DocLevelMonitorInput("description", listOf(aliasName), listOf(docQuery))),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
            )
        )
        executeMonitor(monitor.id)
        indexMatchingDocs(a, "a", 3)
        executeMonitor(monitor.id)
        updateIndexAliases(
            """{ "add": { "index": "$a", "alias": "$aliasName", "is_write_index": false } }""",
            """{ "add": { "index": "$b", "alias": "$aliasName", "is_write_index": true } }"""
        )
        executeMonitor(monitor.id)
        updateIndexAliases("""{ "add": { "index": "$b", "alias": "$aliasName", "is_write_index": false } }""")

        @Suppress("UNCHECKED_CAST")
        val triggerResults = entityAsMap(executeMonitor(monitor.id))["trigger_results"] as Map<String, Map<String, Any>>
        val actionsRun = triggerResults.values.sumOf { ((it["action_results"] as Map<String, Any>?) ?: emptyMap()).size }
        assertEquals("Actions must not run again for documents already alerted on", 0, actionsRun)
    }

    fun `test rollover API does not rescan older backing indices`() {
        val aliasName = "test-alias-rollover-api"
        val mapping = """"properties": { "test_field": { "type": "keyword" } }"""
        createIndex("$aliasName-000001", Settings.EMPTY, mapping)
        updateIndexAliases("""{ "add": { "index": "$aliasName-000001", "alias": "$aliasName", "is_write_index": true } }""")
        val monitor = createMonitor(docLevelMonitorOn(listOf(aliasName)))
        executeMonitor(monitor.id)
        val expectedDocIds = indexMatchingDocs("$aliasName-000001", "gen-1", 3).toMutableList()
        executeMonitor(monitor.id)
        for (gen in 2..3) {
            client().makeRequest(
                "POST",
                "/$aliasName/_rollover",
                emptyMap(),
                StringEntity("""{ "mappings": { $mapping } }""", ContentType.APPLICATION_JSON)
            )
            expectedDocIds += indexMatchingDocs("$aliasName-00000$gen", "gen-$gen", 3)
            executeMonitor(monitor.id)
        }
        executeMonitor(monitor.id)

        assertEquals("Every document must produce exactly one finding", expectedDocIds.sorted(), findingDocIds(monitor.id).sorted())
    }

    fun `test new monitor with an index and an index-alias over it does not alert on existing documents`() {
        val aliasName = "test-overlap-index-and-alias"
        val (x, y) = listOf("x", "y").map { "test-overlap-index-and-alias-$it" }
        createIndexAgedHours(x, 2)
        createIndexAgedHours(y, 1)
        updateIndexAliases(
            """{ "add": { "index": "$x", "alias": "$aliasName" } }""",
            """{ "add": { "index": "$y", "alias": "$aliasName" } }"""
        )
        val existingDocIds = indexMatchingDocs(y, "before-monitor", 3)
        val monitor = createMonitor(docLevelMonitorOn(listOf(x, aliasName)))
        executeMonitor(monitor.id)
        executeMonitor(monitor.id)

        val foundDocIds = findingDocIds(monitor.id)
        assertTrue("Documents written before the monitor produced findings: $foundDocIds", foundDocIds.none { it in existingDocIds })
    }

    fun `test new monitor with two index-aliases sharing an index does not alert on existing documents`() {
        val (aliasA, aliasB) = listOf("a", "b").map { "test-overlap-two-aliases-$it" }
        val (x, w, y) = listOf("x", "w", "y").map { "test-overlap-two-aliases-idx-$it" }
        createIndexAgedHours(x, 3)
        createIndexAgedHours(w, 2)
        createIndexAgedHours(y, 1)
        updateIndexAliases(
            """{ "add": { "index": "$x", "alias": "$aliasA" } }""",
            """{ "add": { "index": "$w", "alias": "$aliasA" } }""",
            """{ "add": { "index": "$x", "alias": "$aliasB" } }""",
            """{ "add": { "index": "$y", "alias": "$aliasB" } }"""
        )
        val existingDocIds = indexMatchingDocs(y, "before-monitor", 3)
        val monitor = createMonitor(docLevelMonitorOn(listOf(aliasA, aliasB)))
        executeMonitor(monitor.id)
        executeMonitor(monitor.id)

        val foundDocIds = findingDocIds(monitor.id)
        assertTrue("Documents written before the monitor produced findings: $foundDocIds", foundDocIds.none { it in existingDocIds })
    }

    fun `test document-level monitor scans an older index that becomes the write index of an index-alias`() {
        val aliasName = "test-alias-older-write-index"
        val olderIndex = "test-alias-older-write-index-a"
        val trackedIndices = listOf("test-alias-older-write-index-b", "test-alias-older-write-index-c")
        // The future write index was created before every index the monitor tracks.
        createIndexAgedHours(olderIndex, 3)
        createIndexAgedHours(trackedIndices[0], 2)
        createIndexAgedHours(trackedIndices[1], 1)
        updateIndexAliases(*trackedIndices.map { """{ "add": { "index": "$it", "alias": "$aliasName" } }""" }.toTypedArray())
        val monitor = createMonitor(docLevelMonitorOn(listOf(aliasName)))
        // No write index: both backing indices are tracked.
        executeMonitor(monitor.id)

        updateIndexAliases("""{ "add": { "index": "$olderIndex", "alias": "$aliasName", "is_write_index": true } }""")
        executeMonitor(monitor.id)
        val expectedDocIds = indexMatchingDocs(olderIndex, "after-write-index", 3)
        executeMonitor(monitor.id)
        executeMonitor(monitor.id)

        assertEquals(expectedDocIds.sorted(), findingDocIds(monitor.id).sorted())
    }

    fun `test document-level monitor scans an older index the write flag moves back to`() {
        val aliasName = "test-alias-write-flag-moves-back"
        val olderIndex = "test-alias-write-flag-moves-back-a"
        val writeIndex = "test-alias-write-flag-moves-back-b"
        createIndexAgedHours(olderIndex, 2)
        createIndexAgedHours(writeIndex, 1)
        updateIndexAliases(
            """{ "add": { "index": "$olderIndex", "alias": "$aliasName", "is_write_index": false } }""",
            """{ "add": { "index": "$writeIndex", "alias": "$aliasName", "is_write_index": true } }"""
        )
        val monitor = createMonitor(docLevelMonitorOn(listOf(aliasName)))
        executeMonitor(monitor.id)

        // One request moves the write flag back to the older index.
        updateIndexAliases(
            """{ "add": { "index": "$olderIndex", "alias": "$aliasName", "is_write_index": true } }""",
            """{ "add": { "index": "$writeIndex", "alias": "$aliasName", "is_write_index": false } }"""
        )
        executeMonitor(monitor.id)
        val expectedDocIds = indexMatchingDocs(olderIndex, "after-write-flag-moved", 3)
        executeMonitor(monitor.id)
        executeMonitor(monitor.id)

        assertEquals(expectedDocIds.sorted(), findingDocIds(monitor.id).sorted())
    }

    private fun createIndexAgedHours(index: String, ageHours: Long) = createIndex(
        index,
        Settings.builder()
            .put(IndexMetadata.SETTING_CREATION_DATE, System.currentTimeMillis() - TimeUnit.HOURS.toMillis(ageHours))
            .build(),
        """"properties": { "test_field": { "type": "keyword" } }"""
    )

    private fun docLevelMonitorOn(indices: List<String>): Monitor {
        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        return randomDocumentLevelMonitor(
            enabled = false,
            inputs = listOf(DocLevelMonitorInput("description", indices, listOf(docQuery))),
            triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN))
        )
    }

    private fun indexMatchingDocs(index: String, prefix: String, count: Int): List<String> =
        (1..count).map {
            indexDoc(index, "$prefix-$it", """{ "test_field": "us-west-2" }""")
            "$prefix-$it|$index"
        }

    private fun findingDocIds(monitorId: String): List<String> =
        searchFindings(mapOf("size" to "1000")).findings
            .filter { it.finding.monitorId == monitorId }
            .flatMap { it.finding.relatedDocIds.map { docId -> "$docId|${it.finding.index}" } }

    private fun updateIndexAliases(vararg actions: String) {
        val requestBody = """{ "actions": [ ${actions.joinToString(",")} ] }"""
        client().makeRequest("POST", "/_aliases", emptyMap(), StringEntity(requestBody, ContentType.APPLICATION_JSON))
    }

    fun `test document-level monitor stops tracking other backing indices once index-alias gets a write index`() {
        val aliasName = "test-alias-gets-write-index"
        val indices = (1..3).map { "test-alias-gets-write-index-00000$it" }
        val mapping = """"properties": { "test_field": { "type": "keyword" } }"""
        val now = System.currentTimeMillis()
        // Creation dates precede the monitor period: no index counts as created recently.
        indices.forEachIndexed { i, index ->
            createIndex(
                index,
                Settings.builder().put(IndexMetadata.SETTING_CREATION_DATE, now - TimeUnit.HOURS.toMillis(3L - i)).build(),
                mapping
            )
            updateIndexAliases("""{ "add": { "index": "$index", "alias": "$aliasName" } }""")
        }

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(aliasName), listOf(docQuery))
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                enabled = false,
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN))
            )
        )
        // No write index: every backing index is tracked.
        executeMonitor(monitor.id)

        val testDoc = """{ "test_field": "us-west-2" }"""
        val writeIndex = indices.last()
        updateIndexAliases("""{ "add": { "index": "$writeIndex", "alias": "$aliasName", "is_write_index": true } }""")
        executeMonitor(monitor.id)

        // Only the write index is tracked now. Documents written directly to an older backing index are not scanned,
        // and must never be scanned repeatedly from a stale run context.
        indices.forEach { indexDoc(it, "after-write-index", testDoc) }
        executeMonitor(monitor.id)
        executeMonitor(monitor.id)

        val foundDocIds = searchFindings(mapOf("size" to "100")).findings
            .filter { it.finding.monitorId == monitor.id }
            .flatMap { it.finding.relatedDocIds.map { docId -> "$docId|${it.finding.index}" } }
        assertEquals(listOf("after-write-index|$writeIndex"), foundDocIds)
    }

    fun `test document-level monitor when docs exist prior to monitor creation`() {
        // FIXME: Consider renaming this test case
        // Only new docs should create findings.
        val alias = createTestAlias(includeWriteIndex = true)
        val aliasIndex = alias.keys.first()
        val indices = alias[aliasIndex]?.keys?.toList() as List<String>
        val query = randomDocLevelQuery(tags = listOf())
        val input = randomDocLevelMonitorInput(indices = listOf(aliasIndex), queries = listOf(query))
        val trigger = randomDocumentLevelTrigger(condition = Script("query[id=\"${query.id}\"]"))

        val preExistingDocIds = mutableSetOf<String>()
        indices.forEach { index ->
            val docId = index.hashCode().toString()
            val doc = """{ "message" : "${query.query}" }"""
            preExistingDocIds.add(docId)
            indexDoc(index = index, id = docId, doc = doc)
        }
        assertEquals(indices.size, preExistingDocIds.size)

        val monitor = createMonitor(randomDocumentLevelMonitor(enabled = false, inputs = listOf(input), triggers = listOf(trigger)))

        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)
        val inputResults = output.stringMap("input_results")
        val errorMessage = inputResults?.get("error")
        @Suppress("UNCHECKED_CAST")
        val searchResult = (inputResults?.get("results") as List<Map<String, Any>>).firstOrNull()
        @Suppress("UNCHECKED_CAST")
        val findings = searchFindings()

        assertEquals(monitor.name, output["monitor_name"])
        assertNull("Unexpected monitor execution failure: $errorMessage", errorMessage)
        findings.findings.forEach {
            val docIds = it.finding.relatedDocIds
            assertTrue(
                "Findings index should not contain a pre-existing doc, but found $it",
                preExistingDocIds.intersect(docIds).isEmpty()
            )
        }
    }

    fun `test document-level monitor when alias indices only contain docs that match query`() {
        // Only new docs should create findings.
        val alias = createTestAlias(includeWriteIndex = true)
        val aliasIndex = alias.keys.first()
        val indices = alias[aliasIndex]?.keys?.toList() as List<String>
        val query = randomDocLevelQuery(tags = listOf())
        val input = randomDocLevelMonitorInput(indices = listOf(aliasIndex), queries = listOf(query))
        val trigger = randomDocumentLevelTrigger(condition = Script("query[id=\"${query.id}\"]"))

        val preExistingDocIds = mutableSetOf<String>()
        indices.forEach { index ->
            val docId = index.hashCode().toString()
            val doc = """{ "message" : "${query.query}" }"""
            preExistingDocIds.add(docId)
            indexDoc(index = index, id = docId, doc = doc)
        }
        assertEquals(indices.size, preExistingDocIds.size)

        val monitor = createMonitor(randomDocumentLevelMonitor(enabled = false, inputs = listOf(input), triggers = listOf(trigger)))
        executeMonitor(monitor.id)

        val newDocIds = mutableSetOf<String>()
        indices.forEach { index ->
            (1..5).map {
                val docId = "${index.hashCode()}$it"
                val doc = """{ "message" : "${query.query}" }"""
                newDocIds.add(docId)
                indexDoc(index = index, id = docId, doc = doc)
            }
        }
        assertEquals(indices.size * 5, newDocIds.size)

        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)
        val inputResults = output.stringMap("input_results")
        val errorMessage = inputResults?.get("error")
        @Suppress("UNCHECKED_CAST")
        val searchResult = (inputResults?.get("results") as List<Map<String, Any>>).firstOrNull()
        @Suppress("UNCHECKED_CAST")
        val findings = searchFindings()

        assertEquals(monitor.name, output["monitor_name"])
        assertNull("Unexpected monitor execution failure: $errorMessage", errorMessage)
        findings.findings.forEach {
            val docIds = it.finding.relatedDocIds
            assertTrue(
                "Findings index should not contain a pre-existing doc, but found $it",
                preExistingDocIds.intersect(docIds).isEmpty()
            )
            assertTrue("Found an unexpected finding $it", newDocIds.intersect(docIds).isNotEmpty())
        }
    }

    fun `test document-level monitor when alias indices contain docs that do and do not match query`() {
        // Only matching docs should create findings.
        val alias = createTestAlias(includeWriteIndex = true)
        val aliasIndex = alias.keys.first()
        val indices = alias[aliasIndex]?.keys?.toList() as List<String>
        val query = randomDocLevelQuery(tags = listOf())
        val input = randomDocLevelMonitorInput(indices = listOf(aliasIndex), queries = listOf(query))
        val trigger = randomDocumentLevelTrigger(condition = Script("query[id=\"${query.id}\"]"))

        val preExistingDocIds = mutableSetOf<String>()
        indices.forEach { index ->
            val docId = index.hashCode().toString()
            val doc = """{ "message" : "${query.query}" }"""
            preExistingDocIds.add(docId)
            indexDoc(index = index, id = docId, doc = doc)
        }
        assertEquals(indices.size, preExistingDocIds.size)

        val monitor = createMonitor(randomDocumentLevelMonitor(enabled = false, inputs = listOf(input), triggers = listOf(trigger)))
        executeMonitor(monitor.id)

        val matchingDocIds = mutableSetOf<String>()
        val nonMatchingDocIds = mutableSetOf<String>()
        indices.forEach { index ->
            (1..5).map {
                val matchingDocId = "${index.hashCode()}$it"
                val matchingDoc = """{ "message" : "${query.query}" }"""
                indexDoc(index = index, id = matchingDocId, doc = matchingDoc)
                matchingDocIds.add(matchingDocId)

                val nonMatchingDocId = "${index.hashCode()}${it}2"
                var nonMatchingDoc = StringBuilder(query.query).insert(2, "difference").toString()
                nonMatchingDoc = """{ "message" : "$nonMatchingDoc" }"""
                indexDoc(index = index, id = nonMatchingDocId, doc = nonMatchingDoc)
                nonMatchingDocIds.add(nonMatchingDocId)
            }
        }
        assertEquals(indices.size * 5, matchingDocIds.size)

        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)
        val inputResults = output.stringMap("input_results")
        val errorMessage = inputResults?.get("error")
        @Suppress("UNCHECKED_CAST")
        val searchResult = (inputResults?.get("results") as List<Map<String, Any>>).firstOrNull()
        @Suppress("UNCHECKED_CAST")
        val findings = searchFindings()

        assertEquals(monitor.name, output["monitor_name"])
        assertNull("Unexpected monitor execution failure: $errorMessage", errorMessage)
        findings.findings.forEach {
            val docIds = it.finding.relatedDocIds
            assertTrue(
                "Findings index should not contain a pre-existing doc, but found $it",
                preExistingDocIds.intersect(docIds).isEmpty()
            )
            assertTrue("Found doc that doesn't match query: $it", nonMatchingDocIds.intersect(docIds).isEmpty())
            assertFalse("Found an unexpected finding $it", matchingDocIds.intersect(docIds).isNotEmpty())
        }
    }

    fun `test document-level monitor when datastreams contain docs that do match query`() {
        val dataStreamName = "test-datastream"
        createDataStream(
            dataStreamName,
            """
                "properties" : {
                  "test_strict_date_time" : { "type" : "date", "format" : "strict_date_time" },
                  "test_field" : { "type" : "keyword" },
                  "number" : { "type" : "keyword" }
                }
            """.trimIndent(),
            false
        )

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(dataStreamName), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
            )
        )

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "@timestamp": "$testTime",
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""
        indexDoc(dataStreamName, "1", testDoc)
        var response = executeMonitor(monitor.id)
        var output = entityAsMap(response)
        var searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        var matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 1, matchingDocsToQuery.size)

        rolloverDatastream(dataStreamName)
        indexDoc(dataStreamName, "2", testDoc)
        response = executeMonitor(monitor.id)
        output = entityAsMap(response)
        searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 1, matchingDocsToQuery.size)

        deleteDataStream(dataStreamName)
    }

    fun `test document-level monitor when datastreams contain docs across read-only indices that do match query`() {
        val dataStreamName = "test-datastream"
        createDataStream(
            dataStreamName,
            """
                "properties" : {
                  "test_strict_date_time" : { "type" : "date", "format" : "strict_date_time" },
                  "test_field" : { "type" : "keyword" },
                  "number" : { "type" : "keyword" }
                }
            """.trimIndent(),
            false
        )

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(dataStreamName), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
            )
        )

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "@timestamp": "$testTime",
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""
        indexDoc(dataStreamName, "1", testDoc)
        var response = executeMonitor(monitor.id)
        var output = entityAsMap(response)
        var searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        var matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 1, matchingDocsToQuery.size)

        indexDoc(dataStreamName, "2", testDoc)
        rolloverDatastream(dataStreamName)
        rolloverDatastream(dataStreamName)
        indexDoc(dataStreamName, "4", testDoc)
        rolloverDatastream(dataStreamName)
        response = executeMonitor(monitor.id)
        output = entityAsMap(response)
        searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)

        indexDoc(dataStreamName, "5", testDoc)
        indexDoc(dataStreamName, "6", testDoc)
        response = executeMonitor(monitor.id)
        output = entityAsMap(response)
        searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)
        deleteDataStream(dataStreamName)
    }

    fun `test document-level monitor when index alias contain docs that do match query`() {
        val aliasName = "test-alias"
        createIndexAlias(
            aliasName,
            """
                "properties" : {
                  "test_strict_date_time" : { "type" : "date", "format" : "strict_date_time" },
                  "test_field" : { "type" : "keyword" },
                  "number" : { "type" : "keyword" }
                }
            """.trimIndent()
        )

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf("$aliasName"), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
            )
        )

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "@timestamp": "$testTime",
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""
        indexDoc(aliasName, "1", testDoc)
        var response = executeMonitor(monitor.id)
        var output = entityAsMap(response)
        var searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        var matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 1, matchingDocsToQuery.size)

        rolloverDatastream(aliasName)
        indexDoc(aliasName, "2", testDoc)
        response = executeMonitor(monitor.id)
        output = entityAsMap(response)
        searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 1, matchingDocsToQuery.size)

        deleteIndexAlias(aliasName)
    }

    // this test is ignored because of change in setup of monitor in the test scenario from index patterns to comma separated multiple datastream names.
    @AwaitsFix(bugUrl = "https://github.com/opensearch-project/alerting/issues/1855")
    fun `test document-level monitor  when multiple datastreams contain docs across read-only indices that do match query`() {
        val dataStreamName1 = "test-datastream1"
        createDataStream(
            dataStreamName1,
            """
                "properties" : {
                  "test_strict_date_time" : { "type" : "date", "format" : "strict_date_time" },
                  "test_field" : { "type" : "keyword" },
                  "number" : { "type" : "keyword" }
                }
            """.trimIndent(),
            false
        )
        val dataStreamName2 = "test-datastream2"
        createDataStream(
            dataStreamName2,
            """
                "properties" : {
                  "test_strict_date_time" : { "type" : "date", "format" : "strict_date_time" },
                  "test_field" : { "type" : "keyword" },
                  "number" : { "type" : "keyword" }
                }
            """.trimIndent(),
            false
        )

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "@timestamp": "$testTime",
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""
        indexDoc(dataStreamName2, "-1", testDoc)
        rolloverDatastream(dataStreamName2)
        indexDoc(dataStreamName2, "0", testDoc)

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf("test-datastream1"), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
            )
        )

        indexDoc(dataStreamName1, "1", testDoc)
        indexDoc(dataStreamName2, "1", testDoc)
        var response = executeMonitor(monitor.id)
        var output = entityAsMap(response)
        var searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        var matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)

        indexDoc(dataStreamName1, "2", testDoc)
        indexDoc(dataStreamName2, "2", testDoc)
        rolloverDatastream(dataStreamName1)
        rolloverDatastream(dataStreamName1)
        rolloverDatastream(dataStreamName2)
        indexDoc(dataStreamName1, "4", testDoc)
        indexDoc(dataStreamName2, "4", testDoc)
        rolloverDatastream(dataStreamName1)
        response = executeMonitor(monitor.id)
        output = entityAsMap(response)
        searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 4, matchingDocsToQuery.size)

        indexDoc(dataStreamName1, "5", testDoc)
        indexDoc(dataStreamName1, "6", testDoc)
        indexDoc(dataStreamName2, "5", testDoc)
        indexDoc(dataStreamName2, "6", testDoc)
        response = executeMonitor(monitor.id)
        output = entityAsMap(response)
        searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 4, matchingDocsToQuery.size)
        deleteDataStream(dataStreamName1)
        deleteDataStream(dataStreamName2)
    }

    fun `test document-level monitor ignoring old read-only indices for datastreams`() {
        val dataStreamName = "test-datastream"
        createDataStream(
            dataStreamName,
            """
                "properties" : {
                  "test_strict_date_time" : { "type" : "date", "format" : "strict_date_time" },
                  "test_field" : { "type" : "keyword" },
                  "number" : { "type" : "keyword" }
                }
            """.trimIndent(),
            false
        )

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "@timestamp": "$testTime",
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""
        indexDoc(dataStreamName, "-1", testDoc)
        rolloverDatastream(dataStreamName)
        indexDoc(dataStreamName, "0", testDoc)

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(dataStreamName), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
            )
        )

        indexDoc(dataStreamName, "1", testDoc)
        var response = executeMonitor(monitor.id)
        var output = entityAsMap(response)
        var searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        var matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 1, matchingDocsToQuery.size)

        rolloverDatastream(dataStreamName)
        indexDoc(dataStreamName, "2", testDoc)
        response = executeMonitor(monitor.id)
        output = entityAsMap(response)
        searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 1, matchingDocsToQuery.size)

        deleteDataStream(dataStreamName)
    }

    fun `test execute monitor with non-null data sources`() {

        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
                "message" : "This is an error from IAD region",
                "test_strict_date_time" : "$testTime",
                "test_field" : "us-west-2"
            }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val alertCategories = AlertCategory.values()
        val actionExecutionScope = PerAlertActionScope(
            actionableAlerts = (1..randomInt(alertCategories.size)).map { alertCategories[it - 1] }.toSet()
        )
        val actionExecutionPolicy = ActionExecutionPolicy(actionExecutionScope)
        val actions = (0..randomInt(10)).map {
            randomActionWithPolicy(
                template = randomTemplateScript("Hello {{ctx.monitor.name}}"),
                destinationId = createDestination().id,
                actionExecutionPolicy = actionExecutionPolicy
            )
        }

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = actions)
        try {
            createMonitor(
                randomDocumentLevelMonitor(
                    inputs = listOf(docLevelInput),
                    triggers = listOf(trigger),
                    dataSources = DataSources(
                        findingsIndex = "custom_findings_index",
                        alertsIndex = "custom_alerts_index",
                    )
                )
            )
            fail("Expected create monitor to fail")
        } catch (e: ResponseException) {
            assertTrue(e.message!!.contains("alerting_exception"))
        }
    }

    fun `test execute monitor with indices removed after first run`() {
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val index1 = createTestIndex()
        val index2 = createTestIndex()
        val index4 = createTestIndex()
        val index5 = createTestIndex()

        val docQuery = DocLevelQuery(query = "\"us-west-2\"", fields = listOf(), name = "3")
        var docLevelInput = DocLevelMonitorInput("description", listOf(index1, index2, index4, index5), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
            )
        )

        indexDoc(index1, "1", testDoc)
        indexDoc(index2, "1", testDoc)
        indexDoc(index4, "1", testDoc)
        indexDoc(index5, "1", testDoc)

        var response = executeMonitor(monitor.id)

        var output = entityAsMap(response)
        assertEquals(monitor.name, output["monitor_name"])

        assertEquals(1, output.objectMap("trigger_results").values.size)
        deleteIndex(index1)
        deleteIndex(index2)

        indexDoc(index4, "2", testDoc)
        response = executeMonitor(monitor.id)

        output = entityAsMap(response)
        assertEquals(1, output.objectMap("trigger_results").values.size)
    }

    fun `test execute monitor generates alerts and findings with NOT EQUALS query and EXISTS query`() {
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val query = "NOT test_field: \"us-east-1\" AND _exists_: test_field"
        val docQuery = DocLevelQuery(query = query, name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "5", testDoc)

        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)

        assertEquals(monitor.name, output["monitor_name"])
        @Suppress("UNCHECKED_CAST")
        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        val matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)
        assertTrue("Incorrect search result", matchingDocsToQuery.containsAll(listOf("1|$testIndex", "5|$testIndex")))

        val alerts = searchAlertsWithFilter(monitor)
        assertEquals("Alert saved for test monitor", 2, alerts.size)

        val findings = searchFindings(monitor)
        assertEquals("Findings saved for test monitor", 2, findings.size)
        val findings0 = findings[0].relatedDocIds.contains("1") || findings[0].relatedDocIds.contains("5")
        val findings1 = findings[1].relatedDocIds.contains("5") || findings[1].relatedDocIds.contains("1")
        assertTrue("Findings saved for test monitor", findings0)
        assertTrue("Findings saved for test monitor", findings1)
    }

    fun `test document-level monitor when index alias contain docs that do match a NOT EQUALS query and EXISTS query`() {
        val aliasName = "test-alias"
        createIndexAlias(
            aliasName,
            """
                "properties" : {
                  "test_strict_date_time" : { "type" : "date", "format" : "strict_date_time" },
                  "test_field" : { "type" : "keyword" },
                  "number" : { "type" : "keyword" }
                }
            """.trimIndent()
        )

        val docQuery = DocLevelQuery(query = "NOT test_field:\"us-east-1\" AND _exists_: test_field", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf("$aliasName"), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
            )
        )

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "@timestamp": "$testTime",
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""
        indexDoc(aliasName, "1", testDoc)
        var response = executeMonitor(monitor.id)
        var output = entityAsMap(response)
        var searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        var matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 1, matchingDocsToQuery.size)

        rolloverDatastream(aliasName)
        indexDoc(aliasName, "2", testDoc)
        response = executeMonitor(monitor.id)
        output = entityAsMap(response)
        searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 1, matchingDocsToQuery.size)

        deleteIndexAlias(aliasName)
    }

    // commenting this test out since index patterns are not supported in document level monitors
//    fun `test execute monitor with wildcard index that generates alerts and findings for NOT EQUALS and EXISTS query operator`() {
//        val testIndexPrefix = "test-index-${randomAlphaOfLength(10).lowercase(Locale.ROOT)}"
//        val testQueryName = "wildcard-test-query"
//        val testIndex = createTestIndex("${testIndexPrefix}1")
//        val testIndex2 = createTestIndex("${testIndexPrefix}2")
//
//        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
//        val testDoc = """{
//            "message" : "This is an error from IAD region",
//            "test_strict_date_time" : "$testTime",
//            "test_field" : "us-west-2"
//        }"""
//
//        val query = "NOT test_field:\"us-west-1\" AND _exists_: test_field"
//        val docQuery = DocLevelQuery(query = query, name = testQueryName, fields = listOf())
//        val docLevelInput = DocLevelMonitorInput("description", listOf("$testIndexPrefix*"), listOf(docQuery))
//
//        val trigger = randomDocumentLevelTrigger(condition = Script("query[name=$testQueryName]"))
//        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
//        assertNotNull(monitor.id)
//
//        indexDoc(testIndex, "1", testDoc)
//        indexDoc(testIndex2, "5", testDoc)
//
//        val response = executeMonitor(monitor.id)
//
//        val output = entityAsMap(response)
//
//        assertEquals(monitor.name, output["monitor_name"])
//        @Suppress("UNCHECKED_CAST")
//        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
//        @Suppress("UNCHECKED_CAST")
//        val matchingDocsToQuery = searchResult[docQuery.id] as List<String>
//        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)
//        assertTrue("Incorrect search result", matchingDocsToQuery.containsAll(listOf("1|$testIndex", "5|$testIndex2")))
//
//        val alerts = searchAlertsWithFilter(monitor)
//        assertEquals("Alert saved for test monitor", 2, alerts.size)
//
//        val findings = searchFindings(monitor)
//        assertEquals("Findings saved for test monitor", 2, findings.size)
//        val foundFindings = findings.filter { it.relatedDocIds.contains("1") || it.relatedDocIds.contains("5") }
//        assertEquals("Didn't find findings for docs 1 and 5", 2, foundFindings.size)
//    }

    fun `test execute monitor with indices having fields with same name different field mappings in multiple indices with NOT EQUALS`() {
        val testIndex = createTestIndex(
            "test1",
            """"properties": {
                    "source": {
                        "properties": {
                            "device": {
                                "properties": {
                                    "hwd": {
                                        "properties": {
                                            "id": {
                                                "type":"text",
                                                "analyzer":"whitespace" 
                                            }
                                        }
                                    } 
                                }
                            }
                        }
                    },
                   "test_field" : {
                        "type":"text" 
                    }
                }
            """.trimIndent()
        )

        val testIndex2 = createTestIndex(
            "test2",
            """"properties": {
                    "test_field" : {
                        "type":"keyword"
                    }
                }
            """.trimIndent()
        )

        val testIndex4 = createTestIndex(
            "test4",
            """"properties": {
                   "source": {
                        "properties": {
                            "device": {
                                "properties": {
                                    "hwd": {
                                        "properties": {
                                            "id": {
                                                "type":"text"
                                            }
                                        }
                                    } 
                                }
                            }
                        }
                    },
                   "test_field" : {
                        "type":"text" 
                    }
                }
            """.trimIndent()
        )

        val testDoc1 = """{
            "source" : {"device" : {"hwd" : {"id" : "123456"}} },
            "nested_field": { "test1": "some text" }
        }"""
        val testDoc2 = """{
            "nested_field": { "test1": "some text" },
            "test_field": "123456"
        }"""

        val docQuery1 = DocLevelQuery(
            query = "NOT test_field:\"12345\" AND _exists_: test_field",
            name = "4",
            fields = listOf()
        )
        val docQuery2 = DocLevelQuery(
            query = "NOT source.device.hwd.id:\"12345\" AND _exists_: source.device.hwd.id",
            name = "5",
            fields = listOf()
        )

        val docLevelInput =
            DocLevelMonitorInput("description", listOf("$testIndex", "$testIndex2", "$testIndex4"), listOf(docQuery1, docQuery2))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        indexDoc(testIndex4, "1", testDoc1)
        indexDoc(testIndex2, "1", testDoc2)
        indexDoc(testIndex, "1", testDoc1)
        indexDoc(testIndex, "2", testDoc2)

        executeMonitor(monitor.id)

        val alerts = searchAlertsWithFilter(monitor)
        assertEquals("Alert saved for test monitor", 4, alerts.size)

        val findings = searchFindings(monitor)
        assertEquals("Findings saved for test monitor", 4, findings.size)

        val request = """{
            "size": 0,
            "query": {
                "match_all": {}
            }
        }"""
        val httpResponse = adminClient().makeRequest(
            "GET", "/${monitor.dataSources.queryIndex}/_search",
            StringEntity(request, ContentType.APPLICATION_JSON)
        )
        assertEquals("Search failed", RestStatus.OK, httpResponse.restStatus())

        val searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, httpResponse.entity.content))
        searchResponse.hits.totalHits?.let { assertEquals(5L, it.value) }
    }

    fun `test execute monitor with indices having fields with same name but different field mappings with NOT EQUALS`() {
        val testIndex = createTestIndex(
            "test1",
            """"properties": {
                    "source": {
                        "properties": {
                            "id": {
                                "type":"text",
                                "analyzer":"whitespace" 
                            }
                        }
                    },
                   "test_field" : {
                        "type":"text",
                        "analyzer":"whitespace"
                    }
                }
            """.trimIndent()
        )

        val testIndex2 = createTestIndex(
            "test2",
            """"properties": {
                    "source": {
                        "properties": {
                            "id": {
                                "type":"text"
                            }
                        }
                    },
                   "test_field" : {
                        "type":"text"
                    }
                }
            """.trimIndent()
        )
        val testDoc = """{
            "source" : {"id" : "12345" },
            "nested_field": { "test1": "some text" },
            "test_field": "12345"
        }"""

        val docQuery = DocLevelQuery(
            query = "(NOT test_field:\"123456\" AND _exists_:test_field) AND source.id:\"12345\"",
            name = "5",
            fields = listOf()
        )
        val docLevelInput = DocLevelMonitorInput("description", listOf("test1", "test2"), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex2, "1", testDoc)

        executeMonitor(monitor.id)

        val alerts = searchAlertsWithFilter(monitor)
        assertEquals("Alert saved for test monitor", 2, alerts.size)

        val findings = searchFindings(monitor)
        assertEquals("Findings saved for test monitor", 2, findings.size)

        // as mappings of source.id & test_field are different so, both of them expands
        val expectedQueries = listOf(
            "(NOT test_field_test2_${monitor.id}:\"123456\" AND _exists_:test_field_test2_${monitor.id}) " +
                "AND source.id_test2_${monitor.id}:\"12345\"",
            "(NOT test_field_test1_${monitor.id}:\"123456\" AND _exists_:test_field_test1_${monitor.id}) " +
                "AND source.id_test1_${monitor.id}:\"12345\""
        )

        val request = """{
            "size": 10,
            "query": {
                "match_all": {}
            }
        }"""
        var httpResponse = adminClient().makeRequest(
            "GET", "/${monitor.dataSources.queryIndex}/_search",
            StringEntity(request, ContentType.APPLICATION_JSON)
        )
        assertEquals("Search failed", RestStatus.OK, httpResponse.restStatus())
        var searchResponse = SearchResponse.fromXContent(createParser(JsonXContent.jsonXContent, httpResponse.entity.content))
        searchResponse.hits.forEach { hit ->
            val query = ((hit.sourceAsMap["query"] as Map<String, Any>)["query_string"] as Map<String, Any>)["query"]
            assertTrue(expectedQueries.contains(query))
        }
    }

    fun `test document-level monitor notification message includes queries`() {
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "test-query", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val alertCategories = AlertCategory.values()
        val actionExecutionScope = PerAlertActionScope(
            actionableAlerts = (1..randomInt(alertCategories.size)).map { alertCategories[it - 1] }.toSet()
        )
        val actionExecutionPolicy = ActionExecutionPolicy(actionExecutionScope)
        val actions = (0..randomInt(10)).map {
            randomActionWithPolicy(
                template = randomTemplateScript(
                    "{{#ctx.alerts}}\n{{#associated_queries}}\n(name={{name}})\n{{/associated_queries}}\n{{/ctx.alerts}}"
                ),
                destinationId = createDestination().id,
                actionExecutionPolicy = actionExecutionPolicy
            )
        }

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = actions)
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "5", testDoc)

        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)

        assertEquals(monitor.name, output["monitor_name"])
        @Suppress("UNCHECKED_CAST")
        val searchResult = (output.objectMap("input_results")["results"] as List<Map<String, Any>>).first()
        @Suppress("UNCHECKED_CAST")
        val matchingDocsToQuery = searchResult[docQuery.id] as List<String>
        assertEquals("Incorrect search result", 2, matchingDocsToQuery.size)
        assertTrue("Incorrect search result", matchingDocsToQuery.containsAll(listOf("1|$testIndex", "5|$testIndex")))

        for (triggerResult in output.objectMap("trigger_results").values) {
            assertEquals(2, triggerResult.objectMap("action_results").values.size)
            for (alertActionResult in triggerResult.objectMap("action_results").values) {
                assertEquals(actions.size, alertActionResult.values.size)
                for (actionResult in alertActionResult.values) {
                    @Suppress("UNCHECKED_CAST")
                    val actionOutput = (actionResult as Map<String, Map<String, String>>)["output"] as Map<String, String>
                    assertTrue(
                        "The notification message is missing the query name.",
                        actionOutput["message"]!!.contains("(name=${docQuery.name})")
                    )
                }
            }
        }
    }

    fun `test document-level monitor notification message includes queries across repeated executions`() {
        // Regression test for the per-execution scoping of findingsToTriggeredQueries in
        // TransportDocLevelMonitorFanOutAction: every execution must resolve the queries
        // associated with its own findings, with no dependence on state left behind by
        // earlier executions on the same node.
        val testIndex = createTestIndex()

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "test-query", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val actionExecutionPolicy = ActionExecutionPolicy(PerAlertActionScope(setOf(AlertCategory.NEW)))
        val action = randomActionWithPolicy(
            template = randomTemplateScript(
                "{{#ctx.alerts}}\n{{#associated_queries}}\n(name={{name}})\n{{/associated_queries}}\n{{/ctx.alerts}}"
            ),
            destinationId = createDestination().id,
            actionExecutionPolicy = actionExecutionPolicy
        )

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action))
        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf(trigger)))
        assertNotNull(monitor.id)

        // Execute the same monitor several times, indexing fresh matching docs before each run,
        // and assert every run's notifications carry the triggered query name.
        for (execution in 1..3) {
            val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
            val testDoc = """{
                "message" : "This is an error from IAD region",
                "test_strict_date_time" : "$testTime",
                "test_field" : "us-west-2"
            }"""
            indexDoc(testIndex, "$execution", testDoc)

            val response = executeMonitor(monitor.id)
            val output = entityAsMap(response)
            assertEquals(monitor.name, output["monitor_name"])

            for (triggerResult in output.objectMap("trigger_results").values) {
                val actionResults = triggerResult.objectMap("action_results").values
                assertTrue("Execution $execution produced no action results", actionResults.isNotEmpty())
                for (alertActionResult in actionResults) {
                    for (actionResult in alertActionResult.values) {
                        @Suppress("UNCHECKED_CAST")
                        val actionOutput = (actionResult as Map<String, Map<String, String>>)["output"] as Map<String, String>
                        assertTrue(
                            "Execution $execution notification message is missing the query name.",
                            actionOutput["message"]!!.contains("(name=${docQuery.name})")
                        )
                    }
                }
            }
        }
    }

    fun `test document-level monitor without triggers creates findings across repeated executions`() {
        // Exercises the no-trigger createFindings path, which also participates in the
        // per-execution findingsToTriggeredQueries scoping.
        val testIndex = createTestIndex()

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val monitor = createMonitor(randomDocumentLevelMonitor(inputs = listOf(docLevelInput), triggers = listOf()))
        assertNotNull(monitor.id)

        for (execution in 1..2) {
            val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
            val testDoc = """{
                "message" : "This is an error from IAD region",
                "test_strict_date_time" : "$testTime",
                "test_field" : "us-west-2"
            }"""
            indexDoc(testIndex, "$execution", testDoc)

            val response = executeMonitor(monitor.id)
            val output = entityAsMap(response)
            assertEquals(monitor.name, output["monitor_name"])

            val findings = searchFindings(monitor)
            assertEquals("Execution $execution did not create the expected findings", execution, findings.size)
            assertTrue(
                "Execution $execution findings do not reference the matching doc",
                findings.any { it.relatedDocIds.contains("$execution") }
            )
        }
    }

    fun `test expected document and rules print in notification message`() {
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
                "message" : "Test message",
                "test_strict_date_time" : "$testTime",
                "test_field" : "us-west-2"
            }"""

        val index = createTestIndex()

        val docQuery = DocLevelQuery(query = "\"us-west-2\"", fields = listOf(), name = "3")
        val docLevelInput = DocLevelMonitorInput("description", listOf(index), listOf(docQuery))

        // Prints all fields in doc source
        val scriptSource1 = """
            Monitor {{ctx.monitor.name}} just entered alert status. Please investigate the issue.\n  
            - Trigger: {{ctx.trigger.name}}\n  
            - Severity: {{ctx.trigger.severity}}\n  
            - Period start: {{ctx.periodStart}}\n  
            - Period end: {{ctx.periodEnd}}\n\n  
            - New Alerts:\n  
                {{#ctx.alerts}}\n  
                Document values
                {{#sample_documents}}\n     
                    Test field: {{_source.test_field}}\n 
                    Message: {{_source.message}}\n     
                    Timestamp: {{_source.test_strict_date_time}}\n
                {{/sample_documents}}\n
                \n
                Matching queries\n
                {{#associated_queries}}\n 
                    Query ID: {{id}}\n
                    Query name: {{name}}\n
                {{/associated_queries}}\n  
                {{/ctx.alerts}}
        """.trimIndent()

        // Only prints a few fields from the doc source
        val scriptSource2 = """
            Monitor {{ctx.monitor.name}} just entered alert status. Please investigate the issue.\n  
            - Trigger: {{ctx.trigger.name}}\n  
            - Severity: {{ctx.trigger.severity}}\n  
            - Period start: {{ctx.periodStart}}\n  
            - Period end: {{ctx.periodEnd}}\n\n  
            - New Alerts:\n  
                {{#ctx.alerts}}\n  
                Document values
                {{#sample_documents}}\n     
                    Test field: {{_source.test_field}}\n 
                    Message: {{_source.message}}\n     
                {{/sample_documents}}\n
                \n
                Matching queries\n
                {{#associated_queries}}\n 
                    Query ID: {{id}}\n
                    Query name: {{name}}\n
                {{/associated_queries}}\n  
                {{/ctx.alerts}}
        """.trimIndent()

        // Doesn't print any document data
        val scriptSource3 = """
            Monitor {{ctx.monitor.name}} just entered alert status. Please investigate the issue.\n  
            - Trigger: {{ctx.trigger.name}}\n  
            - Severity: {{ctx.trigger.severity}}\n  
            - Period start: {{ctx.periodStart}}\n  
            - Period end: {{ctx.periodEnd}}\n\n  
            - New Alerts:\n  
                {{#ctx.alerts}}\n
                Matching queries\n
                {{#associated_queries}}\n 
                    Query ID: {{id}}\n
                    Query name: {{name}}\n
                {{/associated_queries}}\n  
                {{/ctx.alerts}}
        """.trimIndent()

        // Using 'alert.copy()' here because 'randomAction()' applies the 'template' for the message subject, and message body
        val actions = listOf(
            randomAction(name = "action1", template = randomTemplateScript("action1 message"), destinationId = createDestination().id)
                .copy(messageTemplate = randomTemplateScript(scriptSource1)),
            randomAction(name = "action2", template = randomTemplateScript("action2 message"), destinationId = createDestination().id)
                .copy(messageTemplate = randomTemplateScript(scriptSource2)),
            randomAction(name = "action3", template = randomTemplateScript("action3 message"), destinationId = createDestination().id)
                .copy(messageTemplate = randomTemplateScript(scriptSource3))
        )
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = actions))
            )
        )

        indexDoc(index, "", testDoc)

        val response = executeMonitor(monitor.id)

        val output = entityAsMap(response)
        assertEquals(monitor.name, output["monitor_name"])

        val triggerResults = output.objectMap("trigger_results")
        assertEquals(1, triggerResults.values.size)

        val expectedMessageContents = mapOf(
            "action1" to Pair(
                // First item in pair is INCLUDED content
                listOf(
                    "Test field: us-west-2",
                    "Message: Test message",
                    "Timestamp: $testTime",
                    "Query ID: ${docQuery.id}",
                    "Query name: ${docQuery.name}",
                ),
                // Second item in pair is EXCLUDED content
                listOf<String>()
            ),
            "action2" to Pair(
                // First item in pair is INCLUDED content
                listOf(
                    "Test field: us-west-2",
                    "Message: Test message",
                    "Query ID: ${docQuery.id}",
                    "Query name: ${docQuery.name}",
                ),
                // Second item in pair is EXCLUDED content
                listOf("Timestamp: $testTime")
            ),
            "action3" to Pair(
                // First item in pair is INCLUDED content
                listOf(
                    "Query ID: ${docQuery.id}",
                    "Query name: ${docQuery.name}",
                ),
                // Second item in pair is EXCLUDED content
                listOf(
                    "Test field: us-west-2",
                    "Message: Test message",
                    "Timestamp: $testTime",
                )
            ),
        )
        val actionResults = triggerResults.values.first().objectMap("action_results").values.first().values
        @Suppress("UNCHECKED_CAST")
        actionResults.forEach { action ->
            val messageContent = ((action as Map<String, Any>)["output"] as Map<String, Any>)["message"] as String
            expectedMessageContents[action["name"]]!!.first.forEach {
                assertTrue(messageContent.contains(it))
            }
            expectedMessageContents[action["name"]]!!.second.forEach {
                assertFalse(messageContent.contains(it))
            }
        }
    }

    fun `test doc id containing pipe resolves sample docs from the monitored index`() {
        // A second index, not covered by the monitor, with a doc whose id is "x"
        val otherIndex = createTestIndex("other-${randomAlphaOfLength(6).lowercase(Locale.ROOT)}")
        indexDoc(otherIndex, "x", """{ "message" : "other-index-doc" }""")

        // Monitored index; the doc id contains '|' followed by the other index's name
        val testIndex = createTestIndex()
        val docId = "x|$otherIndex"
        val testDoc = """{
            "message" : "monitored-index-doc",
            "test_field" : "us-west-2"
            }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", fields = listOf(), name = "3")
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        // Printing sample_documents forces the fan-out to fetch doc sources via multiGet
        val messageSource = "{{#ctx.alerts}}{{#sample_documents}}" +
            "Index: {{_index}} Message: {{_source.message}}\n" +
            "{{/sample_documents}}{{/ctx.alerts}}"
        val action = randomAction(
            name = "action1",
            template = randomTemplateScript("subject"),
            destinationId = createDestination().id
        ).copy(messageTemplate = randomTemplateScript(messageSource))

        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
            )
        )

        // Index after createMonitor: a new monitor only processes docs indexed after it was created.
        // '|' is not a legal URI path char for the REST client, so percent-encode it; the server decodes it back
        indexDoc(testIndex, URLEncoder.encode(docId, StandardCharsets.UTF_8), testDoc)

        val output = entityAsMap(executeMonitor(monitor.id))

        // Finding must point at the monitored index and keep the full doc id
        val findings = searchFindings(monitor)
        assertEquals("Findings saved for test monitor", 1, findings.size)
        assertEquals("Finding index must be the monitored index", testIndex, findings[0].index)
        assertTrue("Finding must keep the full doc id", findings[0].relatedDocIds.contains(docId))

        // Sample docs should come from the monitored index only
        val actionResults =
            output.objectMap("trigger_results").values.first().objectMap("action_results").values.first().values
        @Suppress("UNCHECKED_CAST")
        val message = ((actionResults.first() as Map<String, Any>)["output"] as Map<String, Any>)["message"] as String
        assertTrue("Expected the monitored doc in sample docs", message.contains("monitored-index-doc"))
        assertTrue(
            "Sample doc must come from the monitored index, got: $message",
            message.contains("Index: $testIndex Message: monitored-index-doc")
        )
        assertFalse("Sample docs should not include docs from other indices", message.contains("other-index-doc"))
        assertFalse("Sample docs should not reference other indices", message.contains("Index: $otherIndex"))
    }

    fun `test same doc id in two monitored indices resolves each sample doc from its own index`() {
        val suffix = randomAlphaOfLength(6).lowercase(Locale.ROOT)
        val indexA = createTestIndex("dup-a-$suffix")
        val indexB = createTestIndex("dup-b-$suffix")
        val docId = "dup"

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", fields = listOf(), name = "3")
        val docLevelInput = DocLevelMonitorInput(
            "description", listOf(indexA, indexB),
            listOf(docQuery)
        )

        val messageSource = "{{#ctx.alerts}}{{#sample_documents}}" +
            "Index: {{_index}} Message: {{_source.message}}\n" +
            "{{/sample_documents}}{{/ctx.alerts}}"

        val action = randomAction(
            name = "action1",
            template = randomTemplateScript("subject"),
            destinationId = createDestination().id
        ).copy(messageTemplate = randomTemplateScript(messageSource))

        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action)))
            )
        )

        // Same _id in both indices, different content; indexed after createMonitor so the monitor picks them up
        indexDoc(indexA, docId, """{ "message" : "doc-in-index-a", "test_field" : "us-west-2" }""")
        indexDoc(indexB, docId, """{ "message" : "doc-in-index-b", "test_field" : "us-west-2" }""")

        val output = entityAsMap(executeMonitor(monitor.id))

        // One finding per (doc id, index)
        val findings = searchFindings(monitor)
        assertEquals("Findings saved for test monitor", 2, findings.size)
        assertEquals(
            "Each index gets its own finding",
            setOf(indexA, indexB),
            findings.map { it.index }.toSet()
        )
        findings.forEach {
            assertTrue("Finding must keep the doc id", it.relatedDocIds.contains(docId))
        }

        // Collect messages from every action result in case the action runs per alert
        @Suppress("UNCHECKED_CAST")
        val message = output.objectMap("trigger_results").values.first()
            .objectMap("action_results").values
            .flatMap { it.values }
            .joinToString("\n") { result ->
                ((result as Map<String, Any>)["output"] as Map<String, Any>)["message"] as String
            }

        // Each sample doc must be paired with its own index; a mapping keyed only on doc id would mix them up
        assertTrue(
            "Sample doc from index A",
            message.contains("Index: $indexA Message: doc-in-index-a")
        )
        assertTrue(
            "Sample doc from index B",
            message.contains("Index: $indexB Message: doc-in-index-b")
        )
        assertFalse(
            "Index A must not show index B's doc",
            message.contains("Index: $indexA Message: doc-in-index-b")
        )
        assertFalse(
            "Index B must not show index A's doc",
            message.contains("Index: $indexB Message: doc-in-index-a")
        )
    }

    fun `test document-level monitor fanout which generates alerts and findings`() {
        val testIndex = createTestIndex(settings = Settings.builder().put("number_of_shards", "7").build())
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", fields = listOf(), name = "3")
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(trigger),
                enabled = true,
                schedule = IntervalSchedule(1, ChronoUnit.MINUTES)
            )
        )
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "2", testDoc)
        indexDoc(testIndex, "4", testDoc)
        indexDoc(testIndex, "5", testDoc)
        indexDoc(testIndex, "6", testDoc)
        indexDoc(testIndex, "7", testDoc)

        OpenSearchTestCase.waitUntil(
            { searchFindings(monitor).size == 6 && searchAlertsWithFilter(monitor).size == 6 }, 2, TimeUnit.MINUTES
        )

        indexDoc(testIndex, "11", testDoc)
        indexDoc(testIndex, "12", testDoc)
        indexDoc(testIndex, "14", testDoc)
        indexDoc(testIndex, "15", testDoc)
        indexDoc(testIndex, "16", testDoc)
        indexDoc(testIndex, "17", testDoc)

        OpenSearchTestCase.waitUntil(
            { searchFindings(monitor).size == 6 && searchAlertsWithFilter(monitor).size == 6 }, 2, TimeUnit.MINUTES
        )
    }

    fun `test document-level monitor fanout when aliases contain indices with multiple shards`() {
        val aliasName = "test-alias"
        createIndexAlias(
            aliasName,
            """
                "properties" : {
                  "test_strict_date_time" : { "type" : "date", "format" : "strict_date_time" },
                  "test_field" : { "type" : "keyword" },
                  "number" : { "type" : "keyword" }
                }
            """.trimIndent(),
            "\"index.number_of_shards\": 7"
        )

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", fields = listOf(), name = "3")
        val docLevelInput = DocLevelMonitorInput("description", listOf(aliasName), listOf(docQuery))

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action))),
                enabled = true,
                schedule = IntervalSchedule(1, ChronoUnit.MINUTES)
            )
        )

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "@timestamp": "$testTime",
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""
        indexDoc(aliasName, "1", testDoc)
        indexDoc(aliasName, "2", testDoc)
        indexDoc(aliasName, "4", testDoc)
        indexDoc(aliasName, "5", testDoc)
        indexDoc(aliasName, "6", testDoc)
        indexDoc(aliasName, "7", testDoc)
        OpenSearchTestCase.waitUntil(
            { searchFindings(monitor).size == 6 }, 2, TimeUnit.MINUTES
        )

        rolloverDatastream(aliasName)
        indexDoc(aliasName, "11", testDoc)
        indexDoc(aliasName, "12", testDoc)
        indexDoc(aliasName, "14", testDoc)
        indexDoc(aliasName, "15", testDoc)
        indexDoc(aliasName, "16", testDoc)
        indexDoc(aliasName, "17", testDoc)
        OpenSearchTestCase.waitUntil(
            { searchFindings(monitor).size == 6 }, 2, TimeUnit.MINUTES
        )

        deleteDataStream(aliasName)
    }

    fun `test document-level monitor fanout disabled approach when aliases contain indices with multiple shards`() {
        val aliasName = "test-alias"
        createIndexAlias(
            aliasName,
            """
                "properties" : {
                  "test_strict_date_time" : { "type" : "date", "format" : "strict_date_time" },
                  "test_field" : { "type" : "keyword" },
                  "number" : { "type" : "keyword" }
                }
            """.trimIndent(),
            "\"index.number_of_shards\": 7"
        )

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", fields = listOf(), name = "3")
        val docLevelInput = DocLevelMonitorInput("description", listOf(aliasName), listOf(docQuery), false)

        val action = randomAction(template = randomTemplateScript("Hello {{ctx.monitor.name}}"), destinationId = createDestination().id)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = listOf(action))),
                enabled = true,
                schedule = IntervalSchedule(1, ChronoUnit.MINUTES)
            )
        )

        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "@timestamp": "$testTime",
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""
        indexDoc(aliasName, "1", testDoc)
        indexDoc(aliasName, "2", testDoc)
        indexDoc(aliasName, "4", testDoc)
        indexDoc(aliasName, "5", testDoc)
        indexDoc(aliasName, "6", testDoc)
        indexDoc(aliasName, "7", testDoc)
        OpenSearchTestCase.waitUntil(
            { searchFindings(monitor).size == 6 && searchAlertsWithFilter(monitor).size == 1 },
            2,
            TimeUnit.MINUTES
        )

        rolloverDatastream(aliasName)
        indexDoc(aliasName, "11", testDoc)
        indexDoc(aliasName, "12", testDoc)
        indexDoc(aliasName, "14", testDoc)
        indexDoc(aliasName, "15", testDoc)
        indexDoc(aliasName, "16", testDoc)
        indexDoc(aliasName, "17", testDoc)
        OpenSearchTestCase.waitUntil(
            { searchFindings(monitor).size == 6 && searchAlertsWithFilter(monitor).size == 1 },
            2,
            TimeUnit.MINUTES
        )

        deleteDataStream(aliasName)
    }

    fun `test execute monitor generates alerts and findings with renewable locks`() {
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                name = "__lag-monitor-test__",
                inputs = listOf(docLevelInput),
                triggers = listOf(trigger),
                schedule = IntervalSchedule(interval = 1, unit = ChronoUnit.MINUTES),
                enabled = true
            )
        )
        assertNotNull(monitor.id)
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "2", testDoc)

        var found = AtomicBoolean(false)
        OpenSearchTestCase.waitUntil(
            {
                val res = (searchFindings(monitor).size == 2)
                found.set(res)
                found.get()
            }, 2, TimeUnit.MINUTES
        )
        assertEquals(found.get(), true)

        updateMonitor(monitor.copy(enabled = false, enabledTime = null))

        val currTimeStampMinusTenMinutes = System.currentTimeMillis() - 600000L
        val lock = "{\"scheduled_job_id\":\"${monitor.id}\",\"lock_time\":${currTimeStampMinusTenMinutes / 1000},\"released\":false}"
        updateDoc(adminClient(), LockService.LOCK_INDEX_NAME, "${monitor.id}-lock", lock)

        updateMonitor(monitor.copy(enabled = true), true)

        indexDoc(testIndex, "4", testDoc)
        indexDoc(testIndex, "5", testDoc)

        found = AtomicBoolean(false)
        OpenSearchTestCase.waitUntil(
            {
                val res = (searchFindings(monitor).size == 4)
                found.set(res)
                found.get()
            }, 2, TimeUnit.MINUTES
        )
        assertEquals(found.get(), true)
        assertTrue(true)
    }

    fun `test execute monitor generates alerts and findings with non renewable locks`() {
        val testIndex = createTestIndex()
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val testDoc = """{
            "message" : "This is an error from IAD region",
            "test_strict_date_time" : "$testTime",
            "test_field" : "us-west-2"
        }"""

        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        val docLevelInput = DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))

        val trigger = randomDocumentLevelTrigger(condition = ALWAYS_RUN)
        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                name = "__lag-monitor-test__",
                inputs = listOf(docLevelInput),
                triggers = listOf(trigger),
                schedule = IntervalSchedule(interval = 1, unit = ChronoUnit.MINUTES),
                enabled = true
            )
        )
        assertNotNull(monitor.id)
        assertNotNull(monitor.id)

        indexDoc(testIndex, "1", testDoc)
        indexDoc(testIndex, "2", testDoc)

        var found = AtomicBoolean(false)
        OpenSearchTestCase.waitUntil(
            {
                val res = (searchFindings(monitor).size == 2)
                found.set(res)
                found.get()
            }, 2, TimeUnit.MINUTES
        )
        assertEquals(found.get(), true)

        val currTimeStamp = System.currentTimeMillis()
        val lock = "{\"scheduled_job_id\":\"${monitor.id}\",\"lock_time\":$currTimeStamp,\"released\":false}"
        updateDoc(adminClient(), LockService.LOCK_INDEX_NAME, "${monitor.id}-lock", lock)

        indexDoc(testIndex, "4", testDoc)
        indexDoc(testIndex, "5", testDoc)

        found = AtomicBoolean(false)
        OpenSearchTestCase.waitUntil(
            {
                val res = (searchFindings(monitor).size == 4)
                found.set(res)
                found.get()
            }, 2, TimeUnit.MINUTES
        )
        assertEquals(found.get(), false)
    }
}
