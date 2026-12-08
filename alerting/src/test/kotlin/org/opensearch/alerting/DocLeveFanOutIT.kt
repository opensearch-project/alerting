package org.opensearch.alerting

import org.apache.http.entity.ContentType.APPLICATION_JSON
import org.apache.http.entity.StringEntity
import org.junit.Assert
import org.opensearch.alerting.alerts.AlertIndices
import org.opensearch.alerting.settings.AlertingSettings
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.commons.alerting.model.DocLevelMonitorInput
import org.opensearch.commons.alerting.model.DocLevelQuery
import org.opensearch.commons.alerting.model.Monitor
import org.opensearch.commons.alerting.model.ScheduledJob
import org.opensearch.commons.alerting.model.action.ActionExecutionPolicy
import org.opensearch.commons.alerting.model.action.PerExecutionActionScope
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit.MILLIS

class DocLeveFanOutIT : AlertingRestTestCase() {

    fun `test execution reaches endtime before completing execution`() {
        var updateSettings =
            adminClient().updateSettings(AlertingSettings.DOC_LEVEL_MONITOR_EXECUTION_MAX_DURATION.key, TimeValue.timeValueNanos(1))
        val updateSettings1 = adminClient().updateSettings(AlertingSettings.FINDING_HISTORY_ENABLED.key, false)
        logger.info(updateSettings1)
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
        val trigger1 = randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = actions)
        val trigger2 = randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = actions)
        val trigger3 = randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = actions)
        val trigger4 = randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = actions)
        val trigger5 = randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = actions)
        val trigger6 = randomDocumentLevelTrigger(condition = ALWAYS_RUN, actions = actions)

        val monitor = createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(docLevelInput),
                triggers = listOf(trigger, trigger1, trigger2, trigger3, trigger4, trigger5, trigger6)
            )
        )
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
            adminClient().updateSettings(AlertingSettings.DOC_LEVEL_MONITOR_EXECUTION_MAX_DURATION.key, TimeValue.timeValueMinutes(4))
        logger.info(updateSettings)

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

    fun `test fan-out nodes do not overwrite each other's last run context`() {
        val testIndex = createTestIndex(settings = shardedIndexSettings())
        val monitor = createUsWest2Monitor(testIndex)

        // Every run, each fan-out node reports the shards it read. If a node could also report the shards it did not
        // read, the run's last run context would lose another node's progress and the next run would read those
        // documents again.
        var indexed = 0
        repeat(4) {
            bulkIndexUsWest2Docs(testIndex, "r$it", 30)
            indexed += 30
            executeMonitor(monitor.id)
            val docIds = findingDocIds(monitor)
            assertEquals(indexed, docIds.size)
            assertEquals(indexed, docIds.toSet().size)
        }
    }

    fun `test doc level monitor finds new documents across fan-out nodes after its index is recreated`() {
        val testIndex = createTestIndex(settings = shardedIndexSettings())
        val monitor = createUsWest2Monitor(testIndex)
        bulkIndexUsWest2Docs(testIndex, "a", 600)
        executeMonitor(monitor.id)
        assertEquals(600, findingDocIds(monitor).size)

        // Every shard of the recreated index ends below its saved seq_no, so each node resets its shards to their
        // current end, skipping the documents already there. No node's response may undo another node's reset.
        deleteIndex(testIndex)
        createTestIndex(testIndex, shardedIndexSettings())
        bulkIndexUsWest2Docs(testIndex, "b", 120)
        executeMonitor(monitor.id)
        assertTrue(findingDocIds(monitor).none { it.startsWith("b") })

        bulkIndexUsWest2Docs(testIndex, "c", 12)
        executeMonitor(monitor.id)
        val newFindings = findingDocIds(monitor).filter { it.startsWith("c") }
        assertEquals((0 until 12).map { "c$it" }.sorted(), newFindings.sorted())
    }

    fun `test doc level monitor reads every document indexed after its index is recreated empty`() {
        val testIndex = createTestIndex(settings = shardedIndexSettings())
        val monitor = createUsWest2Monitor(testIndex)
        bulkIndexUsWest2Docs(testIndex, "a", 600)
        executeMonitor(monitor.id)
        assertEquals(600, findingDocIds(monitor).size)

        // Every shard of the recreated index is empty, so each node resets its shards to -1 and the run must save -1.
        deleteIndex(testIndex)
        createTestIndex(testIndex, shardedIndexSettings())
        executeMonitor(monitor.id)
        assertEquals((0 until 6).associate { "$it" to -1L }, lastRunContextSeqNos(monitor, testIndex))

        // The next run reads every shard from the start, so no document indexed after the recreate is skipped.
        bulkIndexUsWest2Docs(testIndex, "b", 12)
        executeMonitor(monitor.id)
        val newFindings = findingDocIds(monitor).filter { it.startsWith("b") }
        assertEquals((0 until 12).map { "b$it" }.sorted(), newFindings.sorted())
    }

    private fun shardedIndexSettings(): Settings =
        Settings.builder().put("index.number_of_shards", 6).put("index.number_of_replicas", 0).build()

    private fun createUsWest2Monitor(testIndex: String): Monitor {
        val docQuery = DocLevelQuery(query = "test_field:\"us-west-2\"", name = "3", fields = listOf())
        return createMonitor(
            randomDocumentLevelMonitor(
                inputs = listOf(DocLevelMonitorInput("description", listOf(testIndex), listOf(docQuery))),
                triggers = listOf(randomDocumentLevelTrigger(condition = ALWAYS_RUN))
            )
        )
    }

    /** Related doc ids of all the monitor's findings, one entry per finding. */
    private fun findingDocIds(monitor: Monitor): List<String> {
        refreshIndex(AlertIndices.ALL_FINDING_INDEX_PATTERN)
        val request = """{ "size": 1000, "query": { "term": { "monitor_id": "${monitor.id}" } } }"""
        val response = adminClient().makeRequest(
            "GET", "${AlertIndices.ALL_FINDING_INDEX_PATTERN}/_search", StringEntity(request, APPLICATION_JSON)
        )
        @Suppress("UNCHECKED_CAST")
        val hits = (entityAsMap(response)["hits"] as Map<String, Any>)["hits"] as List<Map<String, Any>>
        @Suppress("UNCHECKED_CAST")
        return hits.flatMap { (it["_source"] as Map<String, Any>)["related_doc_ids"] as List<String> }
    }

    /** Saved seq_no per shard of [testIndex] in the monitor's last run context. */
    private fun lastRunContextSeqNos(monitor: Monitor, testIndex: String): Map<String, Long> {
        val response = adminClient().makeRequest("GET", "${ScheduledJob.SCHEDULED_JOBS_INDEX}/_doc/${monitor.id}-metadata")
        @Suppress("UNCHECKED_CAST")
        val metadata = (entityAsMap(response)["_source"] as Map<String, Any>)["metadata"] as Map<String, Any>
        @Suppress("UNCHECKED_CAST")
        val context = (metadata["last_run_context"] as Map<String, Any>)[testIndex] as Map<String, Any>
        return context.filterKeys { it != "index" && it != "shards_count" }.mapValues { it.value.toString().toLong() }
    }

    private fun bulkIndexUsWest2Docs(testIndex: String, idPrefix: String, count: Int) {
        val testTime = DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now().truncatedTo(MILLIS))
        val body = (0 until count).joinToString("\n", postfix = "\n") {
            """{ "index" : { "_index" : "$testIndex", "_id" : "$idPrefix$it" } }""" + "\n" +
                """{ "test_strict_date_time" : "$testTime", "test_field" : "us-west-2" }"""
        }
        val response = client().makeRequest("POST", "_bulk", mapOf("refresh" to "true"), StringEntity(body, APPLICATION_JSON))
        assertFalse(entityAsMap(response)["errors"] as Boolean)
    }
}
