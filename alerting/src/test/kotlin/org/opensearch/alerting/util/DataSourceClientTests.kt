/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.util

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito
import org.mockito.Mockito.never
import org.mockito.Mockito.verify
import org.opensearch.action.search.SearchRequest
import org.opensearch.action.search.SearchResponse
import org.opensearch.alerting.alerts.AlertIndices
import org.opensearch.alerting.comments.CommentsIndices
import org.opensearch.alerting.core.lock.LockService
import org.opensearch.commons.alerting.model.DataSources
import org.opensearch.commons.alerting.model.ScheduledJob
import org.opensearch.remote.metadata.client.PutDataObjectRequest
import org.opensearch.remote.metadata.client.PutDataObjectResponse
import org.opensearch.remote.metadata.client.SdkClient
import org.opensearch.test.OpenSearchTestCase
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicReference
import org.mockito.Mockito.`when` as whenever

class DataSourceClientTests : OpenSearchTestCase() {

    fun `test alerting's own index names are system indices`() {
        val defaults = DataSources()
        listOf(
            defaults.alertsIndex,
            defaults.alertsHistoryIndex!!,
            defaults.findingsIndex,
            defaults.queryIndex,
            AlertIndices.ALL_ALERT_INDEX_PATTERN,
            AlertIndices.ALL_FINDING_INDEX_PATTERN,
            ScheduledJob.SCHEDULED_JOBS_INDEX,
            CommentsIndices.COMMENTS_HISTORY_WRITE_INDEX,
            LockService.LOCK_INDEX_NAME
        ).forEach { assertTrue(it, DataSourceClient.isAlertingSystemIndex(it)) }
    }

    fun `test names that other plugins set are not alerting system indices`() {
        listOf(
            ".opensearch-sap-cloudtrail-alerts",
            ".opensearch-sap-cloudtrail-findings*",
            "<.opensearch-sap-cloudtrail-alerts-history-{now/d}-1>",
            ".opensearch-sap-cloudtrail-detectors-queries",
            "custom-alerts",
            ""
        ).forEach { assertFalse(it, DataSourceClient.isAlertingSystemIndex(it)) }
    }

    fun `test execute sends a call on an own index as the plugin subject`() {
        val node = RecordingNodeClient()
        val dataSourceClient = DataSourceClient(node.client, node.pluginClient(), Mockito.mock(SdkClient::class.java), plugin())
        node.threadContext.putTransient(RecordingNodeClient.CALLER_KEY, "alice")

        val response = Mockito.mock(SearchResponse::class.java)
        val result = runBlocking {
            val call = async(start = CoroutineStart.UNDISPATCHED) {
                dataSourceClient.execute<SearchResponse>(AlertIndices.ALERT_INDEX) { search(SearchRequest(), it) }
            }
            node.pending.get().onResponse(response)
            call.await()
        }

        assertSame(response, result)
        assertEquals(TestPluginSubject.SUBJECT_NAME, node.seenSubject.get())
        assertNull("the caller's transient headers reached the plugin call", node.seenCaller.get())
        assertEquals("alice", node.threadContext.getTransient<Any>(RecordingNodeClient.CALLER_KEY))
    }

    fun `test execute keeps a call on another plugin's index stashed`() {
        val node = RecordingNodeClient()
        val dataSourceClient = DataSourceClient(node.client, node.pluginClient(), Mockito.mock(SdkClient::class.java), plugin())
        node.threadContext.putTransient(RecordingNodeClient.CALLER_KEY, "alice")

        val response = Mockito.mock(SearchResponse::class.java)
        val result = runBlocking {
            val call = async(start = CoroutineStart.UNDISPATCHED) {
                dataSourceClient.execute<SearchResponse>(".opensearch-sap-cloudtrail-alerts") { search(SearchRequest(), it) }
            }
            node.pending.get().onResponse(response)
            call.await()
        }

        assertSame(response, result)
        assertNull("the call ran as the plugin subject", node.seenSubject.get())
        assertNull("the call was not stashed", node.seenCaller.get())
        assertEquals("alice", node.threadContext.getTransient<Any>(RecordingNodeClient.CALLER_KEY))
    }

    fun `test putDataObject writes an own index with the plugin SdkClient`() {
        val node = RecordingNodeClient()
        val nodeSdkClient = Mockito.mock(SdkClient::class.java)
        val pluginSdkClient = Mockito.mock(SdkClient::class.java)
        val response = Mockito.mock(PutDataObjectResponse::class.java)
        whenever(pluginSdkClient.putDataObjectAsync(any(PutDataObjectRequest::class.java)))
            .thenReturn(CompletableFuture.completedFuture(response))
        val dataSourceClient = DataSourceClient(node.client, node.pluginClient(), nodeSdkClient, PluginSdkClient(pluginSdkClient))

        val result = runBlocking {
            dataSourceClient.putDataObject(PutDataObjectRequest.builder().index(AlertIndices.ALERT_INDEX).build())
        }

        assertSame(response, result)
        verify(nodeSdkClient, never()).putDataObjectAsync(any(PutDataObjectRequest::class.java))
    }

    fun `test putDataObject keeps a write to another plugin's index stashed on the node SdkClient`() {
        val node = RecordingNodeClient()
        val nodeSdkClient = Mockito.mock(SdkClient::class.java)
        val pluginSdkClient = Mockito.mock(SdkClient::class.java)
        val response = Mockito.mock(PutDataObjectResponse::class.java)
        val seenCaller = AtomicReference<Any?>("unset")
        whenever(nodeSdkClient.putDataObjectAsync(any(PutDataObjectRequest::class.java))).thenAnswer {
            seenCaller.set(node.threadContext.getTransient<Any>(RecordingNodeClient.CALLER_KEY))
            CompletableFuture.completedFuture(response)
        }
        val dataSourceClient = DataSourceClient(node.client, node.pluginClient(), nodeSdkClient, PluginSdkClient(pluginSdkClient))
        node.threadContext.putTransient(RecordingNodeClient.CALLER_KEY, "alice")

        val result = runBlocking {
            dataSourceClient.putDataObject(PutDataObjectRequest.builder().index(".opensearch-sap-cloudtrail-alerts").build())
        }

        assertSame(response, result)
        assertNull("the write was not stashed", seenCaller.get())
        assertEquals("alice", node.threadContext.getTransient<Any>(RecordingNodeClient.CALLER_KEY))
        verify(pluginSdkClient, never()).putDataObjectAsync(any(PutDataObjectRequest::class.java))
    }

    private fun plugin() = PluginSdkClient(Mockito.mock(SdkClient::class.java))
}
