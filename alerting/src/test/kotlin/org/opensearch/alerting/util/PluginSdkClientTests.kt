/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.util

import org.mockito.Mockito
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.remote.metadata.client.GetDataObjectRequest
import org.opensearch.remote.metadata.client.SdkClient
import org.opensearch.remote.metadata.client.SdkClientDelegate
import org.opensearch.remote.metadata.client.impl.SdkClientFactory
import org.opensearch.test.OpenSearchTestCase
import java.util.concurrent.Executor
import org.mockito.Mockito.`when` as whenever

class PluginSdkClientTests : OpenSearchTestCase() {

    private val directExecutor = Executor { it.run() }

    fun `test create on the local cluster builds a client whose calls run as the plugin subject`() {
        val node = RecordingNodeClient()
        val nodeSdkClient = SdkClientFactory.createSdkClient(node.client, NamedXContentRegistry.EMPTY, emptyMap(), directExecutor)

        val pluginSdkClient = PluginSdkClient.create(
            nodeSdkClient,
            node.pluginClient(),
            NamedXContentRegistry.EMPTY,
            emptyMap(),
            directExecutor
        )
        assertNotSame(nodeSdkClient, pluginSdkClient.sdkClient)

        node.threadContext.putTransient(RecordingNodeClient.CALLER_KEY, "alice")
        pluginSdkClient.sdkClient.getDataObjectAsync(GetDataObjectRequest.builder().index("index").id("id").build())

        assertEquals(TestPluginSubject.SUBJECT_NAME, node.seenSubject.get())
        assertNull("the caller's transient headers reached the plugin call", node.seenCaller.get())
        assertEquals("alice", node.threadContext.getTransient<Any>(RecordingNodeClient.CALLER_KEY))
    }

    fun `test create with a remote metadata store keeps the node client`() {
        val nodeSdkClient = Mockito.mock(SdkClient::class.java)
        whenever(nodeSdkClient.delegate).thenReturn(Mockito.mock(SdkClientDelegate::class.java))

        val pluginSdkClient = PluginSdkClient.create(
            nodeSdkClient,
            RecordingNodeClient().pluginClient(),
            NamedXContentRegistry.EMPTY,
            emptyMap(),
            directExecutor
        )

        assertSame(nodeSdkClient, pluginSdkClient.sdkClient)
    }
}
