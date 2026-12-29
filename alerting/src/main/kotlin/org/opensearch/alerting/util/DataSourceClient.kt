/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.util

import org.opensearch.alerting.AlertingPlugin
import org.opensearch.alerting.opensearchapi.suspendUntil
import org.opensearch.core.action.ActionListener
import org.opensearch.remote.metadata.client.PutDataObjectRequest
import org.opensearch.remote.metadata.client.PutDataObjectResponse
import org.opensearch.remote.metadata.client.SdkClient
import org.opensearch.transport.client.Client

/**
 * Sends a call on a monitor's data source index with the client that fits the index name.
 *
 * An index that alerting registers as a system index is read and written as the plugin subject. Any other name, which
 * only a transport caller such as security-analytics can set, keeps the stashed context that it runs in today.
 */
class DataSourceClient(
    private val client: Client,
    private val pluginClient: AlertingPluginClient,
    private val sdkClient: SdkClient,
    private val pluginSdkClient: PluginSdkClient
) {
    companion object {
        /** Returns true when [index] is one of the system indices that alerting registers. */
        fun isAlertingSystemIndex(index: String): Boolean =
            AlertingPlugin.SYSTEM_INDEX_DESCRIPTORS.any { it.matchesIndexPattern(index) }
    }

    /**
     * Runs [call] on the client for [index] and suspends until it completes.
     *
     * @param index the data source index that the call reads or writes
     * @param call sends the request with the client it receives
     */
    suspend fun <T> execute(index: String, call: Client.(ActionListener<T>) -> Unit): T =
        if (isAlertingSystemIndex(index)) {
            pluginClient.suspendUntil(call)
        } else {
            client.threadPool().threadContext.suspendStashed { listener -> client.call(listener) }
        }

    /**
     * Writes [request] with the client for its index.
     *
     * @param request the write, whose index selects the client
     */
    suspend fun putDataObject(request: PutDataObjectRequest): PutDataObjectResponse =
        if (isAlertingSystemIndex(request.index())) {
            pluginSdkClient.sdkClient.putDataObjectAsync(request).await()
        } else {
            client.threadPool().threadContext.stashContext().use { sdkClient.putDataObjectAsync(request) }.await()
        }
}
