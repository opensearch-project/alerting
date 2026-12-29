/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.util

import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.remote.metadata.client.SdkClient
import org.opensearch.remote.metadata.client.impl.LocalClusterIndicesClient
import org.opensearch.remote.metadata.client.impl.SdkClientFactory
import java.util.concurrent.Executor

/**
 * Holds the [SdkClient] that reads and writes alerting's system indices as the plugin subject.
 *
 * A holder type keeps one [SdkClient] binding in the injector, which stays the client that runs as the caller.
 */
class PluginSdkClient(
    /** The client for alerting's system indices. */
    val sdkClient: SdkClient
) {
    companion object {
        /**
         * Builds a second [SdkClient] over [pluginClient] on the local cluster. With a remote metadata store it reuses
         * [nodeSdkClient], because the node's thread context does not reach that store.
         *
         * @param nodeSdkClient the client that runs as the caller
         * @param pluginClient the client that runs as the plugin subject
         * @param xContentRegistry the registry that parses responses
         * @param metadataSettings the settings that [nodeSdkClient] was built with
         * @param executor the default executor of the new client
         */
        fun create(
            nodeSdkClient: SdkClient,
            pluginClient: AlertingPluginClient,
            xContentRegistry: NamedXContentRegistry,
            metadataSettings: Map<String, String?>,
            executor: Executor
        ): PluginSdkClient =
            if (nodeSdkClient.delegate is LocalClusterIndicesClient) {
                PluginSdkClient(SdkClientFactory.createSdkClient(pluginClient, xContentRegistry, metadataSettings, executor))
            } else {
                PluginSdkClient(nodeSdkClient)
            }
    }
}
