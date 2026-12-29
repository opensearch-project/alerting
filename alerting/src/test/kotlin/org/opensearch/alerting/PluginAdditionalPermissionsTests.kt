/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting

import org.opensearch.common.xcontent.XContentType
import org.opensearch.core.xcontent.DeprecationHandler
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.test.OpenSearchTestCase

/** The security plugin reads the permissions of the alerting plugin subject from this file on the plugin's class path. */
class PluginAdditionalPermissionsTests : OpenSearchTestCase() {

    fun `test the plugin subject declares the cluster permissions its calls need and no index permissions`() {
        val resource = AlertingPlugin::class.java.classLoader.getResourceAsStream("plugin-additional-permissions.yml")
        assertNotNull("plugin-additional-permissions.yml is not on the class path", resource)
        val permissions = resource!!.use {
            XContentType.YAML.xContent()
                .createParser(NamedXContentRegistry.EMPTY, DeprecationHandler.THROW_UNSUPPORTED_OPERATION, it)
                .map()
        }

        assertEquals(
            listOf(
                "cluster:monitor/health",
                "indices:data/read/mget",
                "indices:data/read/msearch",
                "indices:data/read/scroll",
                "indices:data/read/scroll/clear"
            ),
            permissions["cluster_permissions"]
        )
        assertEquals(emptyList<Any>(), permissions["index_permissions"])
    }
}
