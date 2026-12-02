/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting

import org.opensearch.alerting.cleanup.AlertCleanupService
import org.opensearch.common.settings.Settings
import org.opensearch.test.OpenSearchTestCase

class AlertingPluginTests : OpenSearchTestCase() {

    fun `test the cleanup task index is registered as a system index`() {
        // Task documents name the indices a drain reads and writes, so a user who could edit them could redirect a drain
        // or cancel a pending cleanup. Registering the index gives it the same protection as the alert and config indices.
        val patterns = AlertingPlugin().getSystemIndexDescriptors(Settings.EMPTY).map { it.indexPattern }

        assertTrue(patterns.toString(), patterns.contains(AlertCleanupService.CLEANUP_TASK_INDEX))
    }
}
