/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.util

import org.opensearch.commons.client.PluginClient
import org.opensearch.transport.client.Client

/**
 * Runs transport actions as the alerting plugin subject, for work on alerting's own system indices.
 *
 * A request made for a user runs as that user on the node client instead.
 */
class AlertingPluginClient(delegate: Client) : PluginClient(delegate)
