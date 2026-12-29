/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.util

import org.opensearch.action.search.SearchRequest
import org.opensearch.action.search.SearchResponse
import org.opensearch.action.support.ContextPreservingActionListener
import org.opensearch.core.action.ActionListener
import org.opensearch.transport.client.Client

/**
 * Searches the config index in a stashed context, so that the search sees every document and not only those that the
 * caller can see.
 *
 * The monitor count for `plugins.alerting.monitor.max_monitors` and the delegate lookup of a workflow need every
 * document. They use this search until the security plugin can search all documents of a plugin's own system index.
 * [listener] runs with the caller's context.
 */
fun Client.searchAllScheduledJobs(request: SearchRequest, listener: ActionListener<SearchResponse>) {
    val threadContext = threadPool().threadContext
    val callerListener = ContextPreservingActionListener.wrapPreservingContext(listener, threadContext)
    threadContext.stashContext().use { search(request, callerListener) }
}
