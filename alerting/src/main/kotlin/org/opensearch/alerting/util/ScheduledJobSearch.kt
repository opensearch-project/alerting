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
 * document. The email account and email group searches use it too: their documents have no sharing information, so
 * with resource sharing on a plugin subject search would return none of them to a user who is not an admin. These
 * searches move to the security plugin's search of all documents of a plugin's own system index
 * (`PluginSystemIndexSearch.searchAllDocuments`) when it is available. [listener] runs with the caller's context.
 */
fun Client.searchAllScheduledJobs(request: SearchRequest, listener: ActionListener<SearchResponse>) {
    val threadContext = threadPool().threadContext
    val callerListener = ContextPreservingActionListener.wrapPreservingContext(listener, threadContext)
    threadContext.stashContext().use { search(request, callerListener) }
}
