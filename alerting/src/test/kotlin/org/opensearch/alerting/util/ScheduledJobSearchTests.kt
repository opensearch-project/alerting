/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.util

import org.mockito.Mockito
import org.opensearch.action.search.SearchRequest
import org.opensearch.action.search.SearchResponse
import org.opensearch.core.action.ActionListener
import org.opensearch.test.OpenSearchTestCase
import java.util.concurrent.atomic.AtomicReference

class ScheduledJobSearchTests : OpenSearchTestCase() {

    fun `test searchAllScheduledJobs searches stashed and answers in the caller's context`() {
        val node = RecordingNodeClient()
        node.threadContext.putTransient(RecordingNodeClient.CALLER_KEY, "alice")
        val seenByListener = AtomicReference<Any?>("unset")
        val response = Mockito.mock(SearchResponse::class.java)
        val result = AtomicReference<SearchResponse>()

        node.client.searchAllScheduledJobs(
            SearchRequest(),
            object : ActionListener<SearchResponse> {
                override fun onResponse(response: SearchResponse) {
                    seenByListener.set(node.threadContext.getTransient<Any>(RecordingNodeClient.CALLER_KEY))
                    result.set(response)
                }

                override fun onFailure(e: Exception) = fail("unexpected failure: $e")
            }
        )

        assertNull("the search was not stashed", node.seenCaller.get())
        assertEquals("alice", node.threadContext.getTransient<Any>(RecordingNodeClient.CALLER_KEY))

        // Answer from a stashed context, as the responding thread has its own
        node.threadContext.stashContext().use { node.pending.get().onResponse(response) }

        assertSame(response, result.get())
        assertEquals("alice", seenByListener.get())
    }
}
