/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.util

import org.opensearch.action.index.IndexRequest
import org.opensearch.action.index.IndexResponse
import org.opensearch.alerting.opensearchapi.suspendUntil
import org.opensearch.common.util.concurrent.ThreadContext
import org.opensearch.core.action.ActionListener
import org.opensearch.remote.metadata.client.DeleteDataObjectRequest
import org.opensearch.remote.metadata.client.DeleteDataObjectResponse
import org.opensearch.remote.metadata.client.GetDataObjectRequest
import org.opensearch.remote.metadata.client.GetDataObjectResponse
import org.opensearch.remote.metadata.client.PutDataObjectRequest
import org.opensearch.remote.metadata.client.PutDataObjectResponse
import org.opensearch.remote.metadata.client.SdkClient
import org.opensearch.transport.client.Client

/**
 * Wrappers around [SdkClient] async methods that run the call under a stashed [ThreadContext].
 *
 * Under the resource-sharing framework, alerting writes to internal indices (e.g. `.opendistro-alerting-config`)
 * must run without the caller's transient auth so that [org.opensearch.security.filter.SecurityFilter] doesn't
 * reject them, while the persistent `OPENDISTRO_SECURITY_AUTHENTICATED_USER` header stays readable by
 * [org.opensearch.security.resources.ResourceIndexListener] to record `createdBy`.
 *
 * Stash only while dispatching the async call, then restore on that same thread before awaiting.
 * Restoring on a completion or coroutine-resume thread would leak context between requests.
 */

suspend fun SdkClient.putDataObjectStashed(
    request: PutDataObjectRequest,
    threadContext: ThreadContext,
    callerContext: ThreadContext.StoredContext? = null,
): PutDataObjectResponse {
    val future = threadContext.newStoredContext(false).use {
        callerContext?.restore()
        threadContext.stashContext().use { this.putDataObjectAsync(request) }
    }
    return future.await()
}

suspend fun SdkClient.getDataObjectStashed(
    request: GetDataObjectRequest,
    threadContext: ThreadContext,
): GetDataObjectResponse {
    val future = threadContext.stashContext().use { this.getDataObjectAsync(request) }
    return future.await()
}

suspend fun SdkClient.deleteDataObjectStashed(
    request: DeleteDataObjectRequest,
    threadContext: ThreadContext,
): DeleteDataObjectResponse {
    val future = threadContext.stashContext().use { this.deleteDataObjectAsync(request) }
    return future.await()
}

/**
 * Executes [Client.index] under [stored], the caller's context, which is set only while the request is dispatched.
 *
 * The calling thread gets its own context back before the coroutine suspends, so no thread keeps the caller's
 * context, whichever thread the coroutine resumes on. The stash before dispatch keeps the caller's persistent
 * headers, which the security plugin reads to record the resource's creator. [putDataObjectStashed] with a caller context does
 * the same for an [SdkClient] write.
 */
suspend fun Client.indexWithContext(stored: ThreadContext.StoredContext, request: IndexRequest): IndexResponse {
    val threadContext = threadPool().threadContext
    return suspendUntil { listener ->
        val own = threadContext.newStoredContext(false)
        stored.restore()
        try {
            threadContext.stashContext().use { index(request, listener) }
        } finally {
            own.restore()
        }
    }
}

/**
 * Dispatches a [Client] call through [suspendStashed], so the request runs as the plugin.
 *
 * For work on the plugin's own indices that may be reached from a user's request, such as the alert cleanup, which is
 * recorded by the post-index hook in the indexing request's context and drained from a coroutine whose thread context
 * is arbitrary.
 */
suspend fun <T> Client.suspendUntilStashed(block: Client.(ActionListener<T>) -> Unit): T =
    threadPool().threadContext.suspendStashed { listener -> block(listener) }
