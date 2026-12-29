/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.util

import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito
import org.opensearch.action.ActionType
import org.opensearch.action.search.SearchRequest
import org.opensearch.common.CheckedRunnable
import org.opensearch.common.settings.Settings
import org.opensearch.common.util.concurrent.ThreadContext
import org.opensearch.core.action.ActionListener
import org.opensearch.identity.NamedPrincipal
import org.opensearch.identity.PluginSubject
import org.opensearch.threadpool.ThreadPool
import org.opensearch.transport.client.Client
import java.security.Principal
import java.util.concurrent.atomic.AtomicReference
import org.mockito.Mockito.`when` as whenever

/** Marks the thread context while it runs an action, as the security plugin's subject puts its user there. */
class TestPluginSubject(private val threadContext: ThreadContext) : PluginSubject {
    companion object {
        const val SUBJECT_KEY = "test_plugin_subject"
        const val SUBJECT_NAME = "plugin:alerting"
    }

    override fun getPrincipal(): Principal = NamedPrincipal(SUBJECT_NAME)

    override fun <E : Exception> runAs(r: CheckedRunnable<E>) {
        threadContext.stashContext().use {
            threadContext.putTransient(SUBJECT_KEY, SUBJECT_NAME)
            r.run()
        }
    }
}

/** A mock node client whose actions record the thread context that they are sent in. */
class RecordingNodeClient(val threadContext: ThreadContext = ThreadContext(Settings.EMPTY)) {
    val client: Client = Mockito.mock(Client::class.java)

    /** The subject marker that the last action saw, or null when it ran without the subject. */
    val seenSubject = AtomicReference<Any?>("unset")

    /** The value of [CALLER_KEY] that the last action saw. */
    val seenCaller = AtomicReference<Any?>("unset")

    /** The listener of the last action, for the test to answer. */
    val pending = AtomicReference<ActionListener<Any>>()

    companion object {
        const val CALLER_KEY = "caller"
    }

    init {
        val threadPool = Mockito.mock(ThreadPool::class.java)
        whenever(threadPool.threadContext).thenReturn(threadContext)
        whenever(client.threadPool()).thenReturn(threadPool)
        whenever(client.settings()).thenReturn(Settings.EMPTY)
        Mockito.doAnswer {
            record(it.getArgument(2))
            null
        }.`when`(client).execute(any(ActionType::class.java), any(), any())
        Mockito.doAnswer {
            record(it.getArgument(1))
            null
        }.`when`(client).search(any(SearchRequest::class.java), any())
    }

    private fun record(listener: ActionListener<Any>) {
        seenSubject.set(threadContext.getTransient<Any>(TestPluginSubject.SUBJECT_KEY))
        seenCaller.set(threadContext.getTransient<Any>(CALLER_KEY))
        pending.set(listener)
    }

    /** Builds an [AlertingPluginClient] over this client with a [TestPluginSubject]. */
    fun pluginClient(): AlertingPluginClient = AlertingPluginClient(client).also { it.setSubject(TestPluginSubject(threadContext)) }
}
