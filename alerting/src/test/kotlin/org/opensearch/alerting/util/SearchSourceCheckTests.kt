/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.util

import org.opensearch.common.settings.Settings
import org.opensearch.common.xcontent.LoggingDeprecationHandler
import org.opensearch.common.xcontent.XContentType
import org.opensearch.core.ParseField
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.index.query.QueryBuilders
import org.opensearch.indices.TermsLookup
import org.opensearch.search.SearchModule
import org.opensearch.search.builder.SearchSourceBuilder
import org.opensearch.test.OpenSearchTestCase
import java.util.TreeSet

class SearchSourceCheckTests : OpenSearchTestCase() {

    private val registry = NamedXContentRegistry(SearchModule(Settings.EMPTY, emptyList()).namedXContents)

    private fun parse(json: String): SearchSourceBuilder =
        XContentType.JSON.xContent().createParser(registry, LoggingDeprecationHandler.INSTANCE, json).use {
            SearchSourceBuilder.fromXContent(it)
        }

    private fun assertAccepted(json: String) = assertNull(json, SearchSourceCheck.refusedPart(parse(json)))

    private fun assertRefused(expected: String, json: String) = assertEquals(json, expected, SearchSourceCheck.refusedPart(parse(json)))

    fun `test an absent or empty source is accepted`() {
        assertNull(SearchSourceCheck.refusedPart(null))
        assertNull(SearchSourceCheck.refusedPart(SearchSourceBuilder()))
    }

    fun `test the comment search of the dashboards plugin is accepted`() {
        assertAccepted("""{"query":{"match":{"entity_id":"alert-1"}}}""")
    }

    fun `test the monitor searches of the dashboards plugin are accepted`() {
        // Monitors by id on the alerting dashboard.
        assertAccepted("""{"query":{"ids":{"values":["m1","m2"]}},"size":2}""")
        // Destinations that a monitor uses, before a destination delete.
        assertAccepted(
            """{"size":0,"query":{"nested":{"path":"monitor.triggers.actions","query":{"bool":{"filter":
            {"term":{"monitor.triggers.actions.destination_id":"d1"}}}}}}}"""
        )
        // The monitor list, with a name search.
        assertAccepted(
            """{"seq_no_primary_term":true,"version":true,"size":1000,"from":0,
            "sort":[{"monitor.name.keyword":"desc"}],
            "query":{"bool":{"should":[{"term":{"monitor.enabled":true}},{"term":{"workflow.enabled":true}}],
            "minimum_should_match":1,"must":[{"bool":{"should":[
            {"bool":{"must":[{"wildcard":{"monitor.name.keyword":{"value":"*prod*","case_insensitive":true}}}]}},
            {"match_phrase_prefix":{"monitor.name":"prod"}}],"minimum_should_match":1}},
            {"terms":{"_id":["m1"]}}]}},
            "aggregations":{"associated_composite_monitors":{"nested":{"path":"workflow.inputs.composite_input.sequence.delegates"},
            "aggs":{"monitor_ids":{"terms":{"field":"workflow.inputs.composite_input.sequence.delegates.monitor_id"}}}}}}"""
        )
        // Alert counts per monitor in the monitor list.
        assertAccepted(
            """{"size":0,"query":{"terms":{"monitor_id":["m1"]}},"aggregations":{"uniq_monitor_ids":{"terms":
            {"field":"monitor_id","order":{"_count":"desc"},"size":20},"aggregations":{
            "active":{"filter":{"term":{"state":"ACTIVE"}}},
            "ignored":{"filter":{"bool":{"filter":{"term":{"state":"COMPLETED"}},"must_not":{"exists":{"field":"acknowledged_time"}}}}},
            "last_notification_time":{"max":{"field":"last_notification_time"}},
            "latest_alert":{"top_hits":{"size":1,"sort":[{"start_time":{"order":"desc"}}],
            "_source":{"includes":["last_notification_time","trigger_name"]}}}}}}}"""
        )
        // Alert counts on the monitor details page.
        assertAccepted(
            """{"size":0,"query":{"bool":{"must":{"term":{"monitor_id":"m1"}}}},"aggs":{
            "active_count":{"terms":{"field":"state"}},
            "24_hour_count":{"date_range":{"field":"start_time","ranges":[{"from":"now-24h/h"}]}}}}"""
        )
        // Alerts over time on the monitor details page.
        assertAccepted(
            """{"query":{"bool":{"filter":[{"term":{"monitor_id":"m1"}},{"bool":{"should":[
            {"range":{"start_time":{"gte":1,"lte":2}}},{"bool":{"must_not":{"exists":{"field":"monitor.schedule.period"}}}}],
            "minimum_should_match":1}}]}},
            "aggs":{"alerts_over_time":{"date_histogram":{"fixed_interval":"1m","extended_bounds":{"min":1,"max":2},
            "script":{"lang":"painless","source":"return doc.start_time.value.millis;"}}},
            "max_alerts":{"max_bucket":{"buckets_path":"alerts_over_time._count"}}}}"""
        )
    }

    fun `test the email searches of the dashboards plugin are accepted`() {
        assertAccepted(
            """{"from":0,"size":20,"sort":{"email_account.name.keyword":"desc"},"query":{"bool":{"must":
            {"query_string":{"default_field":"email_account.name","default_operator":"AND","query":"*ops*"}}}}}"""
        )
    }

    fun `test the threat intel monitor search of the security analytics dashboards plugin is accepted`() {
        assertAccepted("""{"query":{"match_all":{}}}""")
    }

    fun `test queries that read other documents are refused`() {
        assertRefused("a terms query with a lookup", """{"query":{"terms":{"f":{"index":"other","id":"1","path":"p"}}}}""")
        assertRefused(
            "a terms query with a lookup",
            """{"query":{"nested":{"path":"n","query":{"bool":{"filter":{"terms":{"f":{"index":"other","id":"1","path":"p"}}}}}}}}"""
        )
        assertRefused("query [more_like_this]", """{"query":{"more_like_this":{"like":[{"_index":"other","_id":"1"}]}}}""")
        assertRefused("query [wrapper]", """{"query":{"wrapper":{"query":"eyJtYXRjaF9hbGwiOnt9fQ=="}}}""")
        assertRefused(
            "query [geo_shape]",
            """{"query":{"geo_shape":{"loc":{"indexed_shape":{"index":"other","id":"1","path":"shape"}}}}}"""
        )
        assertRefused("query [script]", """{"query":{"script":{"script":{"source":"true"}}}}""")
        assertRefused("a nested query with inner hits", """{"query":{"nested":{"path":"n","query":{"match_all":{}},"inner_hits":{}}}}""")
    }

    fun `test a lookup inside an aggregation or a built source is refused`() {
        assertRefused(
            "a terms query with a lookup",
            """{"aggs":{"a":{"filter":{"terms":{"f":{"index":"other","id":"1","path":"p"}}}}}}"""
        )
        assertRefused(
            "a terms query with a lookup",
            """{"aggs":{"a":{"terms":{"field":"f"},"aggs":{"b":{"filter":{"terms":{"f":{"index":"o","id":"1","path":"p"}}}}}}}}"""
        )
        val built = SearchSourceBuilder().query(
            QueryBuilders.boolQuery().must(QueryBuilders.termsLookupQuery("f", TermsLookup("other", "1", "p")))
        )
        assertEquals("a terms query with a lookup", SearchSourceCheck.refusedPart(built))
    }

    fun `test source fields outside the allowlist are refused`() {
        assertRefused("source field [post_filter]", """{"post_filter":{"match_all":{}}}""")
        assertRefused("source field [search_pipeline]", """{"search_pipeline":{"request_processors":[]}}""")
        assertRefused("source field [collapse]", """{"collapse":{"field":"f"}}""")
        assertRefused("source field [highlight]", """{"highlight":{"fields":{"f":{}}}}""")
        assertRefused("source field [script_fields]", """{"script_fields":{"s":{"script":{"source":"1"}}}}""")
        assertRefused("source field [suggest]", """{"suggest":{"s":{"text":"t","term":{"field":"f"}}}}""")
    }

    fun `test aggregations and sorts outside the allowlist are refused`() {
        assertRefused("aggregation [filters]", """{"aggs":{"a":{"filters":{"filters":{"x":{"match_all":{}}}}}}}""")
        assertRefused("aggregation [significant_terms]", """{"aggs":{"a":{"significant_terms":{"field":"f"}}}}""")
        assertRefused(
            "pipeline aggregation [bucket_script]",
            """{"aggs":{"a":{"terms":{"field":"f"}},"b":{"bucket_script":{"buckets_path":{"x":"a._count"},"script":"x"}}}}"""
        )
        assertRefused(
            "top_hits aggregation with highlight or script fields",
            """{"aggs":{"a":{"top_hits":{"script_fields":{"s":{"script":{"source":"1"}}}}}}}"""
        )
        assertRefused("sort [_script]", """{"sort":{"_script":{"type":"number","script":{"source":"1"}}}}""")
        assertRefused(
            "sort [field_sort]",
            """{"sort":[{"f":{"order":"asc","nested":{"path":"n","filter":{"match_all":{}}}}}]}"""
        )
    }

    fun `test the refusal is a bad request that names the part`() {
        val error = SearchSourceCheck.refusal(parse("""{"query":{"wrapper":{"query":"eyJtYXRjaF9hbGwiOnt9fQ=="}}}"""))
        assertNotNull(error)
        assertEquals(RestStatus.BAD_REQUEST, error!!.status())
        assertTrue(error.message, error.message!!.contains("query [wrapper]"))
        assertNull(SearchSourceCheck.refusal(parse("""{"query":{"match_all":{}}}""")))
    }

    /**
     * Pins the keys that the search source declares. The check reads the serialized source, so an option added by a
     * core upgrade fails here and is reviewed for whether `toXContent` writes it.
     */
    fun `test the source keys are the reviewed ones`() {
        val keys = TreeSet<String>()
        for (field in SearchSourceBuilder::class.java.fields) {
            if (java.lang.reflect.Modifier.isStatic(field.modifiers) && field.type == ParseField::class.java) {
                keys.add((field.get(null) as ParseField).preferredName)
            }
        }
        assertEquals(
            TreeSet(
                listOf(
                    "_source", "aggregations", "aggs", "collapse", "derived", "docvalue_fields", "explain", "ext",
                    "fields", "from", "highlight", "ignore_failure", "include_named_queries_score", "indices_boost",
                    "min_score", "pit", "post_filter", "profile", "query", "rescore", "script", "script_fields",
                    "search_after", "search_pipeline", "seq_no_primary_term", "size", "slice", "sort", "stats",
                    "stored_fields", "suggest", "terminate_after", "timeout", "track_scores", "track_total_hits",
                    "verbose_pipeline", "version"
                )
            ),
            keys
        )
    }
}
