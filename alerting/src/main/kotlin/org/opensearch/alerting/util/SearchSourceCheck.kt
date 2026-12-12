/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.alerting.util

import org.opensearch.OpenSearchStatusException
import org.opensearch.common.xcontent.XContentFactory
import org.opensearch.common.xcontent.XContentHelper
import org.opensearch.core.common.bytes.BytesReference
import org.opensearch.core.rest.RestStatus
import org.opensearch.core.xcontent.MediaTypeRegistry
import org.opensearch.core.xcontent.ToXContent
import org.opensearch.index.query.BoolQueryBuilder
import org.opensearch.index.query.ConstantScoreQueryBuilder
import org.opensearch.index.query.DisMaxQueryBuilder
import org.opensearch.index.query.ExistsQueryBuilder
import org.opensearch.index.query.IdsQueryBuilder
import org.opensearch.index.query.MatchAllQueryBuilder
import org.opensearch.index.query.MatchNoneQueryBuilder
import org.opensearch.index.query.MatchPhrasePrefixQueryBuilder
import org.opensearch.index.query.MatchPhraseQueryBuilder
import org.opensearch.index.query.MatchQueryBuilder
import org.opensearch.index.query.MultiMatchQueryBuilder
import org.opensearch.index.query.NestedQueryBuilder
import org.opensearch.index.query.PrefixQueryBuilder
import org.opensearch.index.query.QueryBuilder
import org.opensearch.index.query.QueryStringQueryBuilder
import org.opensearch.index.query.RangeQueryBuilder
import org.opensearch.index.query.RegexpQueryBuilder
import org.opensearch.index.query.SimpleQueryStringBuilder
import org.opensearch.index.query.TermQueryBuilder
import org.opensearch.index.query.TermsQueryBuilder
import org.opensearch.index.query.WildcardQueryBuilder
import org.opensearch.search.aggregations.AggregationBuilder
import org.opensearch.search.aggregations.AggregatorFactories
import org.opensearch.search.aggregations.PipelineAggregationBuilder
import org.opensearch.search.aggregations.bucket.filter.FilterAggregationBuilder
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregationBuilder
import org.opensearch.search.aggregations.bucket.histogram.HistogramAggregationBuilder
import org.opensearch.search.aggregations.bucket.nested.NestedAggregationBuilder
import org.opensearch.search.aggregations.bucket.nested.ReverseNestedAggregationBuilder
import org.opensearch.search.aggregations.bucket.range.DateRangeAggregationBuilder
import org.opensearch.search.aggregations.bucket.range.RangeAggregationBuilder
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder
import org.opensearch.search.aggregations.metrics.AvgAggregationBuilder
import org.opensearch.search.aggregations.metrics.CardinalityAggregationBuilder
import org.opensearch.search.aggregations.metrics.MaxAggregationBuilder
import org.opensearch.search.aggregations.metrics.MinAggregationBuilder
import org.opensearch.search.aggregations.metrics.SumAggregationBuilder
import org.opensearch.search.aggregations.metrics.TopHitsAggregationBuilder
import org.opensearch.search.aggregations.metrics.ValueCountAggregationBuilder
import org.opensearch.search.aggregations.pipeline.AvgBucketPipelineAggregationBuilder
import org.opensearch.search.aggregations.pipeline.MaxBucketPipelineAggregationBuilder
import org.opensearch.search.aggregations.pipeline.MinBucketPipelineAggregationBuilder
import org.opensearch.search.aggregations.pipeline.SumBucketPipelineAggregationBuilder
import org.opensearch.search.builder.SearchSourceBuilder
import org.opensearch.search.sort.FieldSortBuilder
import org.opensearch.search.sort.ScoreSortBuilder
import org.opensearch.search.sort.SortBuilder
import java.util.TreeSet

/**
 * Accepts only the parts of a search source that the alerting search APIs need, and names the first part it refuses.
 *
 * These APIs search the plugin's own system indices with the plugin's permissions. A caller-supplied query that
 * reads other documents while it is rewritten (a terms lookup, a `more_like_this` with documents, a stored shape,
 * a `wrapper`, a `template`, a search pipeline) would run with those permissions, so only reviewed parts are
 * accepted. Types are matched by exact class, so a subclass from another plugin is not accepted.
 */
object SearchSourceCheck {

    /** Top-level source fields that the search APIs accept, as the source writes them. */
    val ACCEPTED_FIELDS: Set<String> = setOf(
        "query", "from", "size", "sort", "_source", "track_total_hits", "timeout",
        "seq_no_primary_term", "version", "aggregations"
    )

    private val LEAF_QUERIES: Set<Class<out QueryBuilder>> = setOf(
        MatchAllQueryBuilder::class.java,
        MatchNoneQueryBuilder::class.java,
        MatchQueryBuilder::class.java,
        MatchPhraseQueryBuilder::class.java,
        MatchPhrasePrefixQueryBuilder::class.java,
        MultiMatchQueryBuilder::class.java,
        TermQueryBuilder::class.java,
        RangeQueryBuilder::class.java,
        ExistsQueryBuilder::class.java,
        IdsQueryBuilder::class.java,
        PrefixQueryBuilder::class.java,
        WildcardQueryBuilder::class.java,
        RegexpQueryBuilder::class.java,
        QueryStringQueryBuilder::class.java,
        SimpleQueryStringBuilder::class.java
    )

    /** Aggregations whose own settings cannot hold a query. Their sub-aggregations are checked. */
    private val PLAIN_AGGREGATIONS: Set<Class<out AggregationBuilder>> = setOf(
        TermsAggregationBuilder::class.java,
        DateHistogramAggregationBuilder::class.java,
        HistogramAggregationBuilder::class.java,
        DateRangeAggregationBuilder::class.java,
        RangeAggregationBuilder::class.java,
        NestedAggregationBuilder::class.java,
        ReverseNestedAggregationBuilder::class.java,
        MaxAggregationBuilder::class.java,
        MinAggregationBuilder::class.java,
        AvgAggregationBuilder::class.java,
        SumAggregationBuilder::class.java,
        ValueCountAggregationBuilder::class.java,
        CardinalityAggregationBuilder::class.java
    )

    /** Pipeline aggregations that read only the buckets of other aggregations. */
    private val PIPELINE_AGGREGATIONS: Set<Class<out PipelineAggregationBuilder>> = setOf(
        MaxBucketPipelineAggregationBuilder::class.java,
        MinBucketPipelineAggregationBuilder::class.java,
        AvgBucketPipelineAggregationBuilder::class.java,
        SumBucketPipelineAggregationBuilder::class.java
    )

    /**
     * Builds the error for a source that holds a part outside the allowlist.
     *
     * @param source the caller's search source; null is accepted
     * @return a 400 error that names the refused part, or null when the whole source is accepted
     */
    fun refusal(source: SearchSourceBuilder?): OpenSearchStatusException? = refusedPart(source)?.let {
        OpenSearchStatusException(
            "The search request has $it, which this API does not accept. Accepted source fields: " +
                TreeSet(ACCEPTED_FIELDS).joinToString(", "),
            RestStatus.BAD_REQUEST
        )
    }

    /**
     * Checks a search source against the allowlist.
     *
     * @param source the caller's search source; null is accepted
     * @return the first refused part, or null when the whole source is accepted
     */
    fun refusedPart(source: SearchSourceBuilder?): String? {
        if (source == null) return null
        return refusedField(source)
            ?: source.sorts()?.firstNotNullOfOrNull { refusedSort(it) }
            ?: source.query()?.let { refusedQuery(it) }
            ?: source.aggregations()?.let { refusedAggregations(it) }
    }

    /**
     * Names the first top-level field outside the allowlist. The source is read back from its own XContent, which
     * writes every part that is set, so a field added to the source later is refused until it is reviewed here.
     */
    private fun refusedField(source: SearchSourceBuilder): String? {
        val fields = try {
            XContentFactory.jsonBuilder().use { builder ->
                source.toXContent(builder, ToXContent.EMPTY_PARAMS)
                XContentHelper.convertToMap(BytesReference.bytes(builder), false, MediaTypeRegistry.JSON).v2()
            }
        } catch (e: Exception) {
            return "a source that cannot be read back"
        }
        return TreeSet(fields.keys).firstOrNull { it !in ACCEPTED_FIELDS }?.let { "source field [$it]" }
    }

    private fun refusedSort(sort: SortBuilder<*>): String? {
        if (sort.javaClass == ScoreSortBuilder::class.java) return null
        if (sort.javaClass == FieldSortBuilder::class.java) {
            val fieldSort = sort as FieldSortBuilder
            // A nested sort carries its own filter query.
            @Suppress("DEPRECATION")
            val nested = fieldSort.nestedSort != null || fieldSort.nestedFilter != null || fieldSort.nestedPath != null
            if (!nested) return null
        }
        return "sort [${sort.writeableName}]"
    }

    private fun refusedQuery(query: QueryBuilder): String? {
        val type = query.javaClass
        return when {
            type in LEAF_QUERIES -> null
            type == TermsQueryBuilder::class.java ->
                if ((query as TermsQueryBuilder).termsLookup() == null) null else "a terms query with a lookup"
            type == BoolQueryBuilder::class.java -> {
                val bool = query as BoolQueryBuilder
                (bool.must() + bool.should() + bool.mustNot() + bool.filter()).firstNotNullOfOrNull { refusedQuery(it) }
            }
            type == ConstantScoreQueryBuilder::class.java -> refusedQuery((query as ConstantScoreQueryBuilder).innerQuery())
            type == DisMaxQueryBuilder::class.java -> (query as DisMaxQueryBuilder).innerQueries().firstNotNullOfOrNull { refusedQuery(it) }
            type == NestedQueryBuilder::class.java -> {
                val nested = query as NestedQueryBuilder
                if (nested.innerHit() != null) "a nested query with inner hits" else refusedQuery(nested.query())
            }
            else -> "query [${query.name}]"
        }
    }

    private fun refusedAggregations(factories: AggregatorFactories.Builder): String? {
        return factories.pipelineAggregatorFactories.firstNotNullOfOrNull { refusedPipeline(it) }
            ?: factories.aggregatorFactories.firstNotNullOfOrNull { refusedAggregation(it) }
    }

    private fun refusedAggregation(aggregation: AggregationBuilder): String? {
        val type = aggregation.javaClass
        val own = when {
            type in PLAIN_AGGREGATIONS -> null
            type == FilterAggregationBuilder::class.java -> refusedQuery((aggregation as FilterAggregationBuilder).filter)
            type == TopHitsAggregationBuilder::class.java -> {
                val topHits = aggregation as TopHitsAggregationBuilder
                topHits.sorts()?.firstNotNullOfOrNull { refusedSort(it) }
                    ?: if (topHits.highlighter() != null || !topHits.scriptFields().isNullOrEmpty()) {
                        "top_hits aggregation with highlight or script fields"
                    } else {
                        null
                    }
            }
            else -> "aggregation [${aggregation.type}]"
        }
        return own
            ?: aggregation.pipelineAggregations.firstNotNullOfOrNull { refusedPipeline(it) }
            ?: aggregation.subAggregations.firstNotNullOfOrNull { refusedAggregation(it) }
    }

    private fun refusedPipeline(pipeline: PipelineAggregationBuilder): String? =
        if (pipeline.javaClass in PIPELINE_AGGREGATIONS) null else "pipeline aggregation [${pipeline.writeableName}]"
}
