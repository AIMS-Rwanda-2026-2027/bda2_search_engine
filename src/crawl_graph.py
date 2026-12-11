"""Distributed PageRank update for the domain graph."""

from pyspark.sql import functions as F


def rank_step(current, edges, vertices, degree, domain_count, damping):
    """One iteration of the domain PageRank update."""
    ranked = (
        current.join(degree, current.domain == degree.src, "left")
        .select("domain", "pagerank", "out_degree")
    )
    dangling = ranked.agg(
        F.coalesce(F.sum(F.when(F.col("out_degree").isNull(), F.col("pagerank"))), F.lit(0.0))
        .alias("dangling_mass")
    )
    inbound = (
        edges.join(ranked, edges.src == ranked.domain)
        .groupBy(F.col("dst").alias("domain"))
        .agg(F.sum(F.col("pagerank") / F.col("out_degree")).alias("received"))
    )
    return (
        vertices.join(inbound, "domain", "left").crossJoin(F.broadcast(dangling))
        .select(
            "domain",
            ((1 - damping) / domain_count + damping * (
                F.coalesce("received", F.lit(0.0)) + F.col("dangling_mass") / domain_count
            )).alias("pagerank"),
        )
    )
