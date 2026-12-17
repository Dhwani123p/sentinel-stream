from prometheus_client import Counter, Histogram

_LAT = (1, 2, 5, 10, 20, 40, 60, 80, 100, 150, 200, 300, 500, 1000, 2500)
_FAST = (0.1, 0.25, 0.5, 1, 2, 3, 5, 10, 25, 50)

LATENCY_MS = Histogram("decision_latency_ms", "Ingest to decision produced", buckets=_LAT)
FEATURE_FETCH_MS = Histogram("feature_fetch_ms", "Redis fetch per batch", buckets=_FAST)
MODEL_INFER_MS = Histogram("model_infer_ms", "Feature build + inference per batch",
                           buckets=_FAST)
STALENESS_MS = Histogram("feature_staleness_ms", "Decision time - last feature update",
                         buckets=(10, 50, 100, 250, 500, 1000, 5000, 30000, 300000))
DECISIONS = Counter("decisions_total", "Decisions by action", ["action"])
DLQ = Counter("dlq_total", "Messages routed to the DLQ")
FEATURE_UNAVAILABLE = Counter("feature_unavailable_total",
                              "Transactions scored without online features")
