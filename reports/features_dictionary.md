# Feature Dictionary

| Feature | Description | Formula / Logic | Type | Collection |
|----------|--------------|-----------------|-------|-------------|
| `value_delta` | Difference from baseline mean | `value - baseline_mean` | float | curated.events |
| `z_score` | Normalized deviation from baseline | `(value - baseline_mean) / baseline_std` | float | curated.events |
| `is_outlier` | Flag if |z_score| > 3 | boolean | curated.events |
| `rolling_mean_5` | 5-event rolling mean | Rolling window(5) | float | curated.features |
| `rolling_std_5` | 5-event rolling std | Rolling window(5) | float | curated.features |
| `rolling_min_5` | 5-event rolling minimum | Rolling window(5) | float | curated.features |
| `rolling_max_5` | 5-event rolling maximum | Rolling window(5) | float | curated.features |
| `rate_of_change` | Δ value per event | `value_t - value_(t-1)` | float | curated.features |
| `inter_arrival_seconds` | Time difference between events | Δ timestamp in seconds | float | curated.features |
| `is_high_activity` | 1 if above entity’s P90 | `value > 90th percentile (historical)` | boolean | curated.features |

