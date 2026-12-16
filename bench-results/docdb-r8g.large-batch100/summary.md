| Setup | Insert docs/s | Insert scaling | Insert p50 / p99 ms | Find ops/s | Find scaling | Find p50 / p99 ms | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| direct, 1 cluster | 34,701 | 0.99x | 356.5 / 754.3 | 12,254 | 0.97x | 7.39 / 57.28 | 0 |
| shardshim, 1 cluster(s) | 35,017 | 1.00x | 349.9 / 707.9 | 12,623 | 1.00x | 7.66 / 38.88 | 0 |
| shardshim, 2 cluster(s) | 62,715 | 1.79x | 190.5 / 443.3 | 23,392 | 1.85x | 2.18 / 32.71 | 0 |
| shardshim, 3 cluster(s) | 84,468 | 2.41x | 140.8 / 319.6 | 31,598 | 2.50x | 0.86 / 30.98 | 0 |
| shardshim, 4 cluster(s) | 104,630 | 2.99x | 115.6 / 237.5 | 36,713 | 2.91x | 0.73 / 31.52 | 0 |
| shardshim, 5 cluster(s) | 110,133 | 3.15x | 108.8 / 235.2 | 43,054 | 3.41x | 0.69 / 29.59 | 0 |
