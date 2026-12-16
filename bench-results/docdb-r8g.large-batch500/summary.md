| Setup | Insert docs/s | Insert scaling | Insert p50 / p99 ms | Find ops/s | Find scaling | Find p50 / p99 ms | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| direct, 1 cluster | 37,627 | 1.00x | 1673.9 / 2997.6 | 12,549 | 1.02x | 7.38 / 50.06 | 0 |
| shardshim, 1 cluster(s) | 37,783 | 1.00x | 1672.5 / 2714.8 | 12,250 | 1.00x | 7.63 / 42.21 | 0 |
| shardshim, 2 cluster(s) | 73,070 | 1.93x | 851.3 / 1558.7 | 22,966 | 1.87x | 2.19 / 31.52 | 0 |
| shardshim, 3 cluster(s) | 102,857 | 2.72x | 605.3 / 1081.9 | 28,765 | 2.35x | 0.80 / 36.36 | 0 |
| shardshim, 4 cluster(s) | 133,228 | 3.53x | 468.6 / 842.5 | 34,032 | 2.78x | 0.74 / 33.80 | 0 |
| shardshim, 5 cluster(s) | 160,763 | 4.25x | 386.8 / 724.0 | 40,629 | 3.32x | 0.71 / 30.56 | 0 |
