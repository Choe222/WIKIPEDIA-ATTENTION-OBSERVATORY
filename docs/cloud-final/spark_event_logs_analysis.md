### Spark Event Log Analysis (AR03 Multi-Node + O01 Shuffle/Straggler/Spill)

- **Applications analyzed**: 41
- **Distinct executor hosts observed**: vpc-node-ctrl, vpc-node-w1, vpc-node-w2, vpc-node-w3
- **Max distinct hosts in a single app**: 4

| App Name | App ID | Executors | Distinct Hosts | Input (MiB) | Shuffle W (MiB) | Shuffle W Ratio | Max Straggler Ratio | Disk Spill (MiB) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| wiki-obs-silver-pageviews | `app-20261213033604-0001` | 5 | 4 | 18857.42 | 19276.13 | 1.0222 | 17.22 | 7399.35 |
| wiki-obs-silver-pageviews | `app-20261213034729-0002` | 4 | 4 | 23798.61 | 18692.01 | 0.7854 | 18.98 | 15402.08 |
| wiki-obs-silver-pageviews | `app-20261213035623-0003` | 4 | 4 | 23671.95 | 18520.66 | 0.7824 | 16.62 | 15422.58 |
| wiki-obs-silver-pageviews | `app-20261213040515-0004` | 4 | 4 | 24289.65 | 19104.66 | 0.7865 | 16.20 | 15951.85 |
| wiki-obs-silver-pageviews | `app-20261213041430-0005` | 4 | 4 | 23888.27 | 18591.72 | 0.7783 | 19.98 | 14861.06 |
| wiki-obs-silver-pageviews | `app-20261213042356-0006` | 4 | 4 | 15275.64 | 11941.68 | 0.7817 | 16.82 | 4254.52 |
| wiki-obs-gold-attention | `app-20261213043041-0007` | 4 | 4 | 46262.67 | 54885.33 | 1.1864 | 56.81 | 20433.23 |
| wiki-obs-gold-attention | `app-20261213044323-0008` | 4 | 4 | 61543.06 | 65821.86 | 1.0695 | 105.22 | 27743.59 |
| wiki-obs-gold-attention | `app-20261213045809-0009` | 4 | 4 | 67404.79 | 70329.79 | 1.0434 | 81.08 | 28678.16 |
| wiki-obs-gold-attention | `app-20261213051359-0010` | 4 | 4 | 68389.69 | 71311.66 | 1.0427 | 78.33 | 31324.94 |
| wiki-obs-gold-attention | `app-20261213053021-0011` | 4 | 4 | 68417.74 | 71313.16 | 1.0423 | 79.28 | 28700.68 |
| wiki-obs-gold-attention | `app-20261213054628-0012` | 4 | 4 | 68824.53 | 71889.86 | 1.0445 | 97.63 | 29427.94 |
| wiki-obs-gold-attention | `app-20261213060253-0013` | 4 | 4 | 1040.59 | 0.17 | 0.0002 | 8.00 | 0.00 |
| wiki-obs-verify-boundary | `app-20261213060501-0014` | 4 | 4 | 10175.96 | 38229.23 | 3.7568 | 5.46 | 16049.71 |
| wiki-obs-silver-pageviews | `app-20261213062758-0015` | 1 | 1 | 870.53 | 690.96 | 0.7937 | 2.99 | 0.00 |
| wiki-obs-silver-pageviews | `app-20261213062950-0016` | 1 | 1 | 986.68 | 1160.43 | 1.1761 | 2.20 | 0.00 |
| wiki-obs-silver-pageviews | `app-20261213063215-0017` | 1 | 1 | 1004.41 | 1139.25 | 1.1343 | 2.59 | 0.00 |
| wiki-obs-silver-pageviews | `app-20261213063432-0018` | 2 | 2 | 1004.43 | 1139.31 | 1.1343 | 1.89 | 0.00 |
| wiki-obs-silver-pageviews | `app-20261213063629-0019` | 2 | 2 | 1004.57 | 1139.31 | 1.1341 | 2.31 | 0.00 |
| wiki-obs-silver-pageviews | `app-20261213063821-0020` | 2 | 2 | 1004.58 | 1139.32 | 1.1341 | 2.13 | 0.00 |
| wiki-obs-silver-pageviews | `app-20261213064017-0021` | 4 | 4 | 1004.44 | 1140.43 | 1.1354 | 1.89 | 0.00 |
| wiki-obs-silver-pageviews | `app-20261213064204-0022` | 4 | 4 | 1004.53 | 1139.34 | 1.1342 | 3.47 | 0.00 |
| wiki-obs-silver-pageviews | `app-20261213064346-0023` | 4 | 4 | 1004.45 | 1139.31 | 1.1343 | 1.84 | 0.00 |
| wiki-obs-silver-pageviews | `app-20261213064531-0024` | 4 | 4 | 675.01 | 554.63 | 0.8217 | 5.00 | 0.00 |
| wiki-obs-silver-pageviews | `app-20261213064654-0025` | 4 | 4 | 2926.18 | 2618.14 | 0.8947 | 2.98 | 0.00 |
| wiki-obs-silver-pageviews | `app-20261213064917-0026` | 4 | 4 | 9173.57 | 8404.75 | 0.9162 | 14.43 | 2774.84 |
| wiki-obs-iceberg-maintenance | `app-20261213065344-0027` | 4 | 4 | 0.26 | 0.00 | 0.0039 | 1.37 | 0.00 |
| wiki-obs-silver-pageviews | `app-20261213065413-0028` | 4 | 4 | 8788.87 | 6936.37 | 0.7892 | 14.93 | 2774.86 |
| wiki-obs-silver-pageviews | `app-20261213065811-0029` | 4 | 4 | 8788.55 | 6936.37 | 0.7893 | 13.46 | 2774.86 |
| wiki-obs-bench-storage-layout | `app-20261213070211-0030` | 4 | 4 | 5903.34 | 100.26 | 0.0170 | 4.30 | 0.00 |
| wiki-obs-bench-compute-optimization | `app-20261213070352-0031` | 4 | 4 | 27923.76 | 40150.09 | 1.4378 | 1558.22 | 0.00 |
| wiki-obs-stream-pageviews | `app-20261213073839-0032` | 3 | 3 | 4881.48 | 522.48 | 0.1070 | 176.32 | 0.00 |
| wiki-obs-verify-parity | `app-20261213075153-0033` | 3 | 3 | 402.07 | 98.53 | 0.2451 | 1.24 | 0.00 |
| wiki-obs-stream-pageviews | `app-20261213075228-0034` | 3 | 3 | 1304.26 | 107.72 | 0.0826 | 29.73 | 0.00 |
| wiki-obs-stream-pageviews | `app-20261213081239-0035` | 4 | 3 | 33.35 | 2.94 | 0.0882 | 16.05 | 0.00 |
| wiki-obs-verify-streaming-recovery | `app-20261213081552-0036` | 3 | 3 | 0.71 | 0.81 | 1.1424 | 1.00 | 0.00 |
| wiki-obs-stream-pageviews | `app-20261213081632-0037` | 3 | 3 | 0.00 | 0.00 | 0.0000 | 0.00 | 0.00 |
| wiki-obs-stream-pageviews | `app-20261213081753-0038` | 3 | 3 | 33.52 | 2.84 | 0.0846 | 17.08 | 0.00 |
| wiki-obs-verify-streaming-recovery | `app-20261213082056-0039` | 3 | 3 | 0.66 | 0.79 | 1.1846 | 1.00 | 0.00 |
| wiki-obs-stream-pageviews | `app-20261213082142-0040` | 3 | 3 | 0.00 | 0.00 | 3.5000 | 1.73 | 0.00 |
| wiki-obs-stream-pageviews | `app-20261213082650-0041` | 3 | 3 | 0.00 | 0.00 | 3.5000 | 1.47 | 0.00 |
