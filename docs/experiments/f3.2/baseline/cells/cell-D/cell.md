# F3.2 Cell D · trial-level description

| run | rep | seed | kind | qualification | approval | accepted | p50 ms | p95 ms | p99 ms | measure cohort | in window | through drain | distinct bodies |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| f3.2-cluster-ac-D-r0-s3001-20261207T111723Z | 0 | 3001 | accepted_candidate | candidate | missing | False | 197.27 | 329.095 | 365.02 | 15000 | 14999 | 15000 | 750 |
| f3.2-cluster-ac-D-r1-s3002-20261207T102943Z | 1 | 3002 | accepted_candidate | candidate | missing | False | 191.055 | 324.972 | 353.816 | 15000 | 15000 | 15000 | 750 |
| f3.2-cluster-ac-D-r2-s3003-20261207T104053Z | 2 | 3003 | accepted_candidate | candidate | missing | False | 189.833 | 330.64 | 359.623 | 15000 | 14975 | 15000 | 750 |
| f3.2-cluster-ac-D-r3-s3004-20261207T105605Z | 3 | 3004 | accepted_candidate | candidate | missing | False | 196.862 | 329.586 | 360.577 | 15000 | 15000 | 15000 | 750 |
| f3.2-cluster-ac-D-r4-s3005-20261207T110626Z | 4 | 3005 | accepted_candidate | candidate | missing | False | 196.713 | 330.685 | 404.857 | 15000 | 14983 | 15000 | 750 |

## Companion telemetry

| run | checks | gate 5 | api % | worker % | ingress % | edge % | postgres % | redis % | generator % | broker frames | outbox deliveries | edge revalidations | db pool wait/s | db pool wait s/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| f3.2-cluster-ac-D-r0-s3001-20261207T111723Z | pass | pass | 8.39 | 0.69 | 4.06 | 5.82 | 25.95 | 2.82 | 5.49 | 18750.0 | 18750.0 | 18750.0 | 77.362096 | 0.489515 |
| f3.2-cluster-ac-D-r1-s3002-20261207T102943Z | pass | pass | 7.65 | 0.60 | 3.66 | 7.13 | 25.64 | 2.18 | 3.75 | 18750.0 | 18750.0 | 18750.0 | 78.863339 | 0.7529 |
| f3.2-cluster-ac-D-r2-s3003-20261207T104053Z | pass | pass | 8.08 | 0.60 | 3.71 | 6.58 | 26.21 | 2.42 | 4.00 | 18750.0 | 18750.0 | 18750.0 | 78.889825 | 0.68953 |
| f3.2-cluster-ac-D-r3-s3004-20261207T105605Z | pass | pass | 7.66 | 0.57 | 3.61 | 6.05 | 27.50 | 2.15 | 3.82 | 18750.0 | 18750.0 | 18750.0 | 78.076924 | 0.636344 |
| f3.2-cluster-ac-D-r4-s3005-20261207T110626Z | pass | pass | 7.12 | 0.56 | 3.41 | 6.44 | 26.80 | 2.15 | 3.96 | 18750.0 | 18750.0 | 18750.0 | 78.372656 | 0.66128 |

Companion telemetry never substitutes for qualification and never pools recipients across trials.

acceptance: **False** (0/5 eligible trials accepted)

Percentiles are nearest-rank per trial. Cell figures are descriptive median/min/max across trials; recipients are never pooled across trials.

Acceptance blockers:
- f3.2-cluster-ac-D-r0-s3001-20261207T111723Z: owner approval missing or invalid
- f3.2-cluster-ac-D-r1-s3002-20261207T102943Z: owner approval missing or invalid
- f3.2-cluster-ac-D-r2-s3003-20261207T104053Z: owner approval missing or invalid
- f3.2-cluster-ac-D-r3-s3004-20261207T105605Z: owner approval missing or invalid
- f3.2-cluster-ac-D-r4-s3005-20261207T110626Z: owner approval missing or invalid

Warnings:
- f3.2-cluster-ac-D-r0-s3001-20261207T111723Z: candidate is not accepted
- f3.2-cluster-ac-D-r1-s3002-20261207T102943Z: candidate is not accepted
- f3.2-cluster-ac-D-r2-s3003-20261207T104053Z: candidate is not accepted
- f3.2-cluster-ac-D-r3-s3004-20261207T105605Z: candidate is not accepted
- f3.2-cluster-ac-D-r4-s3005-20261207T110626Z: candidate is not accepted
