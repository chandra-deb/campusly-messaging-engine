# F3.2 Cell C · trial-level description

| run | rep | seed | kind | qualification | approval | accepted | p50 ms | p95 ms | p99 ms | measure cohort | in window | through drain | distinct bodies |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| f3.2-cluster-ac-C-r0-s3001-20261207T102455Z | 0 | 3001 | accepted_candidate | candidate | missing | False | 228.199 | 379.111 | 448.823 | 120000 | 119801 | 120000 | 750 |
| f3.2-cluster-ac-C-r1-s3002-20261207T103509Z | 1 | 3002 | accepted_candidate | candidate | missing | False | 225.303 | 374.446 | 534.1 | 120000 | 119835 | 120000 | 750 |
| f3.2-cluster-ac-C-r2-s3003-20261207T112729Z | 2 | 3003 | accepted_candidate | candidate | missing | False | 270.871 | 465.328 | 583.659 | 120000 | 119741 | 120000 | 750 |
| f3.2-cluster-ac-C-r3-s3004-20261207T105104Z | 3 | 3004 | accepted_candidate | candidate | missing | False | 243.576 | 387.992 | 463.961 | 120000 | 119815 | 120000 | 750 |
| f3.2-cluster-ac-C-r4-s3005-20261207T110109Z | 4 | 3005 | accepted_candidate | candidate | missing | False | 230.665 | 400.927 | 507.858 | 120000 | 119803 | 120000 | 750 |

## Companion telemetry

| run | checks | gate 5 | api % | worker % | ingress % | edge % | postgres % | redis % | generator % | broker frames | outbox deliveries | edge revalidations | db pool wait/s | db pool wait s/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| f3.2-cluster-ac-C-r0-s3001-20261207T102455Z | pass | fail | 20.37 | 0.60 | 15.41 | 19.76 | 50.16 | 5.17 | 14.34 | 149999.0 | 149999.0 | 149999.0 | 952.4154 | 39.101674 |
| f3.2-cluster-ac-C-r1-s3002-20261207T103509Z | pass | pass | 19.22 | 0.59 | 14.57 | 19.63 | 45.97 | 5.32 | 14.81 | 150000.0 | 150000.0 | 150000.0 | 953.313277 | 37.493886 |
| f3.2-cluster-ac-C-r2-s3003-20261207T112729Z | pass | pass | 24.72 | 0.56 | 17.84 | 19.24 | 54.91 | 6.07 | 13.77 | 150000.0 | 150000.0 | 150000.0 | 954.169431 | 39.799836 |
| f3.2-cluster-ac-C-r3-s3004-20261207T105104Z | pass | fail | 21.58 | 0.54 | 15.89 | 18.96 | 52.44 | 5.25 | 15.87 | 149974.0 | 149975.0 | 149974.0 | 954.777239 | 38.159836 |
| f3.2-cluster-ac-C-r4-s3005-20261207T110109Z | pass | pass | 21.38 | 0.54 | 15.53 | 19.47 | 51.24 | 5.05 | 13.79 | 150000.0 | 150000.0 | 150000.0 | 953.467128 | 39.929505 |

Companion telemetry never substitutes for qualification and never pools recipients across trials.

acceptance: **False** (0/5 eligible trials accepted)

Percentiles are nearest-rank per trial. Cell figures are descriptive median/min/max across trials; recipients are never pooled across trials.

Acceptance blockers:
- f3.2-cluster-ac-C-r0-s3001-20261207T102455Z: owner approval missing or invalid
- f3.2-cluster-ac-C-r1-s3002-20261207T103509Z: owner approval missing or invalid
- f3.2-cluster-ac-C-r2-s3003-20261207T112729Z: owner approval missing or invalid
- f3.2-cluster-ac-C-r3-s3004-20261207T105104Z: owner approval missing or invalid
- f3.2-cluster-ac-C-r4-s3005-20261207T110109Z: owner approval missing or invalid

Warnings:
- f3.2-cluster-ac-C-r0-s3001-20261207T102455Z: candidate is not accepted
- f3.2-cluster-ac-C-r0-s3001-20261207T102455Z: Gate 5 fail
- f3.2-cluster-ac-C-r1-s3002-20261207T103509Z: candidate is not accepted
- f3.2-cluster-ac-C-r2-s3003-20261207T112729Z: candidate is not accepted
- f3.2-cluster-ac-C-r3-s3004-20261207T105104Z: candidate is not accepted
- f3.2-cluster-ac-C-r3-s3004-20261207T105104Z: Gate 5 fail
- f3.2-cluster-ac-C-r4-s3005-20261207T110109Z: candidate is not accepted
