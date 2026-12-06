# A benchmark that spans machines can still use one clock

Draft for the F3.2 distributed A2 experiment.

The first local benchmark took its start time in the process scheduling
writes and its end time on the same Linux host, when the reader applied
the whole message. Moving PostgreSQL, Redis and the socket edge onto
separate machines made it tempting to turn their event logs into a single
timeline. Even perfectly matched wall clocks would leave us with a
different measurement. The user waits through ingress, publication,
authorization, history fetch and client processing. Each of those stages
can queue, and the wait includes the real network path.

The distributed lab still runs its sender and measured readers in one
Linux process. Every offered write has a due time. A completion records
when the reader applies the verified canonical body in order. That
interval includes scheduling lag, which the generator measures
separately. Server metrics describe the work that happened during the run.
Their local durations help diagnose contention, while clock uncertainty
limits which boundary samples can be aligned reliably.

A round-trip probe gives the network a contemporaneous measurement of
its own. A fresh TLS handshake exercises a different path from a
connection-reused history GET, and a WebSocket frame does not travel
through the same request/response sequence as either. Subtracting a ping
from a latency percentile would hide an assumption that the experiment
cannot test. We keep the measured wait and the network observations side
by side.

There is a second trap. At 50 readers and five sends per second, a single
room schedules about 250 body deliveries per second. The same sender and
reader count across eight rooms schedules roughly 31. Redis still sees
one subscription per ready A2 socket, but a publication reaches fewer of
them. The PostgreSQL conversation lock is also spread across more rooms.
Those two workloads help choose where to study aggregation. The actual
aggregation test reruns A2 and A3 inside each workload with a single
binary, identical resources and the same authorization.

A useful result can end with fewer Redis frames and the same body
latency. Each reader still needs authorized history, and the edge still
checks membership before it sends a hint. The experiment should show
where resources were saved and where clients continued to wait. Follow
the [F3.2 experiment workspace](../experiments/f3.2/README.md) for the
qualification and measurement status.
