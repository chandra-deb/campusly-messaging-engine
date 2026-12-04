# The missing acknowledgement after a database commit

Suppose a client sends “hello” and loses the connection just before the response. Its timeout is consistent with two database states. The server may have rolled back; it may also have committed successfully. Generating a fresh client key on retry would make those cases indistinguishable to the server.

The client keeps one key for that intended send. Messaging takes the conversation row lock and looks up that key for the authenticated sender. If the stored text matches, the server returns the original ID and sequence. If the key belongs to different text, the client gets a conflict. A second participant can independently use the same key. Assigning a process-local counter instead would break after a restart or across replicas.

Why write an outbox row in the same transaction? Writing the message and then contacting a broker leaves a crash window where the durable message has no recorded notification work. Publishing first risks exposing a message that later rolls back. A pending row lets a future dispatcher recover the work. Its own publish/mark gap will still allow duplicates. A recipient that missed a notification can request history after its last contiguous sequence.

In the [integration check](../../tests/integration.py), sixteen concurrent retries yield one canonical result. A forced outbox rejection also rolls back the sequence, so the subsequent retry receives sequence 1. The server has proved a durable property. The separate latency cost of that conversation lock still needs an experiment. See the [PostgreSQL locking manual](https://www.postgresql.org/docs/15/explicit-locking.html) and [proposed measurements](../experiments/protocol.md).
