# Reading the foundation

Begin with scripts/smoke.py. Follow send from SDK request through HTTP authorization into internal/storage/messages.go and migration 001. Draw the transaction boundary and locate the first point at which a response is safe. Then follow a retry through the same code. Run make verify in a disposable local lab and explain why deleting a client's local response cannot create an additional message when that client keeps its key.

| Term | Concrete meaning here |
| --- | --- |
| Principal | An app-scoped, typed subject that can hold membership. An agent and human can share a subject string. |
| Scope | An issuer-granted capability such as send. Membership still decides where it applies. |
| Sequence | The committed order inside one conversation. Other rooms advance independently. |
| Cursor | The last contiguous sequence a consumer has processed. Store separately per app, identity and conversation. |
| Outbox | Durable work recorded alongside the message, so a worker can find it later. |
| Backpressure | A consumer falls behind the producer. Bounded live queues turn unchecked memory growth into a recoverable disconnect. |
| Availability latency | Time from initiating a send until the authorized subscriber has the complete message body. |

**Teach-back questions**

1. Draw the two possible database states after a timeout. Which fields let the server resolve them?
2. Why may a public group deny history? How does a private group with open admission differ from one with managed admission?
3. Can the service that provisioned a DM read it with its provisioning credential? Trace both checks.
4. What stops a valid agent credential from naming a human as sender? What must change when the issuer rotates a signing key?
5. If the same event is published twice and an offline subscriber sees neither copy, which metrics and recovery paths capture the two outcomes?
6. Compare a receipt-only trial with a trial that also fetches a body. Which timestamps make them comparable? Why might receipt minus ACK be negative?
7. Which F0 observation supports independent execution and what additional test would show a bound on live revocation?

For code-level reading, start with PostgreSQL row locking, RFC 8725's algorithm and audience guidance, then Redis delivery semantics. For the report, read Dean and Barroso on tail latency and explain which arguments depend on scale. Links are in the [report bibliography](../reports/standalone-messaging.md). Owner comprehension and acceptance remain pending until the owner can explain the paths and limitations.
