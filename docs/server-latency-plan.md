# Server latency reduction plan

Keep SQLite synchronous FULL and the v1 ACK contract. Client-only performance is measured first on commit 0b69006 so improvements remain attributable.

## Safe first step

During Submit, inside its existing durable transaction and before GC, identify known receivers for that file from the distinct client IDs in acks UNION submissions. For each other client whose ACK trails the new head, insert a new-head offer only if no offer exists. Never replace a receiver's outstanding offer, old ACK base, or retry-result pin. All IDs remain vault-scoped.

When ACK consumes an old offer and the head is newer, insert the current-head successor offer in that same ACK transaction. Preserve More draining. Unknown clients and newly encountered files retain manifest-based pin creation.

Exact duplicate ACKs may return 204 without writes only when the acknowledged revision equals the request and no stale covered offer requires cleanup. Preserve newer offers and reject regressions/invalid ACKs.

For a caught-up known receiver this reduces the normal four server write commits to three: submission including receiver offer, source ACK, receiver ACK. Unknown receivers/new files/stale offers can need additional commits. Count actual WAL fsync calls rather than BeginTx calls.

## Optional managed-write extension

Conditional source ACK inside Submit needs a negotiated capability, an immutable ack_if_unchanged request flag, a durable client preack_ready state, and a durable source_acked outcome replayed by dedupe. Exact canonical bytes, path, and deletion status must match the original frozen request; initially disallow deletes.

Frozen request bytes alone are insufficient: the captured note and namespace must already be durable before the flagged request can escape. Ordinary external editors are not serialized by applyMu, so they cannot safely assert this contract. Keep this extension disabled for ordinary scans and the Obsidian adapter. Managed writes may be eligible after separate proof and fault tests.

Do not silently change the existing rule that the source base advances only after durable local application. Lost responses, intervening edits/deletes, power loss restoring older note bytes, later remote heads, and dedupe supersession must all be accounted for.

## Validation

Test pre-offer persistence across restart and GC, preservation of outstanding offers and old bases, successor offers and one-call More drain, unknown receiver/new file/interrupted clone behavior, preview read-only behavior, exact duplicate ACK no-write behavior, ACK regression rejection, and bounded version/pin storage. Preserve lost submit/ACK response tests and current client/plugin interoperability.

Partial-transfer recovery and sudden-power-loss durability are distinct requirements. Do not relax durability by changing PRAGMAs alone. The phase-one profile and benchmarks determine the remaining storage-barrier cost; commit counts do not prove the Git latency target is attainable.
