---
'durability': major
---

Classify payload, handler, timeout, result-serialization, and retry-policy failures without routing deterministic engine errors back through handler retries. Invalid results and retry policies now become terminal, operator-visible states; custom results require a typed per-method codec; unknown-outcome replay requires explicit acknowledgement.
