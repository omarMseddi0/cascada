# Cascada audit checkpoint · 9bb89ff

**Hold release for Spark-equivalent cached results.** All 910 existing tests passed across two runs. Two new end-to-end regressions failed with real local Delta and Valkey.

|Priority|Observed outcome|Decision|
|---|---|---|
|P0 SQL-001|A nested ROLLUP returned 14 cold and 7 warm.|Correct the multiplicity proof before reusing flattened SQL.|
|P0 NUM-001|An integral AVG returned 2147483646.4194307 cold and 2147483646.5 warm, even with exact cubes enabled.|Apply the numerical contract to the complete-hit path too.|
|P1 SQL-002|Moving CTE aliases to a column list changed one time bucket into two groups.|Track time lineage by output position.|
|FAB-001/002|Preparation accepted conflicting ports and an overflowing heap request.|Validate before applying resources.|

Twelve entries comprise two P0, five P1, three P2 and two P3. Five reproduced defects include three query correctness problems and two configuration defects. Three risks remain unverified, two entries document existing constraints or benchmark scope, and two concern readability. No confirmed architecture violation or isolated performance regression was established. Four-shape HTTP cache p95 reached 213.713 ms in five observations. Default storage settings would skip those payloads.

This is a partial review. The inventory covers 480 tracked paths across the reactor and supporting files, including 335 production paths. [Coverage](REVIEW_COVERAGE.md) distinguishes direct reads from earlier notes and targeted checks. [Full report](FULL_REVIEW.md) links the evidence. Start with the [correction plan](REMEDIATION_PLAN.md). No production code or policy was changed.
