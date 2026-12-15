# Query performance guidance

Keep Core queries domain-neutral. Start with known entity identifiers and selective relationships, then hydrate only the selected entities and requested fields. Compare a decomposed query with the existing route under the same inputs and snapshot. Decomposition is useful when measurement shows less work.

For top-N per parent, a usable ordered index must carry the relationship, parent, ordering value and stable tie-breaker. Separate facts for the relationship and sort value can still require scanning and sorting candidates. Verify actual index readiness and query plans. Preserve a correct fallback at the same snapshot when derived state is unavailable, dirty, incompatible or not valid for that snapshot.

Test equivalent results and datatypes for empty and multivalued relationships, ties, missing values, moves, retractions, historical snapshots and concurrent writes. Account explicitly for any intentional difference from an existing API. A derived projection is an optional optimization that requires maintenance and validation, not a default substitute for measurement.

Separate queue, pool and scheduling waits from SQL execution. Profile the actual command with the same SQLite version, parameters and snapshot. Inspect [EXPLAIN QUERY PLAN](https://sqlite.org/eqp.html) for indexes, scans and temporary sorts. A plan describes strategy, not execution time. Use rusqlite `trace_v2` PROFILE for statement duration and `StatementStatus` for VM steps, full scans and sorts. When operator-level costs are needed, use `.scanstats` or `sqlite3_stmt_scanstatus_v2` in an isolated SQLite build with `SQLITE_ENABLE_STMT_SCANSTATUS`; report loops, rows visited, cycles and duration where available. See [SQLite profiling](https://sqlite.org/profile.html).

Never log personal content, query parameters or expanded SQL. Isolate diagnostic fixtures and their log destination from personal profiles. Report when measurements use synthetic data and validate the user-facing command in the application under representative load before declaring an application performance issue resolved. A target of two seconds was set for one conversation-list case and is not a Core-wide service level.

The V22 history includes snapshot-safe incoming top-one selection (`0b7a91d`), opt-in route diagnostics (`f9f3c24`) and outgoing top-one selection (`4203a66`). These are examples of techniques and their contracts, not evidence of performance for every workload.
