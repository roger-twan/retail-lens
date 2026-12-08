# AGENTS.md

Working agreements for this repository. They apply to every contributor, including AI assistants.

## Roles and boundaries

- **The data processing code is written by the project owner.** Implementations under `src/retail_lens/data/` are not written on their behalf; the assistant explains the approach, provides runnable queries or snippets, points out pitfalls, and interprets results.
- Exploratory queries run in an interactive session or under `scripts/`; conclusions are recorded in `docs/`. One-off commands never go into production code.
- Before claiming something was "added" or "changed", the write must actually have completed with a successful result. Without a tool result, it was not done.

## Documentation conventions

- Section numbers start at 1. `docs/data-dictionary.md` follows this order: data source → scale and dimensions → grain and primary key → field list → time and partitioning → definitions and pitfalls → processing conventions → pending verification.
- Every number in `docs/data-dictionary.md` must be measured. Values not yet measured are written as `_TBD_`, never as guesses.
- Units and definitions not stated officially are labelled "inferred" together with the evidence; anything unproven stays in "pending verification".
- When an earlier conclusion turns out to be wrong, fix the body in place. Never keep two parallel versions.

## Data handling conventions

- `data/` holds external inputs only, read-only, do not commit; do not rename or modify content (if a rename is unavoidable, update `config.py`, the README, and scripts together).
- Processed output goes to `lakehouse/<layer>/<table>`, do not commit.
- The ODS table is `lakehouse/ods/ods_sales`, partitioned by `dt`; audit columns are `_ingest_time`, `_ingest_batch` (one value per run) and `_source_file`. Never reorder or rename raw columns; append audit columns at the end.
- Layer responsibilities are fixed: ODS keeps raw values and raw codes; DWD cleans, casts types, expands dimensions, and unifies definitions; DWS builds wide aggregates; ADS serves concrete business metrics.
- No business judgement in ODS, no aggregation in DWD, no presentation formatting in DWS.
- Numeric anomalies keep their original value with a flag column; never silently fix them with `clip` or `coalesce`.
- Do not backfill missing dates in the balanced panel; a missing row means that store-product is outside the panel for that day.

## Spark usage

- `JAVA_HOME` is required, see the README; `local[2]` is enough locally, and the timezone is always pinned to `Asia/Shanghai`.
- `setLogLevel("ERROR")` must be called after `getOrCreate()`.
- Guard entry points with `if __name__ == "__main__":` so workers do not create extra `SparkContext`s.
- `cache()` the upstream of a reused DataFrame, then `unpersist()` and `spark.stop()` in `finally`.
- `F.slice` is 1-based: hours 6–21 are `F.slice(arr, 7, 16)`.

## Code style

- Python 3.13 with full type annotations; small single-purpose functions with docstrings describing parameters and return values.
- Paths and connection settings always come from `src/retail_lens/config.py`; never hard-code them.
- Add dependencies only when necessary; record them in `pyproject.toml` with a reason.

## Verification

- After editing a script, run `python -c "import ast; ast.parse(open(p).read())"` or `uv run pytest` first.
- Any Spark-related change must be run at least once against real data to confirm it works.
- Numeric conclusions must include a reproducible query plus how many rows and which range were covered.
