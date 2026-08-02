# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Repository overview

This is the LangGraph monorepo — a low-level orchestration framework for building stateful, multi-actor agents, built by LangChain Inc (usable standalone, without LangChain). Each library is an independently versioned/published package living under `libs/`. There is no root `pyproject.toml` / unified uv workspace — each library manages its own `uv.lock`.

### Libraries (`libs/`)

- **`langgraph`** – core framework: graph construction, the Pregel execution engine, channels, functional API
- **`checkpoint`** – base interfaces/protocols for checkpoint savers and stores (`BaseCheckpointSaver`, `BaseStore`, `BaseCache`)
- **`checkpoint-sqlite`** – SQLite checkpoint saver implementation
- **`checkpoint-postgres`** – Postgres checkpoint saver implementation
- **`checkpoint-conformance`** – shared conformance test suite that checkpoint implementations run against
- **`prebuilt`** – high-level APIs built on `langgraph` (e.g. `create_react_agent`)
- **`cli`** – `langgraph` CLI (dev server, `langgraph.json` project config, templates)
- **`sdk-py`** – Python client SDK for the LangGraph Server REST API
- **`sdk-js`** – JS/TS client SDK for the LangGraph Server REST API (standalone, not part of the Python dependency graph)

Dependency graph (changes to a library affect everything below it):

```
checkpoint
├── checkpoint-postgres
├── checkpoint-sqlite
├── prebuilt
└── langgraph

prebuilt └── langgraph
sdk-py    ├── langgraph
          └── cli
sdk-js (standalone)
```

## Commands

All commands are run **per-library** (`cd libs/<name>`) unless noted. Tooling is [uv](https://github.com/astral-sh/uv) (not pip/poetry) + [ruff](https://github.com/astral-sh/ruff) + [ty](https://github.com/astral-sh/ty) for type checking + pytest.

```bash
make format     # ruff format + ruff check --fix
make lint       # ruff check, ruff format --diff, isort check, ty check
make type       # ty check only
make test       # run the test suite
make spell_check / make spell_fix   # codespell
```

Root `Makefile` fans `lint` / `format` / `test` / `lock` / `lock-upgrade` out to every library under `libs/*` that has its own Makefile — use it for a repo-wide pass, but for iterating on one library, run the make targets from inside that library's directory.

### Running a single test

```bash
# from libs/<name>/
TEST=tests/test_foo.py make test
TEST=tests/test_foo.py::test_bar make test
```

`langgraph`'s `test` target also requires Docker (Postgres + Redis via `tests/compose-*.yml`) and a local dev server. To skip Docker-dependent tests when Docker isn't available:

```bash
NO_DOCKER=true make test
```

Other `langgraph`-specific targets: `make test_watch` (pytest-watcher), `make test_parallel` (xdist), `make integration_tests`, `make start-services` / `make stop-services` (Postgres/Redis via docker compose), `make start-dev-server` / `make stop-dev-server` (`langgraph dev` against `tests/example_app/langgraph.json`), `make benchmark`.

### Linting scope note

`lint_diff` / `format_diff` restrict ruff to files changed vs `main`; `lint_package` / `lint_tests` restrict to `langgraph/` or `tests/` only. Prefer plain `make lint` / `make format` unless you specifically want a narrower pass.

## Code conventions (from `AGENTS.md`)

- **Imports**: absolute imports from `langgraph.*` only (no relative imports); alphabetical ordering; use `typing_extensions` for backcompat typing features
- Every module includes `from __future__ import annotations`
- Type hints are required everywhere: `TypedDict` for state schemas, Pydantic models for validation, `RunnableConfig` for configs
- Public functions and Pydantic models need docstrings (summary, detailed description, `Args`, `Returns`, `Raises`); use `!!! note` / `!!! warning` admonition blocks for important callouts
- Inline code references in comments/docstrings use single backticks, not double backticks
- Files under any `_internal/` directory are private/unstable — not part of the public API, safe to change without the same compatibility bar
- Dual sync/async APIs: sync in `__init__.py`, async variants in `aio.py` (e.g. checkpoint savers); don't mix — e.g. `SqliteSaver` is sync-only, use `AsyncSqliteSaver` for async code

## Architecture (`libs/langgraph`)

LangGraph's execution model is **Pregel** (`langgraph/pregel/`) — a Bulk Synchronous Parallel graph execution engine inspired by Google's Pregel and Apache Beam. Understanding a change usually requires tracing across these layers:

1. **Graph builders** (`langgraph/graph/`) — the user-facing API for defining graphs:
   - `state.py`: `StateGraph`, the primary way to build graphs from a state schema + nodes + edges
   - `_node.py` / `_branch.py`: node and conditional-edge internals
   - `message.py`: message-state helpers (e.g. `add_messages` reducer)
   - `ui.py`: UI/rendering helpers
   - `func/`: the functional API (`@entrypoint`, `@task`) — an alternative to `StateGraph` for defining graphs as plain functions

   Building a graph compiles it down into a `Pregel` instance — the graph layer is just a builder over the Pregel runtime, not a separate execution model.

2. **Pregel runtime** (`langgraph/pregel/`) — compiled graphs execute as super-steps: each step runs all triggered nodes (as callables/Runnables) in parallel, then applies their writes to channels before the next step starts. Key files:
   - `main.py`: the compiled `Pregel` class (public entry point — `.invoke()`, `.stream()`, etc.)
   - `_loop.py`: the super-step loop
   - `_algo.py`: planning which nodes/tasks are triggered each step
   - `_runner.py` / `_executor.py`: task execution
   - `_io.py`, `_read.py`, `_write.py`: reading/writing channel state to/from tasks
   - `_checkpoint.py`: checkpointing integration points
   - `_call.py`: `Send`/`Command`-style dynamic task dispatch
   - `_retry.py`: node retry policies
   - `debug.py` / `_log.py` / `_draw.py`: debugging, logging, and graph visualization

3. **Channels** (`langgraph/channels/`) — encapsulate how state is stored and merged between super-steps; each has independent per-channel versioning:
   - `last_value.py` (`LastValue`, default for most state keys), `binop.py` (reducer-based aggregation, e.g. `Annotated[T, reducer_fn]`), `topic.py` (`Topic`, pub/sub multi-value), `delta.py` (incremental/delta snapshots), `ephemeral_value.py`, `any_value.py`, `named_barrier_value.py`

4. **Checkpointing** (`libs/checkpoint`) — persistence layer, separate library:
   - `BaseCheckpointSaver[V]` protocol (`get_tuple()`, `put()`, `list()`, `get_delta_channel_history()`) is implemented by `checkpoint-sqlite` and `checkpoint-postgres`; both are exercised against the shared conformance suite in `checkpoint-conformance`
   - Thread isolation via `thread_id` in `RunnableConfig`; namespacing via `checkpoint_ns` (for subgraphs)
   - `libs/checkpoint/langgraph/store/` and `.../cache/` hold the separate `BaseStore` (long-term/cross-thread memory) and `BaseCache` (node-level caching, with a Redis implementation) protocols
   - Checkpoints are serialized via msgpack; untrusted checkpoint sources are a deserialization-RCE risk — set `LANGGRAPH_STRICT_MSGPACK=true` or pass `allowed_msgpack_modules` when loading from untrusted storage

5. **Control flow primitives** (`langgraph/types.py`, `langgraph/constants.py`): `Send()` for dynamic fan-out to multiple node instances, `Command()` for combined state-update + routing/control signals (including cross-graph/parent-graph control via `ParentCommand`), `Interrupt` for human-in-the-loop pauses. Subgraphs are just nested compiled graphs invoked as a node.

6. **Errors** (`langgraph/errors.py`): centralized `ErrorCode` enum; each code has a docs page at `docs.langchain.com/errors/{code}`.

## Other things to know

- `docs/` holds redirect-generation scripts (`generate_redirects.py`, `redirects.json`, `llms.txt`) for docs.langchain.com, not the docs content itself.
- `examples/` contains standalone example projects/notebooks (RAG, multi-agent, reflection, ReWOO, LATS, web navigation, etc.) — useful as usage references but not part of any library's test suite.
- The JS/TS equivalent of this repo's `langgraph` library is the separate [`langgraph.js`](https://github.com/langchain-ai/langgraphjs) repo; `sdk-js` here only covers the REST client, not the graph engine.
