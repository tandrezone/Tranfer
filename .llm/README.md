# .llm

Project context for AI coding agents. It is read and updated through the
[dot-llm-server](https://github.com/tandrezone/dot-llm-server) MCP server, which keeps
what the agent has to read small (line-range reads, search before read, `[v:tag]` change
detection, compact diffs).

## How it works
1. The agent connects to the MCP server and calls `llm_context` first. It gets `rules.md`,
   `map.md` and `state.md`, each tagged `[v:xxxx]`. Later calls pass those tags in `since`
   so unchanged files are not sent again.
2. It explores with `llm_map_dir` and `llm_find`, reads only the lines it needs with
   `llm_read_file`, and checks its edits with `llm_diff`.
3. Work is tracked in `queue.md` (`llm_queue_next` / `llm_queue_add` / `llm_queue_done`).
4. Before a session ends the agent writes a short handoff with `llm_update_state`.
5. Finished features are logged with `llm_feature_log` into `feature.md` and `docs/<slug>.md`.

## Files
| File | Purpose |
| --- | --- |
| `rules.md` | Working rules for the agent (workflow, token discipline, model routing, feature log). Edit these to fit the project. |
| `map.md` | One line per key directory or file. Keep it short. |
| `state.md` | Goal / Decisions / Next. Overwritten at the end of each session. |
| `queue.md` | Tasks: `- [ ] [id:T1] [tier:low\|mid\|high] [pri:1-3] [dep:T1,T2] [par:T3,T4] task` |
| `feature.md` | Short log of finished features; full write-ups live in `docs/`. |
| `workflows/` | Step lists (`bugfix`, `feature`, `todo`) with a model tier per step. |

## Setup
Build the server once (`cargo build --release` in the dot-llm-server repo) and register it
as a stdio MCP server in your agent's config:

```json
{ "mcpServers": { "dot-llm": { "command": "/path/to/dot-llm-server" } } }
```

Run the agent from the project root (or pass `project_path`). The server creates this
folder automatically in any project that has no `.llm/` yet.
