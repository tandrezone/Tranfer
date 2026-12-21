# Workflow: feature
1. **plan** [tier:high] — in: feature request, `llm_context`. out: short plan + file list in `.llm/state.md`.
2. **build** [tier:mid] — in: plan. out: minimal code changes + tests.
3. **verify** [tier:low] — in: diff. out: lint/tests pass, `llm_queue_done`, `llm_update_state`.
