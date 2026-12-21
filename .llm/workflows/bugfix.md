# Workflow: bugfix
1. **isolate** [tier:mid] — in: bug report. out: failing repro + suspect file/lines.
2. **patch** [tier:mid] — in: repro. out: minimal fix.
3. **verify** [tier:low] — in: patch. out: repro passes, tests/lint green, `llm_update_state`.
