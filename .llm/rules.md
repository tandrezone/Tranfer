# Rules
## Workflow
- Call `llm_context` first in every session. Later in the session pass the `[v:...]` tags you got back in `since` (and only the `sections` you need) so unchanged files are not resent.
- **One feature per session:** if asked for a new feature after already working on another, stop and tell the user to run `/clear` (or open a new session) and resend. Follow-up fixes for the current feature stay in the same session.
- Pick tasks with `llm_queue_next`; mark finished ones with `llm_queue_done`.
- Call `llm_update_state` with a compressed handoff before ending a session.
- **Never mention any AI assistant, its vendor, or AI authorship anywhere:** not in code, comments, commit messages, PR descriptions, docs, or `Co-Authored-By`/"Generated with" trailers.
- *(new)* **Ask before destructive actions:** never run `DROP`/`TRUNCATE`, delete migrations, overwrite `.env`, or force-push without explicit confirmation.
## Token Discipline
- Explore with `llm_map_dir`; read files with `llm_read_file` line ranges (`start_line`/`end_line`), never whole large files.
- **Find, then read:** locate code with `llm_find` (file:line) first, then read only those lines. Never page through a file to find something.
- Don't re-read files you just wrote; verify edits with `llm_diff`.
- **No chatter:** after a successful change reply only `Done: <file>:<line> → <what>. Checked: <command> → <result>.` No preamble, no restating the request, no full code blocks of unchanged code.
- Keep edits minimal and scoped; no drive-by refactors.
- *(new)* **Tight reads:** `llm_read_file` caps at 50 lines by default; pass `end_line` explicitly for more.
- *(new)* **Quote, don't paste:** reply with changed lines only, never whole files.
- *(new)* **No new dependencies without asking:** do not add packages or change lockfiles unless requested.
- *(new)* **Terse responses:** skip long recaps and tutorials. Output only what changed, verification results, and any open items.
- The user writes short, typo-heavy messages: read for intent; ask only when truly unclear.
## Model & Effort Routing
| Work | Model | Effort | Queue Tag |
| :--- | :--- | :--- | :--- |
| Docs, `.llm/`, text, small CSS, one-line fixes | Haiku 5.5 (`/model haiku`) | `low` | `[tier:low]` |
| Normal feature or bug in one area | Sonnet 5.5 (`/model sonnet`) | `medium` | `[tier:mid]` |
| Cross-cutting work, protocols, hard bugs | Opus 5.5 (`/model opus`) | `high` | `[tier:high]` |
- Set effort with `/effort low|medium|high`. Do not use `xhigh`/`max` unless asked.
- Other AI tools: pick the matching tier. If you can't switch, note which fits and continue.
## Feature Log
Log every new feature in the same piece of work by calling `llm_feature_log` (name, source, what, files, checked, open, and `details`). It appends a short entry to `.llm/feature.md` and writes the full write-up to `docs/<feature-slug>.md` (behavior, design, usage, edge cases). Do **not** read the whole `feature.md`; if you need a past entry, run `grep -n "^## " .llm/feature.md` and read only that range; open the linked doc only if you need depth.
Source examples: `Jira: KEY "title"` | `Prompt: <AI tool>, <date>` | `Teams: <who>, <chat>, <date> — "<quoted request>"` (+ why if unstated).
