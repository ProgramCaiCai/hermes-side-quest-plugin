# side-quest

Adds `/side <prompt>` for Hermes gateway sessions.

`/side` clones the current conversation into a child session, runs the prompt
there in the background, keeps the user on the parent session, and mirrors the
final child result back into the parent transcript.

Final text results are also written to `~/.hermes/side-quest-outbox/<delivery>.json`
before chat delivery. Successful sends mark the outbox record `delivered`; retryable
send failures keep it `pending` and schedule deferred retries.

## Install

Copy or symlink this directory into the active Hermes profile:

```bash
mkdir -p ~/.hermes/plugins
ln -s /Users/programcaicai/clawd/projects/hermes-side-quest-plugin/side-quest ~/.hermes/plugins/side-quest
hermes plugins enable side-quest
hermes gateway restart
```

This plugin targets current upstream Hermes. It intentionally does not support
older fork revisions where this workflow existed as core code.

## Usage

```text
/side Continue this research in the background and summarize the next steps.
```

The command is a gateway command. In a non-gateway CLI-only dispatch path, the
plugin returns an explanatory message instead of running.
