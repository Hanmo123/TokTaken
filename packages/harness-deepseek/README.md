# DeepSeek Harness historical sync

With a configured TokTaken device, run `toktaken sync dsh --dry-run` to preview,
then `toktaken sync dsh` to send. The canonical ID is `deepseek-harness`.
Manual `sync all` also includes this adapter. No plugin, hook or background
process is installed. Use Node.js 24 or another release with native Zstandard.

The adapter reads `session.v4.jsonl.zstd` under `$DSH_HOME/sessions` (default
`~/.dsh/sessions`). Override the sessions directory with `--data-dir`.
`--session` accepts either the raw DSH ID or the hashed telemetry session ID.
Date-filtered scans do not advance the full-history watermark.

Only closed turns and standalone compactions with recorded usage are sent.
The adapter excludes inherited fork history, preserves cache read/write counts,
and splits turns above 500 requests into separate records. Request durations
cover the recorded stream interval, with zero used when timing is unavailable.
Session and request IDs are hashed. Prompts, replies, tool payloads and workspace
paths are excluded. Unreadable sessions are logged and retried on the next scan.
