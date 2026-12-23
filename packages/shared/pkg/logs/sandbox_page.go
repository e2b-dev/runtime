package logs

const (
	// MaxSandboxLogsPageEntries is the largest limit GET
	// /v2/sandboxes/{sandboxID}/logs takes.
	MaxSandboxLogsPageEntries = 1000

	// MaxSandboxLogLineBytes is the longest line envd exports (maxLogLineBytes
	// in packages/envd/internal/logs/exporter), under Loki's 256 KiB
	// max_line_size default.
	MaxSandboxLogLineBytes = 192 << 10

	// MaxSandboxLogsPageMessageBytes bounds a full page of sandbox log entries
	// as one protobuf message. Splitting a line into a message and string
	// fields at most doubles it in protobuf: a number field such as "k":1e5,
	// takes 8 bytes of JSON and 13 of protobuf, a string field the same
	// framing or a few bytes more. The extra MiB covers the reply's own
	// framing.
	MaxSandboxLogsPageMessageBytes = MaxSandboxLogsPageEntries*2*MaxSandboxLogLineBytes + 1<<20
)
