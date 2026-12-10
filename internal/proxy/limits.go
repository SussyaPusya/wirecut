package proxy

// Defaults from the wirecut stream budget. Flags may override them.
const (
	DefaultMaxMessageBytes int64 = 1 << 20
	DefaultQueueSlots            = 4
	DefaultMaxBufferBytes  int64 = 32 << 20
	DefaultMaxStreams            = 128
	DefaultInspectSlots          = 200

	// PreviewBytes is the per-entry inspector preview.
	// PreviewBudget is the total preview memory, separate from the relay buffer.
	PreviewBytes  = 4096
	PreviewBudget = 2 << 20
)
