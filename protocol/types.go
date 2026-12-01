// Package protocol defines sefo's versioned JSON wire format.
package protocol

type File struct {
	ID       string `json:"id"`
	Path     string `json:"path"`
	Revision int64  `json:"revision"`
	Hash     string `json:"hash"`
	Deleted  bool   `json:"deleted"`
}

type Manifest struct {
	More   bool   `json:"more,omitempty"`
	Cursor int64  `json:"cursor"`
	Files  []File `json:"files"`
}

type Version struct {
	File
	Content []byte `json:"content"` // base64 in JSON; empty for deleted files
}

type Submit struct {
	ClientID     string `json:"client_id"`
	Sequence     int64  `json:"sequence"` // monotonically increasing per client/file
	FileID       string `json:"file_id"`
	BaseRevision int64  `json:"base_revision"`
	Path         string `json:"path"`
	Content      []byte `json:"content"`
	Deleted      bool   `json:"deleted"`
}

type Ack struct {
	ClientID string `json:"client_id"`
	FileID   string `json:"file_id"`
	Revision int64  `json:"revision"`
}

type Error struct {
	Error string `json:"error"`
}
