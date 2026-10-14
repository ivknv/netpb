package playbookstore

import (
	"context"

	"github.com/ivknv/netpb/pkg/types"
)

// PlaybookStore is an interface for opening/creating playbooks for record and
// replay sessions.
type PlaybookStore interface {
	// OpenForReplay opens a playbook for a replay session as a read-only
	// input. On success, returns a [replay.ReplayInput] instance.
	//
	// Possible errors:
	//   - [ErrCannotOpenPlaybook] - could not open the playbook (for example,
	//     because it does not exist).
	//   - [ErrInvalidPlaybookName] - invalid playbook name.
	//   - Context errors.
	OpenForReplay(ctx context.Context, name types.PlaybookName) (ReplayInput, error)

	// OpenForRecording opens a playbook for a recording session - with an
	// intention to create and write it from scratch. chunkSize specifies the
	// intended chunk size that the playbook will use. On success, returns a
	// [record.RecordOutput] instance.
	//
	// Possible errors:
	//   - [ErrCannotCreatePlaybook] - could not create the playbook (for example,
    //     because it already exists and not empty).
	//   - [ErrInvalidPlaybookName] - invalid playbook name.
	//   - Context errors.
	OpenForRecording(ctx context.Context, name types.PlaybookName, chunkSize int) (RecordOutput, error)
}
