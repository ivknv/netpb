package playbookstore

import "errors"

var (
	// ErrCannotOpenPlaybook is returned when a playbook ([ReplayInput]) cannot
	// be opened.
	ErrCannotOpenPlaybook = errors.New("cannot open playbook")

	// ErrCannotCreatePlaybook is returned when a new playbook ([RecordOutput])
	// cannot be created.
	ErrCannotCreatePlaybook = errors.New("cannot create a new playbook")

	// ErrInvalidPlaybookName is returned when the playbook name is invalid.
	ErrInvalidPlaybookName = errors.New("invalid playbook name")
)
