package stalldeadline

import (
	"errors"
	"sync"
	"time"
)

// StallDeadline is an auxiliary type for managing stall deadlines within a
// replay session. Stalling happens when one or more replayed streams is
// waiting for future chunks from the database that are not available. This can
// happen if a particular chunk is requested/sent out of order.
//
// Sometimes, this is normal behavior and is only temporary, other times it
// could be due to a deadlock, when all streams are stuck waiting for their
// turn that never arrives.
//
// Deadlocks are generally the client's fault. Setting a timeout for stalling
// is the most robust way to detect them.
type StallDeadline struct {
	mutex    sync.Mutex
	timer    *time.Timer
	timeout  time.Duration
	callback func()

	stallers int
}

// NewStallDeadline creates a new [StallDeadline] that will call callback after
// the specified timeout. If the timeout is 0, the timeout will never
// trigger.
func NewStallDeadline(timeout time.Duration, callback func()) *StallDeadline {
	return &StallDeadline{
		timeout:  timeout,
		callback: callback,
	}
}

// Heartbeat resets the deadline timer if it's already running.
func (sd *StallDeadline) Heartbeat() {
	sd.mutex.Lock()
	defer sd.mutex.Unlock()

	if sd.timer != nil {
		sd.timer.Reset(sd.timeout)
	}
}

// Stop stops the deadline timer if it's running. The object should not be used
// after this method is called.
func (sd *StallDeadline) Stop() {
	sd.mutex.Lock()
	defer sd.mutex.Unlock()

	if sd.timer != nil {
		sd.timer.Stop()
		sd.timer = nil
	}
}

// Stall signals that there is a stalling process. This increments the number of
// stallers and starts the deadline if it's not running already.
func (sd *StallDeadline) Stall() {
	sd.mutex.Lock()
	defer sd.mutex.Unlock()

	sd.stallers++

	if sd.timeout == 0 {
		return
	}

	if sd.timer == nil {
		sd.timer = time.AfterFunc(sd.timeout, sd.callback)
	} else {
		sd.timer.Reset(sd.timeout)
	}
}

// Unstall signals that a previously stalling process is no longer stalling.
// This decrements the number of stallers and stops the deadline if there are
// no more stalling processes.
func (sd *StallDeadline) Unstall() {
	sd.mutex.Lock()
	defer sd.mutex.Unlock()

	if sd.stallers <= 0 {
		panic(errors.New("StallDeadline.Unstall(): sd.stallers <= 0"))
	}

	sd.stallers--

	if sd.timer != nil && sd.stallers == 0 {
		sd.timer.Stop()
		sd.timer = nil
	}
}

// Timeout returns the stall timeout.
func (sd *StallDeadline) Timeout() time.Duration {
	return sd.timeout
}
