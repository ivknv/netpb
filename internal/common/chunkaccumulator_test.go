package common

import (
	"errors"
	"testing"
)

type recordingCallback struct {
	calls   [][]byte
	eofs    []bool
	errOnN  int
	errSent error
}

func (c *recordingCallback) reset(errOnN int) {
	c.calls = nil
	c.eofs = nil
	c.errOnN = errOnN
	c.errSent = nil
}

func (c *recordingCallback) fn(data []byte, eof bool) error {
	buf := make([]byte, len(data))
	copy(buf, data)

	c.calls = append(c.calls, buf)
	c.eofs = append(c.eofs, eof)

	if c.errOnN > 0 && len(c.calls) == c.errOnN {
		c.errSent = errors.New("callback error")
		return c.errSent
	}

	return nil
}

func TestChunkAccumulator_Write_PartialDoesNotFlush(t *testing.T) {
	cb := &recordingCallback{}
	acc := NewChunkAccumulator(8, cb.fn)

	n, err := acc.Write([]byte("hello"))
	if err != nil {
		t.Fatalf("Write() returned unexpected error: %v", err)
	}
	if n != 5 {
		t.Errorf("Write() consumed %d bytes, want 5", n)
	}
	if len(cb.calls) != 0 {
		t.Errorf("callback called %d times, want 0 for a partial write", len(cb.calls))
	}
	if string(acc.CurrentChunk()) != "hello" {
		t.Errorf("CurrentChunk() = %q, want %q", acc.CurrentChunk(), "hello")
	}
}

func TestChunkAccumulator_Write_FlushesFullChunksAcrossCalls(t *testing.T) {
	tests := []struct {
		name           string
		chunkSize      int
		writes         []string
		wantCalls      []string
		wantEOFs       []bool
		wantBuffered   string
		wantConsumed   []int
	}{
		{
			name:         "single write fills one chunk plus trailing partial",
			chunkSize:    4,
			writes:       []string{"abcdefg"},
			wantCalls:    []string{"abcd"},
			wantEOFs:     []bool{false},
			wantBuffered: "efg",
			wantConsumed: []int{7},
		},
		{
			name:         "state accumulates across multiple writes",
			chunkSize:    4,
			writes:       []string{"abc", "defg", "hij"},
			wantCalls:    []string{"abcd", "efgh"},
			wantEOFs:     []bool{false, false},
			wantBuffered: "ij",
			wantConsumed: []int{3, 4, 3},
		},
		{
			name:         "no flush when no full chunk is completed",
			chunkSize:    4,
			writes:       []string{"ab", "cd"},
			wantCalls:    nil,
			wantEOFs:     nil,
			wantBuffered: "abcd",
			wantConsumed: []int{2, 2},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cb := &recordingCallback{}
			acc := NewChunkAccumulator(test.chunkSize, cb.fn)

			for i, w := range test.writes {
				n, err := acc.Write([]byte(w))
				if err != nil {
					t.Fatalf("Write(%q) returned unexpected error: %v", w, err)
				}
				if n != test.wantConsumed[i] {
					t.Errorf("Write(%q) consumed %d bytes, want %d", w, n, test.wantConsumed[i])
				}
			}

			if len(cb.calls) != len(test.wantCalls) {
				t.Fatalf("callback called %d times, want %d", len(cb.calls), len(test.wantCalls))
			}
			for i := range test.wantCalls {
				if string(cb.calls[i]) != test.wantCalls[i] {
					t.Errorf("callback call %d data = %q, want %q", i, cb.calls[i], test.wantCalls[i])
				}
				if cb.eofs[i] != test.wantEOFs[i] {
					t.Errorf("callback call %d eof = %v, want %v", i, cb.eofs[i], test.wantEOFs[i])
				}
			}
			if string(acc.CurrentChunk()) != test.wantBuffered {
				t.Errorf("CurrentChunk() = %q, want %q", acc.CurrentChunk(), test.wantBuffered)
			}
		})
	}
}

func TestChunkAccumulator_Write_DoesNotFlushTrailingFullChunk(t *testing.T) {
	cb := &recordingCallback{}
	acc := NewChunkAccumulator(4, cb.fn)

	n, err := acc.Write([]byte("abcdefgh"))
	if err != nil {
		t.Fatalf("Write() returned unexpected error: %v", err)
	}
	if n != 8 {
		t.Errorf("Write() consumed %d bytes, want 8", n)
	}
	if len(cb.calls) != 1 {
		t.Fatalf("callback called %d times, want 1 (only the first full chunk)", len(cb.calls))
	}
	if string(cb.calls[0]) != "abcd" || cb.eofs[0] {
		t.Errorf("callback call 0 = (%q, %v), want (%q, %v)", cb.calls[0], cb.eofs[0], "abcd", false)
	}
	if string(acc.CurrentChunk()) != "efgh" {
		t.Errorf("CurrentChunk() = %q, want %q (trailing full chunk must stay buffered)", acc.CurrentChunk(), "efgh")
	}
}

func TestChunkAccumulator_Finalize_FlushesRemainingWithEOFTrue(t *testing.T) {
	cb := &recordingCallback{}
	acc := NewChunkAccumulator(4, cb.fn)

	if _, err := acc.Write([]byte("abcdefgh")); err != nil {
		t.Fatalf("Write() returned unexpected error: %v", err)
	}

	if err := acc.Finalize(); err != nil {
		t.Fatalf("Finalize() returned unexpected error: %v", err)
	}
	if len(cb.calls) != 2 {
		t.Fatalf("callback called %d times, want 2", len(cb.calls))
	}
	if string(cb.calls[1]) != "efgh" || !cb.eofs[1] {
		t.Errorf("Finalize callback = (%q, %v), want (%q, %v)", cb.calls[1], cb.eofs[1], "efgh", true)
	}
	if len(acc.CurrentChunk()) != 0 {
		t.Errorf("CurrentChunk() = %q, want empty after Finalize()", acc.CurrentChunk())
	}
}

func TestChunkAccumulator_Write_CallbackErrorIsPropagated(t *testing.T) {
	cb := &recordingCallback{}
	cb.reset(1)
	acc := NewChunkAccumulator(4, cb.fn)

	n, err := acc.Write([]byte("abcdef"))
	if err == nil {
		t.Fatal("Write() returned nil error, want the callback error")
	}
	if n != 4 {
		t.Errorf("Write() consumed %d bytes, want 4", n)
	}
	if len(cb.calls) != 1 {
		t.Fatalf("callback called %d times, want 1", len(cb.calls))
	}
	if len(acc.CurrentChunk()) != 0 {
		t.Errorf("CurrentChunk() = %q, want empty after callback error", acc.CurrentChunk())
	}
}
