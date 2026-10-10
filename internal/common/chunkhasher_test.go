package common

import "testing"

func TestComputeChunkHash(t *testing.T) {
	tests := []struct {
		lastHash     string
		chunk        HashableChunk
		expectedHash string
	}{
		{
			lastHash: "",
			chunk: HashableChunk{
				Slot:              0,
				Sender:            "A",
				Receiver:          "B",
				Data:              "test data",
				EndOfMessage:      false,
				EndOfStream:       false,
				EndOfConversation: false,
			},
			expectedHash: "617e520360e87fe334b8f8e5b0d1c7ca",
		},
		{
			lastHash: "",
			chunk: HashableChunk{
				Slot:              123,
				Sender:            "A",
				Receiver:          "B",
				Data:              "test data",
				EndOfMessage:      false,
				EndOfStream:       false,
				EndOfConversation: false,
			},
			expectedHash: "9c6d6c979733242443cd339e1cb9af29",
		},
		{
			lastHash: "",
			chunk: HashableChunk{
				Slot:              0,
				Sender:            "B",
				Receiver:          "A",
				Data:              "test data",
				EndOfMessage:      false,
				EndOfStream:       false,
				EndOfConversation: false,
			},
			expectedHash: "6f24106f0bfb722c6e639bebdc6773b8",
		},
		{
			lastHash: "",
			chunk: HashableChunk{
				Slot:              0,
				Sender:            "A",
				Receiver:          "B",
				Data:              "other data",
				EndOfMessage:      false,
				EndOfStream:       false,
				EndOfConversation: false,
			},
			expectedHash: "bd820ba16d992bf6b93f41761d518f39",
		},
		{
			lastHash: "",
			chunk: HashableChunk{
				Slot:              0,
				Sender:            "A",
				Receiver:          "B",
				Data:              "test data",
				EndOfMessage:      true,
				EndOfStream:       false,
				EndOfConversation: false,
			},
			expectedHash: "41b1f1fc9a1daf9ec9ffcb0ed6381788",
		},
		{
			lastHash: "",
			chunk: HashableChunk{
				Slot:              0,
				Sender:            "A",
				Receiver:          "B",
				Data:              "test data",
				EndOfMessage:      true,
				EndOfStream:       true,
				EndOfConversation: false,
			},
			expectedHash: "46657329d787e9659f9549f021acbb0c",
		},
		{
			lastHash: "",
			chunk: HashableChunk{
				Slot:              0,
				Sender:            "A",
				Receiver:          "B",
				Data:              "test data",
				EndOfMessage:      true,
				EndOfStream:       true,
				EndOfConversation: true,
			},
			expectedHash: "acb368b665716e5060f053aa15fcfc90",
		},
		{
			lastHash: "617e520360e87fe334b8f8e5b0d1c7ca",
			chunk: HashableChunk{
				Slot:              0,
				Sender:            "A",
				Receiver:          "B",
				Data:              "test data",
				EndOfMessage:      false,
				EndOfStream:       false,
				EndOfConversation: false,
			},
			expectedHash: "96a234879ffd4c5ef39e34e076827c9f",
		},
	}

	for _, test := range tests {
		hash := ComputeChunkHash(test.lastHash, test.chunk)
		if hash != test.expectedHash {
			t.Errorf(
				"ComputeChunkHash(\"%v\", %+v): expected %v, got %v",
				test.lastHash,
				test.chunk,
				test.expectedHash,
				hash,
			)
		}
	}
}
