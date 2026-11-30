package main

import (
	"encoding/json"
	"testing"
)

func TestInfo(t *testing.T) {
	info := ClientInfo{
		Client: "client0",
		Topic:  "user_prout",
		Offset: 4,
		Prefix: "user_prout",
		IPC:    "tmp/treenity/proutprout.server",
	}
	want, err := json.Marshal(info)
	if err == nil {
		got, err := BuildInfoJSON(info)
		if err == nil {
			if got != string(want) {
				t.Errorf("got %s, want %s", got, want)
			}
		}
	}

}
