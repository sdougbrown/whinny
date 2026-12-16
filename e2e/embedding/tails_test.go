package main

import (
	"context"
	"github.com/sdougbrown/whinny/transport"
	"testing"
)

type follower struct{}

func (follower) SetTails(context.Context, []transport.Tail) error { return nil }
func (follower) OwnThreadWatch() (bool, int, bool)                { return true, transport.MaxWatchTTLSeconds, true }
func TestTailConsumer(t *testing.T) {
	var policy transport.ThreadPolicy = follower{}
	var observer transport.TailObserver = follower{}
	_, ttl, _ := policy.OwnThreadWatch()
	if ttl <= 0 {
		t.Fatal(ttl)
	}
	if err := observer.SetTails(t.Context(), []transport.Tail{{RoomID: "R", Room: true}, {RoomID: "S", ThreadID: "T"}}); err != nil {
		t.Fatal(err)
	}
}
