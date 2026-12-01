package storage

import (
	"testing"

	"github.com/vasenka88/cloudarch/pkg/api"
)

func TestCompareLWW_TotalOrdering(t *testing.T) {
	a := LWWStamp{Timestamp: 1000, Version: 2, NodeID: "node-a"}
	b := LWWStamp{Timestamp: 2000, Version: 1, NodeID: "node-b"}
	if CompareLWW(a, b) != -1 || CompareLWW(b, a) != 1 {
		t.Fatal("expected higher timestamp to win regardless of version")
	}

	// Tie-break on Version when Timestamp is equal
	c := LWWStamp{Timestamp: 2000, Version: 3, NodeID: "node-a"}
	if CompareLWW(c, b) != 1 || CompareLWW(b, c) != -1 {
		t.Fatal("expected higher version to win when timestamps are equal")
	}

	// Tie-break on NodeID when Timestamp and Version are equal
	d := LWWStamp{Timestamp: 2000, Version: 3, NodeID: "node-z"}
	if CompareLWW(d, c) != 1 || CompareLWW(c, d) != -1 {
		t.Fatal("expected lexicographically greater nodeId to win")
	}

	if CompareLWW(d, d) != 0 {
		t.Fatal("expected equal stamps to return 0")
	}
}

func TestEngine_LWWRejectsStaleWritesAndDeletes(t *testing.T) {
	eng := NewEngine("")
	_ = eng.CreateTable(api.TableDefinition{TableName: "users", PartitionKey: "id"})

	// Newer write
	err := eng.PutRecord("users", api.Record{
		PartitionKey: "u1",
		Value:        "newer",
		Version:      2,
		Timestamp:    2000,
		NodeID:       "rep-2",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Stale write (older timestamp, even with higher version)
	err = eng.PutRecord("users", api.Record{
		PartitionKey: "u1",
		Value:        "stale",
		Version:      5,
		Timestamp:    1000,
		NodeID:       "rep-1",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got, err := eng.GetRecord("users", "u1", "")
	if err != nil {
		t.Fatalf("expected record to exist, got %v", err)
	}
	if got.Value != "newer" || got.Timestamp != 2000 {
		t.Fatalf("expected newer record preserved, got %+v", got)
	}

	// Stale delete should be ignored
	err = eng.DeleteRecordWithLWW("users", "u1", "", 10, 1500, "rep-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got, err = eng.GetRecord("users", "u1", "")
	if err != nil || got.Value != "newer" {
		t.Fatalf("expected stale tombstone ignored, got %+v, err=%v", got, err)
	}

	// Newer delete should win
	err = eng.DeleteRecordWithLWW("users", "u1", "", 3, 3000, "rep-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, err := eng.GetRecord("users", "u1", ""); err != ErrRecordNotFound {
		t.Fatalf("expected ErrRecordNotFound after newer tombstone, got %v", err)
	}
}
