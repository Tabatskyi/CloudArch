package storage

// LWWStamp uniquely orders two versions of a key using Last-Write-Wins semantics:
// (Timestamp, Version, NodeID).
type LWWStamp struct {
	Timestamp int64
	Version   uint64
	NodeID    string
}

// CompareLWW returns:
//
//	+1 if a wins over b
//	-1 if b wins over a
//	 0 if a and b are identical
func CompareLWW(a, b LWWStamp) int {
	if a.Timestamp != b.Timestamp {
		if a.Timestamp > b.Timestamp {
			return 1
		}
		return -1
	}
	if a.Version != b.Version {
		if a.Version > b.Version {
			return 1
		}
		return -1
	}
	if a.NodeID != b.NodeID {
		if a.NodeID > b.NodeID {
			return 1
		}
		return -1
	}
	return 0
}
