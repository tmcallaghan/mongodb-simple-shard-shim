package shardkey

// Pinned routing hashes, cross-checked against an independent implementation
// of the documented algorithm (FNV-1a 64 + SplitMix64 finalizer over the
// canonical bytes). If these change, existing data would be misrouted.
const (
	pinnedHashInt1   = 0xbcea572d51cbed83 // int64(1)  -> 'N' + 00 00 00 00 00 00 00 01
	pinnedHashString = 0x4a5fa8b6c1fe63e9 // "user-1"  -> 'S' + "user-1"
	pinnedHashOID    = 0xeef46a53c16507d9 // ObjectId("0102030405060708090a0b0c")
)
