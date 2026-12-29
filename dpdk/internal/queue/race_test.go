//go:build race

package queue

// The race detector makes these tests many times slower, and go test allows ten minutes. The
// longest ones use no other goroutine, so there is no race in them to find, only what the
// compiler checks of unsafe pointers besides, and a part of the rounds is enough for that.
// How far apart the frames are makes no difference either. Without the race detector the
// tests run in full and with every distance.
func init() {
	testStrides = testStrides[len(testStrides)-1:]
	divisor = 5
	*ownershipSeeds = rounds(*ownershipSeeds)
}
