//go:build race

package queue

// The race detector makes these tests many times slower, and what it looks for does not
// depend on how far apart the frames are. Without it the tests run with every distance.
func init() { testStrides = testStrides[len(testStrides)-1:] }
