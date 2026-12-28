package packetio_test

import (
	"errors"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/atoonk/packetio"
)

// fakePair receives packets of these lengths, and sends as many at a time as takes says.
type fakePair struct {
	lens  []uint32
	takes []int
	fails bool // after the last of takes
	sent  []uint32
}

const fakeMost = 1000 // bytes that can be sent in one packet

var errFake = errors.New("failed")

type fakeIn struct {
	packetio.RxQueue
	*fakePair
}

func (f fakeIn) ReceiveInto(_ []byte, into []packetio.Desc) (n, tooLong int, err error) {
	for _, l := range f.lens {
		if l > into[n].Len {
			tooLong++
			continue
		}
		into[n].Len = l
		n++
	}
	return n, tooLong, nil
}

type fakeOut struct {
	packetio.TxQueue
	*fakePair
}

func (f fakeOut) TransmitFrom(_ []byte, from []packetio.Desc) (int, error) {
	if len(f.takes) == 0 {
		if f.fails {
			return 0, errFake
		}
		return 0, nil
	}
	most := f.takes[0]
	f.takes = f.takes[1:]
	for i, d := range from {
		if i == most {
			return i, nil
		}
		if d.Len > fakeMost {
			return i, packetio.ErrBadLength
		}
		f.sent = append(f.sent, d.Len)
	}
	return len(from), nil
}

// Every packet is sent or counted as dropped, in order, whatever goes wrong.
func TestExampleForwardsOrCounts(t *testing.T) {
	for _, c := range []struct {
		name    string
		lens    []uint32
		takes   []int
		fails   bool
		dropped int
		err     error
	}{
		{"all go", []uint32{60, 61, 62}, []int{9}, false, 0, nil},
		{"nothing comes", nil, nil, false, 0, nil},
		{"longer than an entry", []uint32{60, 3000, 61}, []int{9}, false, 1, nil},
		{"longer than t can send", []uint32{60, 1500, 61, 1500}, []int{9, 9, 9}, false, 2, nil},
		{"in parts", []uint32{60, 61, 62, 63}, []int{1, 2, 9}, false, 0, nil},
		{"no room for the last", []uint32{60, 61, 62, 63}, []int{1, 1, 1}, false, 1, nil},
		{"the queue fails", []uint32{60, 3000, 61, 62, 63}, []int{2}, true, 3, errFake},
	} {
		f := &fakePair{lens: c.lens, takes: c.takes, fails: c.fails}
		dropped, err := copyForward(fakeIn{fakePair: f}, fakeOut{fakePair: f}, make([]byte, 32*2048), make([]packetio.Desc, 32))
		if dropped != c.dropped || err != c.err || len(f.sent)+dropped != len(c.lens) {
			t.Errorf("%s: %d dropped, %v, sent %v; want %d and %v", c.name, dropped, err, f.sent, c.dropped, c.err)
		}
	}
}

// The README has the same function.
func TestReadmeForwardsAsTheExampleDoes(t *testing.T) {
	body := func(file, name string) string {
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		_, f, ok := strings.Cut(string(b), "\nfunc "+name+"(")
		f, _, end := strings.Cut(f, "\n}\n")
		if !ok || !end {
			t.Fatalf("no %s in %s", name, file)
		}
		return regexp.MustCompile(`\s+`).ReplaceAllString(f, " ")
	}
	if a, b := body("example_test.go", "copyForward"), body("README.md", "forward"); a != b {
		t.Errorf("they differ:\n%s\n\n%s", a, b)
	}
}
