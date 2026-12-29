package packetio_test

import (
	"errors"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/atoonk/packetio"
)

// fakePair receives packets of these lengths, and sends as many at a time as takes says.
type fakePair struct {
	lens  []uint32
	takes []int
	fails bool  // after the last of takes
	inErr error // what ReceiveInto returns with them
	sent  []int // which of them, in this order
}

const fakeMost = 1000 // bytes that can be sent in one packet

var errFake, errIn = errors.New("failed"), errors.New("receive queue failed")

type fakeIn struct {
	packetio.RxQueue
	*fakePair
}

func (f fakeIn) ReceiveInto(mem []byte, into []packetio.Desc) (n, tooLong int, err error) {
	for i, l := range f.lens {
		if l > into[n].Len {
			tooLong++
			continue
		}
		into[n].Len = l
		mem[into[n].Addr] = byte(i)
		n++
	}
	return n, tooLong, f.inErr
}

type fakeOut struct {
	packetio.TxQueue
	*fakePair
}

func (f fakeOut) TransmitFrom(mem []byte, from []packetio.Desc) (int, error) {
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
		f.sent = append(f.sent, int(mem[d.Addr]))
	}
	return len(from), nil
}

// Every packet is sent once or counted as dropped, in order, whatever goes wrong.
func TestExampleForwardsOrCounts(t *testing.T) {
	for _, c := range []struct {
		name  string
		lens  []uint32
		takes []int
		fails bool
		inErr error
		sent  []int
		err   error
	}{
		{"all go", []uint32{60, 61, 62}, []int{9}, false, nil, []int{0, 1, 2}, nil},
		{"nothing comes", nil, nil, false, nil, nil, nil},
		{"longer than an entry", []uint32{60, 3000, 61}, []int{9}, false, nil, []int{0, 2}, nil},
		{"longer than t can send", []uint32{60, 1500, 61, 1500}, []int{9, 9, 9}, false, nil, []int{0, 2}, nil},
		{"in parts", []uint32{60, 61, 62, 63}, []int{1, 2, 9}, false, nil, []int{0, 1, 2, 3}, nil},
		{"no room for the last", []uint32{60, 61, 62, 63}, []int{1, 1, 1}, false, nil, []int{0, 1, 2}, nil},
		{"the queue fails", []uint32{60, 3000, 61, 62, 63}, []int{2}, true, nil, []int{0, 2}, errFake},
		{"the receive queue fails", []uint32{60, 3000, 61, 62}, []int{1, 9}, false, errIn, []int{0, 2, 3}, errIn},
		{"both fail", []uint32{60, 61, 62}, []int{1}, true, errIn, []int{0}, errFake},
	} {
		f := &fakePair{lens: c.lens, takes: c.takes, fails: c.fails, inErr: c.inErr}
		dropped, err := copyForward(fakeIn{fakePair: f}, fakeOut{fakePair: f}, make([]byte, 32*2048), make([]packetio.Desc, 32))
		if err != c.err || !slices.Equal(f.sent, c.sent) || len(f.sent)+dropped != len(c.lens) {
			t.Errorf("%s: %d dropped of %d, %v, sent %v; want %v and %v", c.name, dropped, len(c.lens), err, f.sent, c.sent, c.err)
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
