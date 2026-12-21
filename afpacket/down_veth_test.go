//go:build linux

package afpacket

import (
	"errors"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/atoonk/packetio"
	"golang.org/x/sys/unix"
)

// setLink sets an interface up or down.
func setLink(t *testing.T, dev, state string) {
	t.Helper()
	if out, err := exec.Command("ip", "link", "set", dev, state).CombinedOutput(); err != nil {
		t.Fatalf("ip link set %s %s: %v: %s", dev, state, err, out)
	}
}

// pollIdle polls q for d and reports how many times Poll returned and the
// first error. A queue whose interface is down has nothing to receive, so Poll
// must sleep out its timeout rather than return at once.
func pollIdle(q *RxQueue, d time.Duration) (calls int, err error) {
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		if _, e := q.Poll(100 * time.Millisecond); e != nil && err == nil {
			err = e
		}
		calls++
	}
	return calls, err
}

// receiveOurs polls q until it has one frame this test sent, or d passes.
func receiveOurs(t *testing.T, q *RxQueue, d time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if _, err := q.Poll(100 * time.Millisecond); err != nil {
			t.Fatalf("poll: %v", err)
		}
		descs := q.Receive(64)
		found := false
		for _, dd := range descs {
			if ours(q.Region().Frame(dd)) {
				found = true
			}
		}
		q.Recycle(descs)
		if found {
			return true
		}
	}
	return false
}

func sendOne(t *testing.T, d *Device) {
	t.Helper()
	if _, err := d.TxQueue(0).SendFunc(1, func(_ int, buf []byte) int { return copy(buf, frame(7, 100)) }); err != nil {
		t.Fatalf("send: %v", err)
	}
}

// An interface that goes down under an open device raises ENETDOWN on its
// socket, and poll reports it until it is read. Poll returned it as an error,
// at once, every time: a caller that polls in a loop spun a core for as long
// as the link stayed down (measured: some 940,000 returns a second). It must
// wait out its timeout instead, count the event, and receive again once the
// interface is back.
func TestPollWaitsWhileTheInterfaceIsDown(t *testing.T) {
	needRoot(t)
	a, b := vethPair(t)
	rx, err := Open(b, WithTxQueues(0), WithRxQueues(1), WithPromiscuous())
	if err != nil {
		t.Fatal(err)
	}
	defer rx.Close()
	tx, err := Open(a, WithTxQueues(1), WithRxQueues(0))
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Close()

	setLink(t, b, "down")
	q := rx.Rx(0)
	calls, perr := pollIdle(q, time.Second)
	if perr != nil {
		t.Fatalf("Poll while the interface is down: %v", perr)
	}
	if calls > 20 {
		t.Fatalf("Poll returned %d times in 1 s with a 100 ms timeout while the interface was down: it is spinning", calls)
	}
	st, _ := q.Stats()
	if st.Backend["net_down"] == 0 {
		t.Errorf("net_down is 0 after the interface went down under the socket")
	}

	setLink(t, b, "up")
	time.Sleep(100 * time.Millisecond)
	sendOne(t, tx)
	if !receiveOurs(t, q, 3*time.Second) {
		t.Fatalf("nothing received after the interface came back up")
	}
}

// Open refuses a down interface unless the caller asks for it, and one opened
// down receives once it comes up, without being opened again.
func TestOpenDownWithAllowDown(t *testing.T) {
	needRoot(t)
	a, b := vethPair(t)
	setLink(t, b, "down")

	if d, err := Open(b); err == nil {
		d.Close()
		t.Fatalf("Open of a down interface without WithAllowDown succeeded")
	} else if !strings.Contains(err.Error(), "is down") {
		t.Fatalf("Open of a down interface: %v, want it to say the interface is down", err)
	}

	rx, err := Open(b, WithTxQueues(1), WithRxQueues(1), WithPromiscuous(), WithAllowDown())
	if err != nil {
		t.Fatalf("Open with WithAllowDown: %v", err)
	}
	defer rx.Close()
	tx, err := Open(a, WithTxQueues(1), WithRxQueues(0))
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Close()

	q := rx.Rx(0)
	calls, perr := pollIdle(q, time.Second)
	if perr != nil {
		t.Fatalf("Poll on an interface opened down: %v", perr)
	}
	if calls > 20 {
		t.Fatalf("Poll returned %d times in 1 s while the interface was down: it is spinning", calls)
	}
	// Transmitting while down loses the frame and says so; it neither blocks
	// nor fails the queue.
	if _, err := rx.TxQueue(0).SendFunc(1, func(_ int, buf []byte) int { return copy(buf, frame(1, 100)) }); err != nil {
		t.Fatalf("send while down: %v", err)
	}

	setLink(t, b, "up")
	time.Sleep(100 * time.Millisecond)
	sendOne(t, tx)
	if !receiveOurs(t, q, 3*time.Second) {
		t.Fatalf("an interface opened down received nothing after it came up")
	}
}

// A link that went down and came back leaves ENETDOWN pending on the socket,
// and the next send consumed it: the first batch after recovery was lost
// (sent 0 of 32) though the link was up. Transmit must deliver it.
func TestFirstTransmitAfterTheLinkReturnsIsDelivered(t *testing.T) {
	needRoot(t)
	a, b := vethPair(t)
	rx, err := Open(b, WithTxQueues(0), WithRxQueues(1), WithPromiscuous())
	if err != nil {
		t.Fatal(err)
	}
	defer rx.Close()
	tx, err := Open(a, WithTxQueues(1), WithRxQueues(1))
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Close()

	setLink(t, a, "down")
	time.Sleep(50 * time.Millisecond)
	setLink(t, a, "up")
	time.Sleep(150 * time.Millisecond)

	const n = 32
	sent, err := tx.TxQueue(0).SendFunc(n, func(i int, buf []byte) int { return copy(buf, frame(byte(i), 100)) })
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if sent != n {
		t.Fatalf("the first transmit after the link came back sent %d of %d", sent, n)
	}
	if !receiveOurs(t, rx.Rx(0), 3*time.Second) {
		t.Fatalf("nothing arrived from the first transmit after the link came back")
	}
}

// More than one receive queue cannot open on a down interface: the kernel
// will not join a fanout group there. Open must say so, not fail with EINVAL.
func TestAllowDownRefusesSeveralReceiveQueuesClearly(t *testing.T) {
	needRoot(t)
	_, b := vethPair(t)
	setLink(t, b, "down")
	d, err := Open(b, WithRxQueues(2), WithAllowDown())
	if err == nil {
		d.Close()
		t.Fatalf("two receive queues opened on a down interface")
	}
	if !strings.Contains(err.Error(), "one receive queue") {
		t.Fatalf("error does not say what to do: %v", err)
	}
}

// A caller that polls Fd itself, as a router multiplexing many ports does, must
// be able to wait out a down link through SocketEvents without spinning.
func TestSocketEventsLetsADescriptorPollerWait(t *testing.T) {
	needRoot(t)
	_, b := vethPair(t)
	d, err := Open(b, WithTxQueues(0), WithRxQueues(1))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	q := d.Rx(0)
	setLink(t, b, "down")
	time.Sleep(50 * time.Millisecond)

	wakes := 0
	end := time.Now().Add(time.Second)
	for time.Now().Before(end) {
		fds := []unix.PollFd{{Fd: int32(q.Fd()), Events: unix.POLLIN}}
		n, err := unix.Poll(fds, 100)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			wakes++
			if err := q.SocketEvents(fds[0].Revents); err != nil {
				t.Fatalf("SocketEvents on a down link: %v", err)
			}
		}
	}
	if wakes > 5 {
		t.Fatalf("the descriptor woke %d times in 1 s while the link was down: the error is not being cleared", wakes)
	}
	if st, _ := q.Stats(); st.Backend["net_down"] == 0 {
		t.Errorf("net_down is 0")
	}

	d.Close()
	if err := q.SocketEvents(unix.POLLERR); !errors.Is(err, packetio.ErrClosed) {
		t.Fatalf("SocketEvents after Close: %v, want ErrClosed", err)
	}
}

// Receive and transmit share a socket, and either consumes a down link's
// pending error. When transmit took it between receive's wakeup and its read,
// SocketEvents found POLLERR with no error and failed a healthy socket.
func TestSocketEventsAfterTransmitTookTheError(t *testing.T) {
	needRoot(t)
	a, _ := vethPair(t)
	d, err := Open(a, WithTxQueues(1), WithRxQueues(1))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	setLink(t, a, "down")
	time.Sleep(50 * time.Millisecond)
	setLink(t, a, "up")
	time.Sleep(150 * time.Millisecond)
	sendOne(t, d) // consumes the pending ENETDOWN
	if err := d.Rx(0).SocketEvents(unix.POLLERR); err != nil {
		t.Fatalf("SocketEvents for a POLLERR that transmit already cleared: %v", err)
	}
}

// Once closed, a queue says so whatever poll reported.
func TestSocketEventsSaysClosed(t *testing.T) {
	needRoot(t)
	a, _ := vethPair(t)
	d, err := Open(a, WithTxQueues(0), WithRxQueues(1))
	if err != nil {
		t.Fatal(err)
	}
	q := d.Rx(0)
	d.Close()
	for _, ev := range []int16{0, unix.POLLIN, unix.POLLERR, unix.POLLNVAL, unix.POLLHUP} {
		if err := q.SocketEvents(ev); !errors.Is(err, packetio.ErrClosed) {
			t.Errorf("SocketEvents(0x%x) after Close: %v, want ErrClosed", ev, err)
		}
	}
}
