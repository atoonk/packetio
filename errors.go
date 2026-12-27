package packetio

import "errors"

var (
	// ErrClosed is returned by a method on a queue or device that has been
	// closed.
	ErrClosed = errors.New("packetio: closed")

	// ErrQueueFailed is returned when the hardware reported an error that put
	// the queue out of service. It is permanent: the queue never works again,
	// and trying again only gives the same error. Stop using the queue, close
	// the device and open it again.
	ErrQueueFailed = errors.New("packetio: queue failed")

	// ErrBadLength is returned when a build callback reports a length outside
	// the frame it was given, and then nothing is transmitted. It is also returned
	// for a descriptor that does not name a packet, or room for one.
	ErrBadLength = errors.New("packetio: invalid packet length")

	// ErrUnsupported is returned for an option or operation this backend or
	// this NIC cannot provide.
	ErrUnsupported = errors.New("packetio: unsupported")
)
