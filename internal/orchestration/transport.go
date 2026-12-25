package orchestration

import (
	"context"
	"errors"
	"io"
	"net"
	"syscall"
)

// ErrAnswerUnreadable marks an answer that arrived cut short or damaged. It
// says nothing about the request, so it is a fault of the moment.
var ErrAnswerUnreadable = errors.New("unreadable answer")

// TransientTransport is the only judge of a passing fault between MCP and
// another service: the owner, the Gateway or the issuer of credentials.
//
//	name not found, never connected, connection lost, no answer in time,
//	answer damaged or cut short                                     wait
//	certificate or protocol refused, anything unrecognized          stop
//
// A local cancellation is neither: each caller knows why it stopped.
func TransientTransport(err error) bool {
	if err == nil || errors.Is(err, ErrTransportPermanent) || errors.Is(err, ErrServiceCredential) || errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, ErrAnswerUnreadable) {
		return true
	}
	for _, passing := range []error{io.EOF, io.ErrUnexpectedEOF, context.DeadlineExceeded,
		syscall.EHOSTUNREACH, syscall.ENETUNREACH, syscall.ECONNREFUSED, syscall.ECONNRESET, syscall.ECONNABORTED, syscall.ETIMEDOUT, syscall.EPIPE} {
		if errors.Is(err, passing) {
			return true
		}
	}
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		return true
	}
	var name *net.DNSError
	if errors.As(err, &name) {
		return true
	}
	// A TLS alert is also a net.OpError, with an operation of its own. An
	// unusable address in our configuration is not a fault of the moment.
	var address *net.AddrError
	var op *net.OpError
	return errors.As(err, &op) && !errors.As(err, &address) && (op.Op == "dial" || op.Op == "read" || op.Op == "write")
}
