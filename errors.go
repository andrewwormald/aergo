package aergo

import (
	"errors"
	"fmt"
)

// Offer return codes. Values and semantics match the Java client's
// io.aeron.Publication constants (io.aeron 1.51.0).
const (
	// NotConnected means the publication is not connected to a subscriber.
	// This can be an intermittent state as subscribers come and go.
	NotConnected int64 = -1

	// BackPressured means the offer failed due to back pressure from the
	// subscribers preventing further transmission; retry once subscribers
	// have consumed.
	BackPressured int64 = -2

	// AdminAction means the offer failed because of an administrative action
	// (such as a log rotation) which is likely to have completed by the next
	// retry attempt; retry the offer.
	AdminAction int64 = -3

	// Closed means the publication has been closed and should no longer be
	// used.
	Closed int64 = -4

	// MaxPositionExceeded means the offer failed because the stream reached
	// its maximum possible position: term buffer length times the total
	// possible number of terms. The publication should be closed and a new
	// one added; a larger term buffer length makes this less likely.
	MaxPositionExceeded int64 = -5
)

// ErrMessageTooLong is matched (errors.Is) by the *MessageTooLongError an
// offer or claim returns when the message can never be sent on that
// publication, however long the caller retries.
var ErrMessageTooLong = errors.New("message too long")

// ErrCorruptFrame is matched (errors.Is) by the error reported to the error
// handler when a subscription finds a frame it cannot read: a length shorter
// than a frame header or longer than the rest of the term. The subscription
// stops at that frame instead of skipping it, so nothing is silently lost and
// the publisher is back pressured. A cluster egress message too short for what
// its header says it holds is dropped and reported with it too, once for a
// run of them.
var ErrCorruptFrame = errors.New("corrupt frame")

// ErrAuthenticationRejected is matched (errors.Is) by the error reported to
// the listener, and the client then closes, when the cluster rejects the
// credentials in a connect (an AUTHENTICATION_REJECTED session event). The
// client does not reconnect: the same credentials get the same answer.
var ErrAuthenticationRejected = errors.New("cluster rejected the credentials")

// ErrConnectRejected is matched (errors.Is) by the error reported when the
// cluster answers a connect with an ERROR event, or redirects the client more
// times than it follows. The client closes without reconnecting.
var ErrConnectRejected = errors.New("cluster rejected the connect request")

// MessageTooLongError reports a message longer than the publication allows.
// Mirrors the IllegalArgumentException Java's Publication.offer and tryClaim
// throw ("message exceeds maxMessageLength", "claim exceeds
// maxPayloadLength"), but is returned rather than thrown, and is checked
// before the offer is attempted, so it does not depend on back pressure.
type MessageTooLongError struct {
	// Length is the length of the rejected message (for a claim, the length
	// requested) in bytes.
	Length int
	// Max is the limit it exceeded: Publication.MaxMessageLength for an
	// offer, Publication.MaxPayloadLength for a claim.
	Max int
	// Claim is true when the limit was the claim limit (MaxPayloadLength).
	Claim bool
}

func (e *MessageTooLongError) Error() string {
	if e.Claim {
		return fmt.Sprintf("claim exceeds maxPayloadLength of %d, length=%d", e.Max, e.Length)
	}
	return fmt.Sprintf("message exceeds maxMessageLength of %d, length=%d", e.Max, e.Length)
}

func (e *MessageTooLongError) Is(target error) bool { return target == ErrMessageTooLong }

// OfferResultName returns the name of an offer result, for logs and errors:
// "BACK_PRESSURED" for BackPressured, and so on.
func OfferResultName(result int64) string {
	switch result {
	case NotConnected:
		return "NOT_CONNECTED"
	case BackPressured:
		return "BACK_PRESSURED"
	case AdminAction:
		return "ADMIN_ACTION"
	case Closed:
		return "CLOSED"
	case MaxPositionExceeded:
		return "MAX_POSITION_EXCEEDED"
	default:
		return "UNKNOWN"
	}
}

// OfferRetryable reports whether an offer result is transient: the
// publication is busy, not gone, so the same offer may succeed shortly.
// True for BackPressured and AdminAction.
func OfferRetryable(result int64) bool {
	return result == BackPressured || result == AdminAction
}

// OfferGone reports whether an offer result means the publication can no
// longer be used as it is: NotConnected, Closed or MaxPositionExceeded. A
// caller that sees one should treat the connection as lost and reconnect.
func OfferGone(result int64) bool {
	return result == NotConnected || result == Closed || result == MaxPositionExceeded
}

// driverErrorCodeNames maps media driver error codes to their names,
// mirroring io.aeron.ErrorCode.
var driverErrorCodeNames = map[int32]string{
	0:  "UNUSED",
	1:  "INVALID_CHANNEL",
	2:  "UNKNOWN_SUBSCRIPTION",
	3:  "UNKNOWN_PUBLICATION",
	4:  "CHANNEL_ENDPOINT_ERROR",
	5:  "UNKNOWN_COUNTER",
	6:  "UNKNOWN_COMMAND_TYPE_ID",
	7:  "MALFORMED_COMMAND",
	8:  "NOT_SUPPORTED",
	9:  "UNKNOWN_HOST",
	10: "RESOURCE_TEMPORARILY_UNAVAILABLE",
	11: "GENERIC_ERROR",
	12: "STORAGE_SPACE",
	13: "IMAGE_REJECTED",
	14: "PUBLICATION_REVOKED",
}

// driverErrorCodeName returns the io.aeron.ErrorCode name for a driver error
// code, or "UNKNOWN_CODE_VALUE" when the code is unknown to this client.
func driverErrorCodeName(code int32) string {
	if name, ok := driverErrorCodeNames[code]; ok {
		return name
	}
	return "UNKNOWN_CODE_VALUE"
}

// RegistrationError is the driver's rejection of a command to register a
// resource (add publication/subscription). Mirrors Java's
// io.aeron.exceptions.RegistrationException.
type RegistrationError struct {
	// CorrelationID of the offending command.
	CorrelationID int64
	// Code is the media driver error code (io.aeron.ErrorCode value).
	Code int32
	// Message is the driver-provided error detail.
	Message string
}

func (e *RegistrationError) Error() string {
	return fmt.Sprintf("driver rejected command (correlationID=%d): %s (errorCode=%s [%d])",
		e.CorrelationID, e.Message, driverErrorCodeName(e.Code), e.Code)
}

// ChannelEndpointError is reported to the error handler when the driver says the
// endpoint of a channel this client uses has failed (ErrorCode
// CHANNEL_ENDPOINT_ERROR), for example a bind that was lost. Mirrors Java's
// ChannelEndpointException.
type ChannelEndpointError struct {
	// StatusIndicatorID is the id of the channel status counter of the failed
	// endpoint.
	StatusIndicatorID int32
	Message           string
}

func (e *ChannelEndpointError) Error() string {
	return fmt.Sprintf("channel endpoint error (status indicator %d): %s", e.StatusIndicatorID, e.Message)
}

// DriverTimeoutError indicates the media driver's heartbeat timestamp is
// older than the driver timeout, i.e. the driver is dead or unresponsive.
// Mirrors Java's io.aeron.exceptions.DriverTimeoutException.
type DriverTimeoutError struct {
	// HeartbeatAgeMs is how old the driver heartbeat timestamp is.
	HeartbeatAgeMs int64
	// TimeoutMs is the configured driver timeout.
	TimeoutMs int64
}

func (e *DriverTimeoutError) Error() string {
	return fmt.Sprintf("media driver inactive: heartbeat age %dms exceeds driver timeout %dms",
		e.HeartbeatAgeMs, e.TimeoutMs)
}

// ClientTimeoutError indicates the driver timed out this client (it stopped
// receiving our keepalives) and released the client's resources. The client
// is closed-equivalent: Offers return Closed and Add* calls fail. Mirrors
// Java's io.aeron.exceptions.ClientTimeoutException.
type ClientTimeoutError struct{}

func (e *ClientTimeoutError) Error() string {
	return "driver timed out this client (keepalives not received by driver); create a new client"
}

// ErrBroadcastLapped is reported to the error handler when the media driver
// overwrote broadcast messages before this client read them. Replies to the
// client's commands may have been lost. Java throws IllegalStateException
// ("unable to keep up with broadcast").
var ErrBroadcastLapped = errors.New("unable to keep up with the driver's broadcast: messages were lost")
