package aergo

import "time"

// Counter metadata layout (per counter).
const (
	CounterStateOffset        = 0
	CounterTypeIdOffset       = 4
	CounterFreeDeadlineOffset = 8
	CounterKeyOffset          = 16
	CounterKeyRegIdOffset     = 0 // HeartbeatTimestamp.REGISTRATION_ID_OFFSET = 0
	CounterLabelOffset        = 128
	CounterFullLabelLength    = 384
	CounterMetadataLength     = CounterLabelOffset + CounterFullLabelLength // 512
	CounterValueLength        = CacheLineLength * 2                         // 128

	CounterRecordAllocated = 1
	CounterRecordUnused    = 0

	// AeronCounters.DRIVER_HEARTBEAT_TYPE_ID: per-client heartbeat counters
	// keyed by registration id. The driver has no heartbeat counter of its
	// own -- its liveness signal is the to-driver ring buffer's
	// consumer-heartbeat trailer field (see MappedCnc.DriverHeartbeat).
	HeartbeatTypeID = 11
)

// FindHeartbeatCounter scans the counter metadata buffer for the heartbeat
// counter allocated by the driver for the given clientID.
// Returns the counter ID, or -1 if not found.
func FindHeartbeatCounter(metaBuf, valuesBuf *AtomicBuffer, clientID int64) int32 {
	maxCounterId := (valuesBuf.Capacity() / CounterValueLength) - 1

	for counterId := int32(0); counterId <= maxCounterId; counterId++ {
		metaOffset := counterId * CounterMetadataLength
		if metaOffset+CounterMetadataLength > metaBuf.Capacity() {
			break
		}

		state := metaBuf.GetInt32Volatile(metaOffset + CounterStateOffset)
		if state == CounterRecordUnused {
			break
		}
		if state != CounterRecordAllocated {
			continue
		}

		typeId := metaBuf.GetInt32(metaOffset + CounterTypeIdOffset)
		if typeId != HeartbeatTypeID {
			continue
		}

		regId := metaBuf.GetInt64(metaOffset + CounterKeyOffset + CounterKeyRegIdOffset)
		if regId == clientID {
			return counterId
		}
	}
	return -1
}

// UpdateHeartbeatCounter writes the current time (ms) to the heartbeat counter value.
func UpdateHeartbeatCounter(valuesBuf *AtomicBuffer, counterId int32) {
	offset := counterId * CounterValueLength
	valuesBuf.PutInt64Ordered(offset, time.Now().UnixMilli())
}

const (
	// LocalSocketAddressStatusTypeID is AeronCounters.DRIVER_LOCAL_SOCKET_ADDRESS_STATUS_TYPE_ID.
	// Its key is: int32 channel status counter id, int32 address length, then
	// the "host:port" bytes the channel endpoint is bound to.
	LocalSocketAddressStatusTypeID = 14

	// ChannelEndpointStatusActive is ChannelEndpointStatus.ACTIVE: the value of
	// a channel status counter once the endpoint is open.
	ChannelEndpointStatusActive int64 = 1
)

// ChannelStatus reads the status counter with the given id (a publication's or
// subscription's channel status indicator id).
func ChannelStatus(valuesBuf *AtomicBuffer, counterID int32) int64 {
	offset := counterID * CounterValueLength
	if counterID < 0 || offset+CounterValueLength > valuesBuf.Capacity() {
		return -1
	}
	return valuesBuf.GetInt64Volatile(offset)
}

// FindLocalSocketAddresses returns the "host:port" local socket addresses bound
// for a channel endpoint, as Java's LocalSocketAddressStatus.findAddresses
// does: one entry for each active local-socket-address counter whose key names
// channelStatusID. It is how a client learns the port an endpoint=host:0
// channel was given.
func FindLocalSocketAddresses(metaBuf, valuesBuf *AtomicBuffer, channelStatusID int32) []string {
	if ChannelStatus(valuesBuf, channelStatusID) != ChannelEndpointStatusActive {
		return nil
	}
	var addrs []string
	maxCounterID := (valuesBuf.Capacity() / CounterValueLength) - 1
	for id := int32(0); id <= maxCounterID; id++ {
		metaOffset := id * CounterMetadataLength
		if metaOffset+CounterMetadataLength > metaBuf.Capacity() {
			break
		}
		state := metaBuf.GetInt32Volatile(metaOffset + CounterStateOffset)
		if state == CounterRecordUnused {
			break
		}
		if state != CounterRecordAllocated ||
			metaBuf.GetInt32(metaOffset+CounterTypeIdOffset) != LocalSocketAddressStatusTypeID {
			continue
		}
		key := metaOffset + CounterKeyOffset
		if metaBuf.GetInt32(key) != channelStatusID ||
			ChannelStatus(valuesBuf, id) != ChannelEndpointStatusActive {
			continue
		}
		n := metaBuf.GetInt32(key + 4)
		if n <= 0 || n > CounterLabelOffset-CounterKeyOffset-8 {
			continue
		}
		dst := make([]byte, n)
		metaBuf.GetBytes(key+8, dst)
		addrs = append(addrs, string(dst))
	}
	return addrs
}
