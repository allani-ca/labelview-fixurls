package origin

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/bluesky-social/indigo/api/atproto"
	"github.com/coder/websocket"
	"github.com/fxamacker/cbor/v2"
)

const websocketBinary = websocket.MessageBinary

func websocketDial(ctx context.Context, client *http.Client, rawURL string) (*websocket.Conn, *http.Response, error) {
	return websocket.Dial(ctx, rawURL, &websocket.DialOptions{HTTPClient: client})
}

// originMessage is one decoded #labels message from a labeler's
// subscribeLabels stream.
type originMessage struct {
	Seq       int64
	Labels    []*atproto.LabelDefs_Label
	RawLabels [][]byte
	// RejectReason, when non-empty, marks a message that is sequenced but
	// whose labels could not all be decoded.
	rejectReason string
}

type originInfo struct {
	Name    string `cbor:"name"`
	Message string `cbor:"message"`
}

type originError struct {
	Code    string `cbor:"error"`
	Message string `cbor:"message"`
}

func (err *originError) Error() string {
	return fmt.Sprintf("%s: %s", err.Code, err.Message)
}

type originHeader struct {
	Operation int    `cbor:"op"`
	Type      string `cbor:"t"`
}

// decodeOriginFrame parses one subscribeLabels message. A non-empty unknown
// return marks a structurally fine message of an unknown extension kind that
// the consumer ignores safely.
func decodeOriginFrame(data []byte) (message *originMessage, info *originInfo, unknown string, err error) {
	var header originHeader
	body, err := cbor.UnmarshalFirst(data, &header)
	if err != nil {
		return nil, nil, "", fmt.Errorf("decode origin frame header: %w", err)
	}
	if header.Operation == -1 {
		var frame originError
		if err := cbor.Unmarshal(body, &frame); err != nil {
			return nil, nil, "", fmt.Errorf("decode origin error frame: %w", err)
		}
		return nil, nil, "", &frame
	}
	if header.Operation != 1 {
		return nil, nil, fmt.Sprintf("op %d", header.Operation), nil
	}
	switch header.Type {
	case "#labels":
		message, err := decodeLabelsMessage(body)
		return message, nil, "", err
	case "#info":
		var notice originInfo
		if err := cbor.Unmarshal(body, &notice); err != nil {
			return nil, nil, "", fmt.Errorf("decode origin info frame: %w", err)
		}
		return nil, &notice, "", nil
	default:
		return nil, nil, header.Type, nil
	}
}

func decodeLabelsMessage(body []byte) (*originMessage, error) {
	var wire struct {
		Seq    int64             `cbor:"seq"`
		Labels []cbor.RawMessage `cbor:"labels"`
	}
	if err := cbor.Unmarshal(body, &wire); err != nil {
		return nil, fmt.Errorf("decode origin labels message: %w", err)
	}
	if wire.Seq <= 0 {
		return nil, errors.New("origin labels message is missing a sequence number")
	}
	if wire.Labels == nil {
		return nil, errors.New("origin labels message is missing the labels array")
	}
	message := &originMessage{
		Seq:       wire.Seq,
		Labels:    make([]*atproto.LabelDefs_Label, 0, len(wire.Labels)),
		RawLabels: make([][]byte, len(wire.Labels)),
	}
	for i, raw := range wire.Labels {
		var label atproto.LabelDefs_Label
		if err := label.UnmarshalCBOR(bytes.NewReader(raw)); err != nil {
			message.rejectReason = fmt.Sprintf("UndecodableLabel: label %d in origin message %d: %v",
				i, wire.Seq, err)
			return message, nil
		}
		message.RawLabels[i] = raw
		message.Labels = append(message.Labels, &label)
	}
	return message, nil
}
