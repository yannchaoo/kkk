package envelope

import (
	"bytes"
	"testing"
)

func TestEnvelopeRoundTrip(t *testing.T) {
	e := &Envelope{
		Kind:      KindCall,
		SrcID:     1,
		DstID:     2,
		Route:     3,
		Seq:       4,
		UID:       5,
		Payload:   []byte("hello"),
		ReplyCode: CodeOK,
		TraceID:   6,
	}

	data, err := e.Encode()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	got, err := DecodeEnvelope(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}

	if got.Kind != e.Kind || got.SrcID != e.SrcID || got.DstID != e.DstID ||
		got.Route != e.Route || got.Seq != e.Seq || got.UID != e.UID ||
		got.ReplyCode != e.ReplyCode || got.TraceID != e.TraceID {
		t.Fatalf("field mismatch: got=%+v want=%+v", got, e)
	}
	if !bytes.Equal(got.Payload, e.Payload) {
		t.Fatalf("payload mismatch: got=%q want=%q", got.Payload, e.Payload)
	}
}
