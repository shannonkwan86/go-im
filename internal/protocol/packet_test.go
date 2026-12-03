package protocol

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func TestPacketTypeWireValues(t *testing.T) {
	for _, tc := range []struct {
		typ  PacketType
		wire string
	}{
		{TypeAuth, "auth"}, {TypeChat, "chat"}, {TypeAck, "ack"}, {TypeSync, "sync"},
		{TypeKick, "kick"}, {TypePing, "ping"}, {TypePong, "pong"}, {TypeError, "error"},
	} {
		t.Run(tc.wire, func(t *testing.T) {
			wire := `{"type":"` + tc.wire + `"}`
			data, err := json.Marshal(Packet{Type: tc.typ})
			if err != nil || string(data) != wire {
				t.Fatalf("Marshal = %s, %v; want %s", data, err, wire)
			}
			var got Packet
			if err := json.Unmarshal([]byte(wire), &got); err != nil || got != (Packet{Type: tc.typ}) {
				t.Fatalf("Unmarshal = %+v, %v; want type %q and no optional fields", got, err, tc.typ)
			}
		})
	}
}

func TestPacketJSONFieldsAndIntegerBoundaries(t *testing.T) {
	want := Packet{
		Type: TypeChat, MsgID: "m-1", Seq: math.MaxUint64, From: "alice", To: "bob",
		GroupID: "g-1", Content: "你好\n\"quoted\" \\ text", LastSeq: 1<<53 + 1,
		Timestamp: math.MinInt64, Error: "details",
	}
	wire := `{"type":"chat","msg_id":"m-1","seq":18446744073709551615,"from":"alice","to":"bob","group_id":"g-1","content":"你好\n\"quoted\" \\ text","last_seq":9007199254740993,"timestamp":-9223372036854775808,"error":"details"}`
	data, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	var gotFields, wantFields map[string]json.RawMessage
	if err := json.Unmarshal(data, &gotFields); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(wire), &wantFields); err != nil {
		t.Fatal(err)
	}
	if len(gotFields) != len(wantFields) {
		t.Errorf("encoded fields = %s, want %s", data, wire)
	}
	for key, value := range wantFields {
		if string(gotFields[key]) != string(value) {
			t.Errorf("encoded %q = %s, want %s", key, gotFields[key], value)
		}
	}
	var got Packet
	if err := json.Unmarshal([]byte(wire), &got); err != nil || got != want {
		t.Fatalf("Unmarshal = %+v, %v; want %+v", got, err, want)
	}
}

func TestPacketJSONPayloadBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name string
		pkt  Packet
	}{
		{"zero packet", Packet{}},
		{"large content", Packet{Type: TypeChat, Content: strings.Repeat("好", 22_000), Timestamp: math.MaxInt64}},
		{"unknown type", Packet{Type: "future_type"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := json.Marshal(tc.pkt)
			if err != nil {
				t.Fatal(err)
			}
			if tc.pkt == (Packet{}) && string(data) != `{"type":""}` {
				t.Fatalf("zero packet JSON = %s", data)
			}
			var got Packet
			if err := json.Unmarshal(data, &got); err != nil || got != tc.pkt {
				t.Fatalf("round trip failed: error=%v, got type=%q, content bytes=%d, timestamp=%d", err, got.Type, len(got.Content), got.Timestamp)
			}
		})
	}
}

func TestPacketRejectsInvalidJSON(t *testing.T) {
	for _, wire := range []string{
		`{"type":`, `[]`, `{"type":7}`, `{"seq":-1}`, `{"seq":18446744073709551616}`,
		`{"last_seq":1.5}`, `{"timestamp":9223372036854775808}`, `{"content":{}}`,
	} {
		t.Run(wire, func(t *testing.T) {
			var pkt Packet
			if err := json.Unmarshal([]byte(wire), &pkt); err == nil {
				t.Fatalf("Unmarshal(%s) unexpectedly succeeded: %+v", wire, pkt)
			}
		})
	}
}
