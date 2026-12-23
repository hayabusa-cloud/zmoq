// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package wire_test

import (
	"bytes"
	"math"
	"reflect"
	"testing"

	"code.hybscloud.com/zmoq/internal/wire"
)

func TestDeliveryTimeoutProperties(t *testing.T) {
	// Exercise both property sections. Type 11 wraps the immutable pairs.
	inner := wire.Append([]byte{6}, math.MaxUint64)
	for _, props := range [][]byte{
		nil, {2, 0}, {6, 0}, {2, 7, 4, 8},
		{6, 8, 5, 2, 2, 0},
		append([]byte{2, 0, 9, byte(len(inner))}, inner...),
	} {
		want := wire.TimeoutOverrides{}
		want.Object, want.HasObject = wire.Property(props, 2)
		want.Subgroup, want.HasSubgroup = wire.Property(props, 6)
		var got wire.TimeoutOverrides
		if !wire.ValidProperties(props, &got) || got != want {
			t.Fatalf("object %x: got %+v, want %+v", props, got, want)
		}
		if _, got, c := wire.TrackProperties(props); c != 0 || got != want.Timeouts {
			t.Fatalf("track %x: got %+v, code %v", props, got, c)
		}
		b := wire.AppendObject(nil, wire.Header{Size: 128, Properties: props}, true)
		got = wire.TimeoutOverrides{HasObject: true, HasSubgroup: true}
		for i := range b {
			if _, _, c := wire.ParseObjectWithTimeouts(b[:i], true, &got); c != wire.Short {
				t.Fatalf("prefix %x: code %v", b[:i], c)
			}
		}
		if _, n, c := wire.ParseObjectWithTimeouts(b, true, &got); c != 0 || n != len(b) || got != want {
			t.Fatalf("stream %x: got %+v, want %+v, code %v", props, got, want, c)
		}
	}
	// A repeated key across sections is still invalid.
	both := []byte{2, 1, 9, 2, 2, 2}
	if wire.ValidProperties(both, nil) {
		t.Fatal("duplicate timeout accepted")
	}
}

func TestPropertiesAndDetails(t *testing.T) {
	p := []byte{11, 4, 2, 95, 12, 42}
	if v, ok := wire.Property(p, 2); !ok || v != 95 {
		t.Fatal(v, ok)
	}
	if v, c := wire.TrackPriority(p); v != 42 || c != 0 {
		t.Fatal(v, c)
	}
	for _, v := range [][]byte{{11, 2, 11, 0}, {2, 0, 9, 2, 2, 0}, {48, 2}, {34, 0}} {
		if _, c := wire.TrackPriority(v); c == 0 {
			t.Error(v)
		}
	}
	d := &wire.Redirect{URI: "moqt://host/", Target: wire.Track{Namespace: []string{"s"}, Name: "v"}}
	for _, err := range []wire.Failure{{Code: 0x34, Retry: 200, Redirect: d}, {Code: 0x33, Unsupported: []uint64{0x4000, 0x4004}}} {
		_, body, _, c := wire.Frame(wire.AppendFailure(err))
		if c != 0 {
			t.Fatal(c)
		}
		if got, c := wire.ParseFailure(body, false, false); c != 0 || !reflect.DeepEqual(got, err) {
			t.Fatal(got, c)
		}
		if err.Redirect != nil {
			if _, c := wire.ParseFailure(body, true, false); c != wire.RoleViolation {
				t.Fatal(c)
			}
		}
	}
	if _, c := wire.ParseFailure([]byte{0x34, 0, 0}, false, false); c != wire.Malformed {
		t.Fatal(c)
	}
}
func TestFetchVectors(t *testing.T) {
	records := []struct {
		h    wire.Record
		want []byte
	}{
		{wire.Record{Location: wire.Location{Group: 3, Object: 4}, Subgroup: 7, Priority: 201, Size: 6}, []byte{31, 3, 7, 4, 201, 6}},
		{wire.Record{Location: wire.Location{Group: 3, Object: 5}, Subgroup: 8, Priority: 201, Size: 2}, []byte{2, 2}},
		{wire.Record{Location: wire.Location{Group: 3, Object: 7}, Marker: wire.Unknown}, []byte{0x81, 12, 0, 1}},
		{wire.Record{Location: wire.Location{Group: 3, Object: 11}, Subgroup: 8, Priority: 201, Properties: []byte{120, 1}}, []byte{37, 2, 2, 120, 1, 0}},
		{wire.Record{Location: wire.Location{Group: 3, Object: 11}, Marker: wire.EndGroup}, []byte{0x80, 0x80}},
		{wire.Record{Location: wire.Location{Group: 4, Object: 1}, Datagram: true, Priority: 201}, []byte{76, 0, 1, 0}},
		{wire.Record{Location: wire.Location{Group: 4, Object: 1}, Marker: wire.EndTrack}, []byte{0x80, 0x81}},
	}
	var cur wire.Cursor
	for _, v := range records {
		b, c := wire.AppendRecord(nil, cur, v.h)
		if c != 0 || !bytes.Equal(b, v.want) {
			t.Fatalf("%+v got %x %v", v.h, b, c)
		}
		for i := range b {
			_, n, c := wire.ParseRecord(b[:i], cur)
			if c != wire.Short || n <= i {
				t.Fatal(i, n, c)
			}
		}
		got, n, c := wire.ParseRecord(b, cur)
		if c != 0 || n != len(b) || !reflect.DeepEqual(got, v.h) {
			t.Fatalf("%x => %+v %d %v", b, got, n, c)
		}
		cur = cur.Next(got)
	}
	if _, _, c := wire.ParseRecord([]byte{0, 0}, cur); c != wire.MalformedObject {
		t.Fatal(c)
	}
}
func TestFetchOrdering(t *testing.T) {
	cur := wire.Cursor{Descending: true}
	for _, h := range []wire.Record{
		{Location: wire.Location{Group: math.MaxUint64, Object: 3}, Marker: wire.Gone},
		{Location: wire.Location{Group: 7, Object: 1}, Priority: 0},
		{Location: wire.Location{Group: 6, Object: 0}, Marker: wire.TimedOut},
		{Location: wire.Location{Group: 6, Object: math.MaxUint64}, Marker: wire.Missing},
		{Location: wire.Location{Group: 0, Object: 0}, Priority: 0},
	} {
		b, c := wire.AppendRecord(nil, cur, h)
		if c != 0 {
			t.Fatal(c)
		}
		got, _, c := wire.ParseRecord(b, cur)
		if c != 0 || !reflect.DeepEqual(h, got) {
			t.Fatal(got, c)
		}
		cur = cur.Next(got)
	}
	if _, _, c := wire.ParseRecord([]byte{12, 0, 0, 0}, cur); c != wire.Overflow {
		t.Fatal(c)
	}
	cur.Object = math.MaxUint64
	if _, _, c := wire.ParseRecord([]byte{0, 0}, cur); c != wire.Overflow {
		t.Fatal(c)
	}
	for _, b := range [][]byte{{0}, {12, 1, 2}, {0x80, 0x80}, {0x80, 0x82}, {29, 1, 2, 0, 0}} {
		if _, _, c := wire.ParseRecord(b, wire.Cursor{}); c != wire.MalformedObject {
			t.Fatalf("%x: %v", b, c)
		}
	}
}
func TestRequestFamilies(t *testing.T) {
	tr := wire.Track{Namespace: []string{"live"}, Name: "camera"}
	filters := wire.Filters{{Kind: 38, Set: 0, Ranges: []wire.Range{{Start: 1, End: 3}, {Start: 6, End: 10}}}, {Kind: 40, Set: 3, Property: 120, Ranges: []wire.Range{{Start: 10, End: math.MaxUint64}}}}
	p := wire.Params{Priority: 129, Descending: true, Filter: wire.Filter{Mode: 4, Start: wire.Location{Group: 1, Object: 2}, End: wire.Location{Group: 30, Object: 0}}, Tokens: &[]wire.Token{{Type: 3, Value: "abc"}, {Type: 5, Value: ""}}}
	for _, k := range []uint64{wire.Subscribe, wire.Publish, wire.Fetch, wire.SubscribeTracks, wire.TrackStatus, wire.SubscribeNamespace, wire.PublishNamespace, wire.RequestUpdate} {
		m := wire.Message{ID: 8, Params: p, Track: tr}
		switch k {
		case wire.Subscribe, wire.SubscribeTracks:
			m.Params.Fill = &wire.Params{Priority: 128, Filter: wire.Filter{Mode: 1, Start: wire.Location{Group: 1}}}
			m.Params.Filters = &filters
		case wire.Publish:
			m.Alias = 220
			m.Params.TracksID = new(uint64(0))
			m.Properties = []byte{14, 1}
		case wire.Fetch:
			m.Params.Filters = &filters
		case wire.RequestUpdate:
			m.Track = wire.Track{}
			m.Params.Descending = false
			m.Params.Paused = true
		default:
			m.Params = wire.Params{Priority: 128, Tokens: p.Tokens}
		}
		if k == wire.SubscribeNamespace || k == wire.SubscribeTracks || k == wire.PublishNamespace {
			m.Track.Name = ""
		}
		b := wire.AppendMessage(nil, k, m)
		for i := range b {
			if _, _, n, c := wire.Frame(b[:i]); c != wire.Short || n <= i {
				t.Fatalf("%d %d %d %v", k, i, n, c)
			}
		}
		typ, body, _, c := wire.Frame(b)
		if typ != k || c != 0 {
			t.Fatal(k, c)
		}
		decoded, c := wire.ParseMessage(k, wire.Subscribe, body)
		decoded.Present = 0
		if c != 0 || !reflect.DeepEqual(decoded, m) {
			t.Fatalf("%d %x %+v %v", k, b, decoded, c)
		}
	}
	if !filters.Match(0, 2, 0, false, nil, nil) || filters.Match(0, 4, 0, false, nil, nil) || !filters.Match(0, 4, 0, false, []byte{120, 80}, nil) {
		t.Fatal("filter sets")
	}
}

func TestTrackNameScope(t *testing.T) {
	for _, kind := range []uint64{wire.Subscribe, wire.Publish, wire.Fetch, wire.TrackStatus, wire.PublishSkipped} {
		m := wire.Message{Params: wire.Params{Priority: 128}}
		_, body, _, _ := wire.Frame(wire.AppendMessage(nil, kind, m))
		if _, c := wire.ParseMessage(kind, 0, body); c != wire.Protocol {
			t.Errorf("empty track name on %#x: %v", kind, c)
		}
	}
	for _, tc := range []struct {
		name      string
		namespace bool
		want      wire.Code
	}{
		{"", false, wire.Protocol}, {"\x00", false, 0},
		{"", true, 0}, {"\x00", true, wire.InvalidField},
	} {
		redirect := &wire.Redirect{Target: wire.Track{Name: tc.name}}
		_, body, _, _ := wire.Frame(wire.AppendFailure(wire.Failure{Code: 0x34, Redirect: redirect}))
		if _, c := wire.ParseFailure(body, false, tc.namespace); c != tc.want {
			t.Errorf("redirect name %q, namespace=%t: got %v, want %v", tc.name, tc.namespace, c, tc.want)
		}
	}
	// An omitted length is malformed even on a namespace redirect.
	if _, c := wire.ParseFailure([]byte{0x34, 0, 0, 1, 2, 0, 0}, false, true); c != wire.Malformed {
		t.Fatal(c)
	}
}

func TestBadRequestParameters(t *testing.T) {
	for _, tc := range []struct {
		k uint64
		b []byte
		c wire.Code
	}{
		{wire.Fetch, []byte{0, 0, 1, 'v', 1, 17, 0}, wire.InvalidParameter},
		{wire.Subscribe, []byte{0, 0, 1, 'v', 1, 33, 3, 0xff, 255, 255, 255, 255, 255, 255, 255, 255, 0, 1}, wire.Overflow},
		{wire.PublishNamespace, []byte{0, 0, 1, 32, 2}, wire.InvalidParameter},
		{wire.TrackStatus, []byte{0, 0, 1, 'v', 1, 3, 1, 3}, 0x16},
		{wire.RequestOK, []byte{0, 14, 1}, wire.InvalidField},
		{wire.Subscribe, []byte{0, 0, 1, 'v', 1, 35, 1, 35, 1}, wire.InvalidParameter},
	} {
		if _, c := wire.ParseMessage(tc.k, wire.Publish, tc.b); c != tc.c {
			t.Error(tc.k, c)
		}
	}
}
