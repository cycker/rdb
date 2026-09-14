package core

import (
	"bytes"
	"testing"
	"time"

	"github.com/hdt3213/rdb/model"
)

func TestCheckHeaderValkey80(t *testing.T) {
	buf := bytes.NewBuffer([]byte("VALKEY080"))
	// incomplete file after header is fine for checkHeader alone via NewDecoder+Parse empty
	dec := NewDecoder(buf)
	if err := dec.checkHeader(); err != nil {
		t.Fatalf("VALKEY080 should be accepted: %v", err)
	}
	if dec.magic != magicValkey || dec.rdbVersion != 80 {
		t.Fatalf("dialect want VALKEY/80 got %s/%d", dec.magic, dec.rdbVersion)
	}
}

func TestCheckHeaderRedis11(t *testing.T) {
	buf := bytes.NewBuffer([]byte("REDIS0011"))
	dec := NewDecoder(buf)
	if err := dec.checkHeader(); err != nil {
		t.Fatalf("REDIS0011 should be accepted: %v", err)
	}
	if dec.magic != magicRedis || dec.rdbVersion != 11 {
		t.Fatalf("dialect want REDIS/11 got %s/%d", dec.magic, dec.rdbVersion)
	}
}

func TestCheckHeaderRejectInvalidCombos(t *testing.T) {
	cases := []struct {
		name   string
		header string
	}{
		{"valkey with low version", "VALKEY011"},
		{"redis with valkey version", "REDIS0080"},
		{"unknown magic", "NOTRDB001"},
		{"foreign redis 13", "REDIS0013"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dec := NewDecoder(bytes.NewBuffer([]byte(tc.header)))
			if err := dec.checkHeader(); err == nil {
				t.Fatalf("expected error for header %q", tc.header)
			}
		})
	}
}

func TestValkey80Hash2RoundTrip(t *testing.T) {
	expireAt := time.Now().Add(time.Hour).UnixMilli()
	hash := map[string][]byte{
		"f1": []byte("v1"),
		"f2": []byte("v2"),
		"f3": []byte("v3"),
	}
	fieldExpire := map[string]int64{
		"f1": expireAt,
		// f2 has no TTL
		"f3": expireAt + 1000,
	}

	buf := bytes.NewBuffer(nil)
	enc := NewEncoder(buf).SetRDBVersion(80)
	if err := enc.WriteHeader(); err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(buf.Bytes(), []byte("VALKEY080")) {
		t.Fatalf("header want VALKEY080 got %q", buf.Bytes()[:9])
	}
	if err := enc.WriteAux("valkey-ver", "9.0.0"); err != nil {
		t.Fatal(err)
	}
	if err := enc.WriteDBHeader(0, 2, 0); err != nil {
		t.Fatal(err)
	}
	if err := enc.WriteStringObject("s1", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := enc.WriteHashMapObjectWithExpire("h1", hash, fieldExpire); err != nil {
		t.Fatal(err)
	}
	if err := enc.WriteEnd(); err != nil {
		t.Fatal(err)
	}

	var gotString *model.StringObject
	var gotHash *model.HashObject
	dec := NewDecoder(bytes.NewReader(buf.Bytes())).WithSpecialOpCode()
	err := dec.Parse(func(object model.RedisObject) bool {
		switch o := object.(type) {
		case *model.StringObject:
			gotString = o
		case *model.HashObject:
			gotHash = o
		}
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	if dec.magic != magicValkey || dec.rdbVersion != 80 {
		t.Fatalf("decoder dialect want VALKEY/80 got %s/%d", dec.magic, dec.rdbVersion)
	}
	if gotString == nil || string(gotString.Value) != "hello" {
		t.Fatalf("string object mismatch: %+v", gotString)
	}
	if gotHash == nil {
		t.Fatal("missing hash object")
	}
	if gotHash.GetEncoding() != model.Hash2Encoding {
		t.Fatalf("encoding want hash2 got %s", gotHash.GetEncoding())
	}
	if len(gotHash.Hash) != 3 {
		t.Fatalf("hash len want 3 got %d", len(gotHash.Hash))
	}
	for k, v := range hash {
		if !bytes.Equal(gotHash.Hash[k], v) {
			t.Fatalf("hash field %s value mismatch", k)
		}
	}
	if gotHash.FieldExpire["f1"] != expireAt {
		t.Fatalf("f1 expire want %d got %d", expireAt, gotHash.FieldExpire["f1"])
	}
	if gotHash.FieldExpire["f3"] != expireAt+1000 {
		t.Fatalf("f3 expire mismatch")
	}
	if _, ok := gotHash.FieldExpire["f2"]; ok {
		t.Fatal("f2 should not have field expire")
	}
}

func TestValkey80HashWithoutExpireUsesNormalHash(t *testing.T) {
	hash := map[string][]byte{"a": []byte("b")}
	buf := bytes.NewBuffer(nil)
	enc := NewEncoder(buf).SetRDBVersion(80).SetHashZipListOpt(1, 1) // force hashtable encoding
	if err := enc.WriteHeader(); err != nil {
		t.Fatal(err)
	}
	if err := enc.WriteDBHeader(0, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := enc.WriteHashMapObject("h", hash); err != nil {
		t.Fatal(err)
	}
	if err := enc.WriteEnd(); err != nil {
		t.Fatal(err)
	}
	var got *model.HashObject
	dec := NewDecoder(bytes.NewReader(buf.Bytes()))
	err := dec.Parse(func(object model.RedisObject) bool {
		if o, ok := object.(*model.HashObject); ok {
			got = o
		}
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || string(got.Hash["a"]) != "b" {
		t.Fatalf("unexpected hash: %+v", got)
	}
	if got.GetEncoding() == model.Hash2Encoding {
		t.Fatal("without field expire should not use hash2")
	}
}

func TestSlotImportSkipped(t *testing.T) {
	// Build minimal VALKEY080 RDB: header + SLOT_IMPORT + SELECTDB + string + EOF + crc
	buf := bytes.NewBuffer(nil)
	enc := NewEncoder(buf).SetRDBVersion(80)
	if err := enc.WriteHeader(); err != nil {
		t.Fatal(err)
	}
	// manually inject SLOT_IMPORT before DB content by writing after header
	// We need a custom buffer: rewrite using low-level after header state is awkward.
	// Instead craft bytes: VALKEY080 + opcode 243 + job_name + n + ranges + selectdb + string + eof
	raw := bytes.NewBuffer(nil)
	raw.WriteString("VALKEY080")
	raw.WriteByte(opCodeSlotImport)
	// write length-encoded string "jobname_______________________________" (pad to short)
	writeRawString := func(s string) {
		if len(s) < 63 {
			raw.WriteByte(byte(len(s)))
			raw.WriteString(s)
		}
	}
	writeRawString("abcdefghijklmnopqrstuvwxyzabcdefghijkl") // 40 bytes typical CLUSTER_NAMELEN
	raw.WriteByte(1) // one range
	raw.WriteByte(0) // start slot 0
	raw.WriteByte(10) // end slot 10
	raw.WriteByte(opCodeSelectDB)
	raw.WriteByte(0) // db 0
	raw.WriteByte(typeString)
	writeRawString("k")
	writeRawString("v")
	raw.WriteByte(opCodeEOF)
	// checksum 8 bytes (decoder may not strictly verify in all paths)
	crc := make([]byte, 8)
	raw.Write(crc)

	var gotKey string
	dec := NewDecoder(bytes.NewReader(raw.Bytes()))
	err := dec.Parse(func(object model.RedisObject) bool {
		if o, ok := object.(*model.StringObject); ok {
			gotKey = o.GetKey()
			if string(o.Value) != "v" {
				t.Errorf("value want v got %s", o.Value)
			}
		}
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	if gotKey != "k" {
		t.Fatalf("expected key k after skipping SLOT_IMPORT, got %q", gotKey)
	}
}

func TestOpcode22Redis12StillHashMetadata(t *testing.T) {
	// Ensure REDIS dialect with opcode 22 does NOT use HASH_2 path.
	// Craft a tiny Pre-GA metadata payload: size=1, expire(lenenc)=0, field, value
	raw := bytes.NewBuffer(nil)
	raw.WriteString("REDIS0012")
	raw.WriteByte(opCodeSelectDB)
	raw.WriteByte(0)
	raw.WriteByte(typeHashMetadataPreGa) // 22
	writeLenStr := func(s string) {
		raw.WriteByte(byte(len(s)))
		raw.WriteString(s)
	}
	writeLenStr("hk")
	raw.WriteByte(1) // size
	raw.WriteByte(0) // expire length-encoded 0 (pre-ga: absolute unused the same way)
	writeLenStr("f")
	writeLenStr("v")
	raw.WriteByte(opCodeEOF)
	raw.Write(make([]byte, 8))

	var got *model.HashObject
	dec := NewDecoder(bytes.NewReader(raw.Bytes()))
	err := dec.Parse(func(object model.RedisObject) bool {
		if o, ok := object.(*model.HashObject); ok {
			got = o
		}
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	if got == nil {
		t.Fatal("expected hash from Redis 7.4 metadata")
	}
	if got.GetEncoding() == model.Hash2Encoding {
		t.Fatal("REDIS0012 opcode 22 must not be treated as HASH_2")
	}
	if string(got.Hash["f"]) != "v" {
		t.Fatalf("hash value mismatch: %v", got.Hash)
	}
}

func TestWriteHeaderWith(t *testing.T) {
	buf := bytes.NewBuffer(nil)
	enc := NewEncoder(buf)
	if err := enc.WriteHeaderWith(magicValkey, 80); err != nil {
		t.Fatal(err)
	}
	if got := string(buf.Bytes()[:9]); got != "VALKEY080" {
		t.Fatalf("got %q", got)
	}
}
