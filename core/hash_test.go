package core

import (
	"bytes"
	"math/rand"
	"testing"

	"github.com/hdt3213/rdb/model"
)

func TestHashEncoding(t *testing.T) {
	mapMap := map[string]map[string][]byte{
		"a": {
			"a": []byte("foo bar"),
		},
		"1": {
			"233": []byte("114514"),
		},
		"2": {
			"n": []byte(RandString(128)),
			"o": []byte(RandString(128)),
		},
		"001": {
			"007": []byte(RandString(128)),
		},
		"000": {
			"0x11": []byte(RandString(128)),
		},
	}
	m := make(map[string][]byte)
	for i := 0; i < 1024; i++ {
		m[RandString(rand.Intn(32))] = []byte(RandString(rand.Intn(128)))
	}
	mapMap["large"] = m
	buf := bytes.NewBuffer(nil)
	enc := NewEncoder(buf).SetHashZipListOpt(64, 64)
	err := enc.WriteHeader()
	if err != nil {
		t.Error(err)
		return
	}
	err = enc.WriteDBHeader(0, uint64(len(mapMap)), 0)
	if err != nil {
		t.Error(err)
		return
	}
	for k, v := range mapMap {
		err = enc.WriteHashMapObject(k, v)
		if err != nil {
			t.Error(err)
			return
		}
	}
	err = enc.WriteEnd()
	if err != nil {
		t.Error(err)
		return
	}
	dec := NewDecoder(buf)
	err = dec.Parse(func(object model.RedisObject) bool {
		switch o := object.(type) {
		case *model.HashObject:
			expect := mapMap[o.GetKey()]
			if len(expect) != o.GetElemCount() {
				t.Errorf("hash %s has wrong element count", o.GetKey())
				return true
			}
			for field, expectV := range expect {
				actualV := o.Hash[field]
				if !bytes.Equal(expectV, actualV) {
					t.Errorf("hash %s has element at field %s", o.GetKey(), field)
					return true
				}
			}
		}
		return true
	})
	if err != nil {
		t.Error(err)
	}
}

func TestMaxLoadMemberKeepsExactlyN(t *testing.T) {
	hash := map[string][]byte{
		"a": []byte("1"),
		"b": []byte("2"),
		"c": []byte("3"),
	}
	buf := bytes.NewBuffer(nil)
	enc := NewEncoder(buf).SetHashZipListOpt(1, 1) // force hashtable hash encoding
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
	dec := NewDecoder(bytes.NewReader(buf.Bytes())).WithMaxLoadMember(1)
	if err := dec.Parse(func(object model.RedisObject) bool {
		if o, ok := object.(*model.HashObject); ok {
			got = o
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if got == nil {
		t.Fatal("missing hash")
	}
	if got.GetElemCount() != 1 {
		t.Fatalf("LoadMember/elem want 1 got %d hash=%v", got.GetElemCount(), got.Hash)
	}
	if got.RealMember != 3 {
		t.Fatalf("RealMember want 3 got %d", got.RealMember)
	}
}
