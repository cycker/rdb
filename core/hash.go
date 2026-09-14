package core

import (
	"encoding/binary"
	"errors"

	"github.com/hdt3213/rdb/model"
)

/*
	if hlen <= ZIPMAP_VALUE_MAX_FREE
*/

func (dec *Decoder) readHashMap() (map[string][]byte, int, error) {
	size, _, err := dec.readLength()
	if err != nil {
		return nil, 0, err
	}

	realSize := size

	m := make(map[string][]byte)
	for i := 0; i < int(size); i++ {
		field, err := dec.readString()
		if err != nil {
			return nil, 0, err
		}
		value, err := dec.readString()
		if err != nil {
			return nil, 0, err
		}
		if dec.maxMember > 0 && i > dec.maxMember {
			continue
		}
		m[unsafeBytes2Str(field)] = value
	}
	return m, int(realSize), nil
}

func (dec *Decoder) readZipMapHash() (map[string][]byte, error) {
	buf, err := dec.readString()
	if err != nil {
		return nil, err
	}
	cursor := 0
	bLen, err := readByte(buf, &cursor)
	if err != nil {
		return nil, err
	}
	length := int(bLen)
	if bLen > 254 {
		//todo: scan once
		cursor0 := cursor // record current cursor
		length, err = countZipMapEntries(buf, &cursor)
		if err != nil {
			return nil, err
		}
		length /= 2
		cursor = cursor0 // recover cursor at begin position of first zip map entry
	}
	m := make(map[string][]byte)
	for i := 0; i < length; i++ {
		fieldB, err := readZipMapEntry(buf, &cursor, false)
		if err != nil {
			return nil, err
		}
		field := unsafeBytes2Str(fieldB)
		value, err := readZipMapEntry(buf, &cursor, true)
		if err != nil {
			return nil, err
		}
		m[field] = value
	}
	return m, nil
}

// return: len, free, error
func readZipMapEntryLen(buf []byte, cursor *int, readFree bool) (int, int, error) {
	b, err := readByte(buf, cursor)
	if err != nil {
		return 0, 0, err
	}
	switch b {
	case 253:
		bs, err := readBytes(buf, cursor, 5)
		if err != nil {
			return 0, 0, err
		}
		length := int(binary.BigEndian.Uint32(bs))
		free := int(bs[4])
		return length, free, nil
	case 254:
		return 0, 0, errors.New("illegal zip map item length")
	case 255:
		return -1, 0, nil
	default:
		var free byte
		if readFree {
			free, err = readByte(buf, cursor)
		}
		return int(b), int(free), err
	}
}

func readZipMapEntry(buf []byte, cursor *int, readFree bool) ([]byte, error) {
	length, free, err := readZipMapEntryLen(buf, cursor, readFree)
	if err != nil {
		return nil, err
	}
	if length == -1 {
		return nil, nil
	}
	value, err := readBytes(buf, cursor, length)
	if err != nil {
		return nil, err
	}
	*cursor += free // skip free bytes
	return value, nil
}

func countZipMapEntries(buf []byte, cursor *int) (int, error) {
	n := 0
	for {
		readFree := n%2 != 0
		length, free, err := readZipMapEntryLen(buf, cursor, readFree)
		if err != nil {
			return 0, err
		}
		if length == -1 {
			break
		}
		*cursor += length + free
		n++
	}
	*cursor = 0 // reset cursor
	return n, nil
}

func (dec *Decoder) readZipListHash() (map[string][]byte, *model.ZiplistDetail, error) {
	buf, err := dec.readString()
	if err != nil {
		return nil, nil, err
	}
	cursor := 0
	size := readZipListLength(buf, &cursor)
	m := make(map[string][]byte)
	for i := 0; i < size; i += 2 {
		key, err := dec.readZipListEntry(buf, &cursor)
		if err != nil {
			return nil, nil, err
		}
		val, err := dec.readZipListEntry(buf, &cursor)
		if err != nil {
			return nil, nil, err
		}
		m[unsafeBytes2Str(key)] = val
	}
	detail := &model.ZiplistDetail{
		RawStringSize: len(buf),
	}
	return m, detail, nil
}

func (dec *Decoder) readListPackHash() (map[string][]byte, *model.ListpackDetail, error) {
	buf, err := dec.readString()
	if err != nil {
		return nil, nil, err
	}
	cursor := 0
	size := readListPackLength(buf, &cursor)
	m := make(map[string][]byte)
	for i := 0; i < size; i += 2 {
		key, err := dec.readListPackEntryAsString(buf, &cursor)
		if err != nil {
			return nil, nil, err
		}
		val, err := dec.readListPackEntryAsString(buf, &cursor)
		if err != nil {
			return nil, nil, err
		}
		m[unsafeBytes2Str(key)] = val
	}
	detail := &model.ListpackDetail{
		RawStringSize: len(buf),
	}
	return m, detail, nil
}

// readHashListpackEx reads hash listpack ex format (Redis 7.4+)
// This format supports field expiration time
// Format: minExpire (from RDB stream as millisecond timestamp), then listpack with field1, value1, expire1, field2, value2, expire2, ...
func (dec *Decoder) readHashListpackEx(isPre bool) (map[string][]byte, *model.ListpackDetail, error) {
	// Read minExpire from RDB stream before reading listpack (as millisecond timestamp)
	// readHashListpackEx 需要读取 minExpire，但是 pre 版本不需要
	if !isPre {
		err := dec.readFull(dec.buffer)
		if err != nil {
			return nil, nil, err
		}
		minExpire := int64(binary.LittleEndian.Uint64(dec.buffer))
		_ = minExpire // minExpire is read but not used for now
	}

	buf, err := dec.readString()
	if err != nil {
		return nil, nil, err
	}
	cursor := 0
	size := readListPackLength(buf, &cursor)

	m := make(map[string][]byte)
	// In hash listpack ex format, entries are stored as: field1, value1, expire1, field2, value2, expire2, ...
	// Each field has three entries: field, value, expire
	count := 0
	for i := 0; i < size; i += 3 {
		count++
		key, err := dec.readListPackEntryAsString(buf, &cursor)
		if err != nil {
			return nil, nil, err
		}
		val, err := dec.readListPackEntryAsString(buf, &cursor)
		if err != nil {
			return nil, nil, err
		}
		// Read expire (can be assigned to _)
		_, err = dec.readListPackEntryAsInt(buf, &cursor)
		if err != nil {
			return nil, nil, err
		}
		m[unsafeBytes2Str(key)] = val
		if dec.maxMember > 0 && count > dec.maxMember {
			break
		}
	}
	detail := &model.ListpackDetail{
		RawStringSize: len(buf),
	}
	return m, detail, nil
}

// readHashMetadata reads hash metadata format (Redis 7.4+)
// This format supports field expiration time and uses hashtable encoding
// Format: minExpire (from RDB stream as millisecond timestamp, only for GA version),
//
//	then size, then field1, value1, expire1, field2, value2, expire2, ...
func (dec *Decoder) readHashMetadata(isPre bool) (map[string][]byte, *model.ListpackDetail, int, error) {
	// Read minExpire from RDB stream before reading hash entries (as millisecond timestamp)
	// readHashMetadata GA version needs to read minExpire, but pre version doesn't
	minExpire := int64(0)
	if !isPre {
		err := dec.readFull(dec.buffer)
		if err != nil {
			return nil, nil, 0, errors.New("readHashMetadata readFull minExpire: " + err.Error())
		}
		minExpire = int64(binary.LittleEndian.Uint64(dec.buffer))
	}

	// Read hash size
	size, _, err := dec.readLength()
	if err != nil {
		return nil, nil, 0, err
	}

	realSize := int(size)
	m := make(map[string][]byte)
	// In hash metadata format, entries are stored as: field1, value1, expire1, field2, value2, expire2, ...
	// Each field has three entries: field, value, expire
	for i := uint64(0); i < size; i++ {
		// Read expire (as millisecond timestamp, can be assigned to _)
		expire, _, err := dec.readLength()
		if err != nil {
			return nil, nil, 0, err
		}
		if !isPre {
			if expire != 0 {
				expire = uint64(minExpire) + expire - 1
			}
			_ = expire // expire is read but not used for now
		}
		field, err := dec.readString()
		if err != nil {
			return nil, nil, 0, err
		}
		value, err := dec.readString()
		if err != nil {
			return nil, nil, 0, err
		}

		if dec.maxMember > 0 && int(i) > dec.maxMember {
			continue
		}
		m[unsafeBytes2Str(field)] = value
	}

	// Hash metadata uses hashtable encoding, but we return ListpackDetail for consistency
	// The detail might be nil or contain minimal info since it's not listpack
	detail := &model.ListpackDetail{
		RawStringSize: 0, // Not applicable for hashtable
	}
	return m, detail, realSize, nil
}

// readHash2 reads Valkey 9 RDB_TYPE_HASH_2 (opcode 22).
// Format: len + for each entry: field, value, expiry_ms (8-byte little-endian int64).
// EXPIRY_NONE (-1) means the field has no TTL.
func (dec *Decoder) readHash2() (map[string][]byte, map[string]int64, int, error) {
	size, _, err := dec.readLength()
	if err != nil {
		return nil, nil, 0, err
	}
	realSize := int(size)
	m := make(map[string][]byte, size)
	var fieldExpire map[string]int64
	for i := uint64(0); i < size; i++ {
		field, err := dec.readString()
		if err != nil {
			return nil, nil, 0, err
		}
		value, err := dec.readString()
		if err != nil {
			return nil, nil, 0, err
		}
		err = dec.readFull(dec.buffer)
		if err != nil {
			return nil, nil, 0, err
		}
		expiry := int64(binary.LittleEndian.Uint64(dec.buffer))
		fieldStr := unsafeBytes2Str(field)
		if dec.maxMember > 0 && int(i) > dec.maxMember {
			continue
		}
		m[fieldStr] = value
		if expiry != hashFieldExpiryNone {
			if fieldExpire == nil {
				fieldExpire = make(map[string]int64)
			}
			fieldExpire[fieldStr] = expiry
		}
	}
	return m, fieldExpire, realSize, nil
}

func (enc *Encoder) WriteHashMapObject(key string, hash map[string][]byte, options ...interface{}) error {
	err := enc.beforeWriteObject(options...)
	if err != nil {
		return err
	}
	fieldExpire := fieldExpireFromOptions(options...)
	if enc.rdbVersion >= valkeyRDB80 && len(fieldExpire) > 0 {
		err = enc.writeHash2Encoding(key, hash, fieldExpire)
		if err != nil {
			return err
		}
		enc.state = writtenObjectState
		return nil
	}
	ok, err := enc.tryWriteZipListHashMap(key, hash, options...)
	if err != nil {
		return err
	}
	if !ok {
		err = enc.writeHashEncoding(key, hash, options...)
		if err != nil {
			return err
		}
	}
	enc.state = writtenObjectState
	return nil
}

// FieldExpireOption carries per-field absolute expiration timestamps in milliseconds.
type FieldExpireOption map[string]int64

// WithFieldExpire attaches per-field TTLs for Valkey 9 HASH_2 encoding.
func WithFieldExpire(fieldExpire map[string]int64) FieldExpireOption {
	return FieldExpireOption(fieldExpire)
}

func fieldExpireFromOptions(options ...interface{}) map[string]int64 {
	for _, opt := range options {
		if o, ok := opt.(FieldExpireOption); ok {
			return map[string]int64(o)
		}
	}
	return nil
}

// WriteHashMapObjectWithExpire writes a hash; when rdbVersion >= 80 and fieldExpire is non-empty,
// it encodes as HASH_2 with per-field millisecond expirations.
func (enc *Encoder) WriteHashMapObjectWithExpire(key string, hash map[string][]byte, fieldExpire map[string]int64, options ...interface{}) error {
	opts := options
	if len(fieldExpire) > 0 {
		opts = append(opts, WithFieldExpire(fieldExpire))
	}
	return enc.WriteHashMapObject(key, hash, opts...)
}

func (enc *Encoder) writeHashEncoding(key string, hash map[string][]byte, options ...interface{}) error {
	err := enc.write([]byte{typeHash})
	if err != nil {
		return err
	}
	err = enc.writeString(key)
	if err != nil {
		return err
	}
	err = enc.writeLength(uint64(len(hash)))
	if err != nil {
		return err
	}
	for field, value := range hash {
		err = enc.writeString(field)
		if err != nil {
			return err
		}
		err = enc.writeString(unsafeBytes2Str(value))
		if err != nil {
			return err
		}
	}
	return nil
}

// writeHash2Encoding writes Valkey 9 RDB_TYPE_HASH_2: len + field + value + expiry_ms(8 LE) per entry.
func (enc *Encoder) writeHash2Encoding(key string, hash map[string][]byte, fieldExpire map[string]int64) error {
	err := enc.write([]byte{typeHash2})
	if err != nil {
		return err
	}
	err = enc.writeString(key)
	if err != nil {
		return err
	}
	err = enc.writeLength(uint64(len(hash)))
	if err != nil {
		return err
	}
	for field, value := range hash {
		err = enc.writeString(field)
		if err != nil {
			return err
		}
		err = enc.writeString(unsafeBytes2Str(value))
		if err != nil {
			return err
		}
		expiry := hashFieldExpiryNone
		if fieldExpire != nil {
			if e, ok := fieldExpire[field]; ok {
				expiry = e
			}
		}
		binary.LittleEndian.PutUint64(enc.buffer, uint64(expiry))
		err = enc.write(enc.buffer)
		if err != nil {
			return err
		}
	}
	return nil
}

func (enc *Encoder) tryWriteZipListHashMap(key string, hash map[string][]byte, options ...interface{}) (bool, error) {
	if len(hash) > enc.hashZipListOpt.getMaxEntries() {
		return false, nil
	}
	maxValue := enc.hashZipListOpt.getMaxValue()
	for _, v := range hash {
		if len(v) > maxValue {
			return false, nil
		}
	}
	err := enc.write([]byte{typeHashZipList})
	if err != nil {
		return true, err
	}
	err = enc.writeString(key)
	if err != nil {
		return true, err
	}
	entries := make([]string, 0, len(hash)*2)
	for k, v := range hash {
		entries = append(entries, k, unsafeBytes2Str(v))
	}
	err = enc.writeZipList(entries)
	if err != nil {
		return true, err
	}
	return true, nil
}
