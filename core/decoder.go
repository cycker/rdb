// Package core is RDB core core
package core

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/hdt3213/rdb/memprofiler"
	"github.com/hdt3213/rdb/model"
)

// Decoder is an instance of rdb parsing process
type Decoder struct {
	input     *bufio.Reader
	readCount int
	buffer    []byte

	withSpecialOpCode bool
	withSpecialTypes  map[string]ModuleTypeHandleFunc
	maxMember         int

	// 最近成功解析的 record 历史，崩溃时打印出来用于定位错位源头
	recentRecords    [8]recentRecord
	recentRecordsIdx int
}

type recentRecord struct {
	offset int
	flag   byte
	dbIdx  int
	key    string
	endAt  int // 该 record 解析完后 stream 位置
}

// NewDecoder creates a new RDB decoder
func NewDecoder(reader io.Reader) *Decoder {
	parser := new(Decoder)
	parser.input = bufio.NewReader(reader)
	parser.buffer = make([]byte, 8)
	parser.withSpecialTypes = make(map[string]ModuleTypeHandleFunc)
	parser.maxMember = 0
	return parser
}

func (dec *Decoder) SetMaxLoadMember(maxMember int) {
	if maxMember < 0 {
		panic("maxMember must be greater than 0")
	}
	dec.maxMember = maxMember
}

// WithMaxLoadMember enables returning model.AuxObject to callback
func (dec *Decoder) WithMaxLoadMember(maxMember int) *Decoder {
	dec.SetMaxLoadMember(maxMember)
	return dec
}

// WithSpecialOpCode enables returning model.AuxObject to callback
func (dec *Decoder) WithSpecialOpCode() *Decoder {
	dec.withSpecialOpCode = true
	return dec
}

// WithSpecialType enables returning redis module data structure to callback
func (dec *Decoder) WithSpecialType(moduleType string, f ModuleTypeHandleFunc) *Decoder {
	dec.withSpecialTypes[moduleType] = f
	return dec
}

var magicNumber = []byte("REDIS")

const (
	minVersion = 1
	maxVersion = 12
)

const (
	opCodeModuleAux       = 247 /* Module auxiliary data. */
	opCodeIdle            = 248 /* LRU idle time. */
	opCodeFreq            = 249 /* LFU frequency. */
	opCodeAux             = 250 /* RDB aux field. */
	opCodeResizeDB        = 251 /* Hash table resize hint. */
	opCodeExpireTimeMs    = 252 /* Expire time in milliseconds. */
	opCodeExpireTime      = 253 /* Old expire time in seconds. */
	opCodeSelectDB        = 254 /* DB number of the following keys. */
	opCodeEOF             = 255
	opCodeTransInfo       = 200 // 0xc8 是2.8.17自研版迁移后留下来的一个特殊的opCode
	opCodeLockingKey      = 201 // 0xc9 是2.8.17自研版迁移后留下来的一个特殊的opCode
	opCodeFunction2       = 245 // function library data
	opCodeFunction2_PREGA = 246 // 0xcc 是2.8.17自研版迁移后留下来的一个特殊的opCode
	opCodeSlotInfo        = 244 // slot info
)

const (
	typeString = iota
	typeList
	typeSet
	typeZset
	typeHash
	typeZset2 /* ZSET version 2 with doubles stored in binary. */
	typeModule
	typeModule2 // Module value parser should be registered with Decoder.WithSpecialType
	_
	typeHashZipMap
	typeListZipList
	typeSetIntSet
	typeZsetZipList
	typeHashZipList
	typeListQuickList
	typeStreamListPacks
	typeHashListPack
	typeZsetListPack
	typeListQuickList2
	typeStreamListPacks2
	typeSetListPack
	typeStreamListPacks3
	typeHashMetadataPreGa // 22 added in 7.4
	typeHashListpackExPre // 23 added in 7.4
	typeHashMetadata      // 24 added in 7.4
	typeHashListpackEx    // 25 added in 7.4
)

var encodingMap = map[int]string{
	typeString:           model.StringEncoding,
	typeList:             model.ListEncoding,
	typeSet:              model.SetEncoding,
	typeZset:             model.ZSetEncoding,
	typeHash:             model.HashEncoding,
	typeZset2:            model.ZSet2Encoding,
	typeHashZipMap:       model.ZipMapEncoding,
	typeListZipList:      model.ZipListEncoding,
	typeSetIntSet:        model.IntSetEncoding,
	typeZsetZipList:      model.ZipListEncoding,
	typeHashZipList:      model.ZipListEncoding,
	typeListQuickList:    model.QuickListEncoding,
	typeStreamListPacks:  model.ListPackEncoding,
	typeStreamListPacks2: model.ListPackEncoding,
	typeHashListPack:     model.ListPackEncoding,
	typeZsetListPack:     model.ListPackEncoding,
	typeListQuickList2:   model.QuickList2Encoding,
	typeSetListPack:      model.ListPackEncoding,
}

// checkHeader checks whether input has valid RDB file header
func (dec *Decoder) checkHeader() error {
	header := make([]byte, 9)
	err := dec.readFull(header)
	if err == io.EOF {
		return errors.New("empty file")
	}
	if err != nil {
		return fmt.Errorf("io error: %v", err)
	}
	if !bytes.Equal(header[0:5], magicNumber) {
		return errors.New("file is not a RDB file")
	}
	version, err := strconv.Atoi(string(header[5:]))
	if err != nil {
		return fmt.Errorf("%s is not valid version number", string(header[5:]))
	}
	if version < minVersion || version > maxVersion {
		return fmt.Errorf("cannot parse version: %d", version)
	}
	return nil
}

func (dec *Decoder) readObject(flag byte, base *model.BaseObject) (model.RedisObject, error) {
	base.Encoding = encodingMap[int(flag)]
	switch flag {
	case typeString:
		bs, err := dec.readString()
		if err != nil {
			return nil, err
		}
		return &model.StringObject{
			BaseObject: base,
			Value:      bs,
		}, nil
	case typeList:
		list, realSize, err := dec.readList()
		if err != nil {
			return nil, err
		}
		base.RealMember = realSize
		base.LoadMember = len(list)
		return &model.ListObject{
			BaseObject: base,
			Values:     list,
		}, nil
	case typeSet:
		set, realSize, err := dec.readSet()
		if err != nil {
			return nil, err
		}
		base.RealMember = realSize
		base.LoadMember = len(set)
		return &model.SetObject{
			BaseObject: base,
			Members:    set,
		}, nil
	case typeSetIntSet:
		set, extra, err := dec.readIntSet()
		if err != nil {
			return nil, err
		}
		base.Extra = extra
		return &model.SetObject{
			BaseObject: base,
			Members:    set,
		}, nil
	case typeHash:
		hash, realSize, err := dec.readHashMap()
		if err != nil {
			return nil, err
		}
		base.RealMember = realSize
		base.LoadMember = len(hash)
		return &model.HashObject{
			BaseObject: base,
			Hash:       hash,
		}, nil
	case typeListZipList:
		list, err := dec.readZipList()
		if err != nil {
			return nil, err
		}
		return &model.ListObject{
			BaseObject: base,
			Values:     list,
		}, nil
	case typeListQuickList:
		list, extra, err := dec.readQuickList()
		if err != nil {
			return nil, err
		}
		base.Extra = extra
		return &model.ListObject{
			BaseObject: base,
			Values:     list,
		}, nil
	case typeListQuickList2:
		list, extra, err := dec.readQuickList2()
		if err != nil {
			return nil, err
		}
		base.Extra = extra
		return &model.ListObject{
			BaseObject: base,
			Values:     list,
		}, nil
	case typeHashZipMap:
		m, err := dec.readZipMapHash()
		if err != nil {
			return nil, err
		}
		return &model.HashObject{
			BaseObject: base,
			Hash:       m,
		}, nil
	case typeHashZipList:
		m, extra, err := dec.readZipListHash()
		if err != nil {
			return nil, err
		}
		base.Extra = extra
		return &model.HashObject{
			BaseObject: base,
			Hash:       m,
		}, nil
	case typeHashListPack:
		m, extra, err := dec.readListPackHash()
		if err != nil {
			return nil, err
		}
		base.Extra = extra
		return &model.HashObject{
			BaseObject: base,
			Hash:       m,
		}, nil
	case typeZset:
		entries, realSize, err := dec.readZSet(false)
		if err != nil {
			return nil, err
		}
		base.RealMember = realSize
		base.LoadMember = len(entries)
		return &model.ZSetObject{
			BaseObject: base,
			Entries:    entries,
		}, nil
	case typeZset2:
		entries, realSize, err := dec.readZSet(true)
		base.RealMember = realSize
		base.LoadMember = len(entries)
		if err != nil {
			return nil, err
		}
		return &model.ZSetObject{
			BaseObject: base,
			Entries:    entries,
		}, nil
	case typeZsetZipList:
		entries, extra, err := dec.readZipListZSet()
		if err != nil {
			return nil, err
		}
		base.Extra = extra
		return &model.ZSetObject{
			BaseObject: base,
			Entries:    entries,
		}, nil
	case typeZsetListPack:
		entries, extra, err := dec.readListPackZSet()
		if err != nil {
			return nil, err
		}
		base.Extra = extra
		return &model.ZSetObject{
			BaseObject: base,
			Entries:    entries,
		}, nil
	case typeStreamListPacks, typeStreamListPacks2, typeStreamListPacks3:
		var version uint = 1
		if flag == typeStreamListPacks2 {
			version = 2
		} else if flag == typeStreamListPacks3 {
			version = 3
		}
		stream, err := dec.readStreamListPacks(version)
		if err != nil {
			return nil, err
		}
		stream.BaseObject = base
		return stream, nil
	case typeModule2:
		moduleType, val, err := dec.readModuleType()
		if err != nil {
			return nil, err
		}
		return &model.ModuleTypeObject{
			BaseObject: base,
			ModuleType: moduleType,
			Value:      val,
		}, nil
	case typeSetListPack:
		set, extra, err := dec.readListPackSet()
		if err != nil {
			return nil, err
		}
		base.Extra = extra
		return &model.SetObject{
			BaseObject: base,
			Members:    set,
		}, nil
	case typeHashListpackEx:
		// Listpack 成员数量一般较小，全部解析，不限制数量
		m, extra, err := dec.readHashListpackEx(false)
		if err != nil {
			return nil, err
		}
		base.Extra = extra
		return &model.HashObject{
			BaseObject: base,
			Hash:       m,
		}, nil
	case typeHashMetadata:
		m, extra, realSize, err := dec.readHashMetadata(false)
		if err != nil {
			return nil, err
		}
		base.RealMember = realSize
		base.LoadMember = len(m)
		base.Extra = extra
		return &model.HashObject{
			BaseObject: base,
			Hash:       m,
		}, nil
	case typeHashMetadataPreGa:
		//fmt.Printf("typeHashMetadataPreGa start\n")
		m, extra, realSize, err := dec.readHashMetadata(true)
		if err != nil {
			return nil, err
		}
		base.RealMember = realSize
		base.LoadMember = len(m)
		base.Extra = extra
		return &model.HashObject{
			BaseObject: base,
			Hash:       m,
		}, nil
	case typeHashListpackExPre:
		// typeHashListpackExPre is the same as typeHashListpackEx, but with pre version
		//fmt.Printf("typeHashListpackExPre start\n")
		m, extra, err := dec.readHashListpackEx(true)
		if err != nil {
			return nil, err
		}
		base.Extra = extra
		return &model.HashObject{
			BaseObject: base,
			Hash:       m,
		}, nil
	}
	return nil, fmt.Errorf("unknown type flag: 0x%02x (%d)", flag, flag)
}

func (dec *Decoder) parse(cb func(object model.RedisObject) bool) error {
	var dbIndex int
	var expireMs int64
	var idleTimeMs *uint64

	for {
		b, err := dec.readByte()
		if err != nil {
			return err
		}
		flagOffset := dec.readCount - 1 // 当前 b 在文件中的字节偏移
		if b == opCodeEOF {
			break
		} else if b == opCodeSelectDB {
			dbIndex64, _, err := dec.readLength()
			if err != nil {
				return err
			}
			dbIndex = int(dbIndex64)
			continue
		} else if b == opCodeExpireTime {
			err = dec.readFull(dec.buffer[:4])
			if err != nil {
				return err
			}
			expireMs = int64(binary.LittleEndian.Uint32(dec.buffer)) * 1000
			continue
		} else if b == opCodeExpireTimeMs {
			err = dec.readFull(dec.buffer)
			if err != nil {
				return err
			}
			expireMs = int64(binary.LittleEndian.Uint64(dec.buffer))
			continue
		} else if b == opCodeResizeDB {
			keyCount, _, err := dec.readLength()
			if err != nil {
				return err
			}
			ttlCount, _, err := dec.readLength()
			if err != nil {
				err = errors.New("Parse Aux value failed: " + err.Error())
				break
			}
			if dec.withSpecialOpCode {
				obj := &model.DBSizeObject{
					BaseObject: &model.BaseObject{},
				}
				obj.DB = dbIndex
				obj.KeyCount = keyCount
				obj.TTLCount = ttlCount
				tbc := cb(obj)
				if !tbc {
					break
				}
			}
			continue
		} else if b == opCodeAux {
			key, err := dec.readString()
			if err != nil {
				return err
			}
			value, err := dec.readString()
			if err != nil {
				err = errors.New("Parse Aux value failed: " + err.Error())
				break
			}
			if dec.withSpecialOpCode {
				obj := &model.AuxObject{
					BaseObject: &model.BaseObject{},
				}
				obj.Key = unsafeBytes2Str(key)
				obj.Value = unsafeBytes2Str(value)
				tbc := cb(obj)
				if !tbc {
					break
				}
			}
			continue
		} else if b == opCodeFreq {
			_, err = dec.readByte()
			if err != nil {
				return err
			}
			continue
		} else if b == opCodeIdle {
			var v uint64
			v, _, err = dec.readLength()
			if err != nil {
				return err
			}
			idleTimeMs = &v
			continue
		} else if b == opCodeTransInfo {
			// fmt.Printf("opCodeTransInfo start\n")
			_, err = dec.readString()
			if err != nil {
				// fmt.Printf("opCodeTransInfo readString err\n")
				return err
			}
			// fmt.Printf("opCodeTransInfo readString return %s %v\n", xx, err)
			// fmt.Printf("opCodeTransInfo end\n")
			continue
		} else if b == opCodeLockingKey {
			fmt.Printf("opCodeLockingKey error\n")
			continue
		} else if b == opCodeModuleAux {
			_, _, err = dec.readModuleType()
			if err != nil {
				return err
			}
			continue
		} else if b == opCodeFunction2 {
			// fmt.Printf("opCodeFunction2 error\n")
			// function library data
			_, err = dec.readString()
			if err != nil {
				return err
			}
			continue
		} else if b == opCodeSlotInfo {
			// RDB_OPCODE_SLOT_INFO (Redis 7.4+, cluster mode) 格式：
			//   slot_id, slot_size, expires_slot_size —— 都是 length-encoded
			// 见 redis 源码 rdb.c rdbSaveDb / load 端 RDB_OPCODE_SLOT_INFO 分支。
			// 之前实现按单个 string 读会少消耗两个 length-encoded 值，造成后续错位。
			if _, _, err = dec.readLength(); err != nil {
				return err
			}
			if _, _, err = dec.readLength(); err != nil {
				return err
			}
			if _, _, err = dec.readLength(); err != nil {
				return err
			}
			continue
		}
		key, err := dec.readString()
		if err != nil {
			return err
		}
		base := &model.BaseObject{
			DB:  dbIndex,
			Key: unsafeBytes2Str(key),
		}
		if expireMs > 0 {
			expiration := time.Unix(expireMs/1000, 0)
			base.Expiration = &expiration
			expireMs = 0 // reset expire ms
		}

		base.IdleTime = idleTimeMs
		obj, err := dec.readObject(b, base)
		if err != nil {
			return fmt.Errorf("readObject failed at flagOffset=%d (0x%x), db=%d, key=%q, recentRecords=%s: %w",
				flagOffset, flagOffset, dbIndex, base.Key, dec.formatRecentRecords(), err)
		}
		dec.pushRecent(flagOffset, b, dbIndex, base.Key)
		base.Size = memprofiler.SizeOfObject(obj)
		base.Type = obj.GetType()
		tbc := cb(obj)
		if !tbc {
			break
		}
	}
	// read crc64 at the end
	_ = dec.readFull(dec.buffer)
	return nil
}

// Parse parses rdb and callback
// cb returns true to continue, returns false to stop the iteration
func (dec *Decoder) Parse(cb func(object model.RedisObject) bool) (err error) {
	defer func() {
		if err2 := recover(); err2 != nil {
			err = fmt.Errorf("panic: %v", err2)
		}
	}()
	err = dec.checkHeader()
	if err != nil {
		return err
	}
	return dec.parse(cb)
}

func (dec *Decoder) GetReadCount() int {
	return dec.readCount
}

func (dec *Decoder) pushRecent(offset int, flag byte, dbIdx int, key string) {
	k := key
	if len(k) > 80 {
		k = k[:80] + "...(truncated)"
	}
	dec.recentRecords[dec.recentRecordsIdx] = recentRecord{
		offset: offset,
		flag:   flag,
		dbIdx:  dbIdx,
		key:    k,
		endAt:  dec.readCount,
	}
	dec.recentRecordsIdx = (dec.recentRecordsIdx + 1) % len(dec.recentRecords)
}

func (dec *Decoder) formatRecentRecords() string {
	n := len(dec.recentRecords)
	var sb strings.Builder
	sb.WriteByte('[')
	first := true
	// 按时间顺序输出：从 idx 开始一圈
	for i := 0; i < n; i++ {
		r := dec.recentRecords[(dec.recentRecordsIdx+i)%n]
		if r.endAt == 0 {
			continue
		}
		if !first {
			sb.WriteString(", ")
		}
		first = false
		fmt.Fprintf(&sb, "{off=%d(0x%x) type=0x%02x db=%d endAt=%d(0x%x) keyLen=%d key=%q}",
			r.offset, r.offset, r.flag, r.dbIdx, r.endAt, r.endAt, len(r.key), r.key)
	}
	sb.WriteByte(']')
	return sb.String()
}
