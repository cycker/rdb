package helper

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/hdt3213/rdb/core"
	"github.com/hdt3213/rdb/model"
)

// KeyInfo is metadata for a Redis key without value payloads.
type KeyInfo struct {
	DB           int        `json:"db"`
	Key          string     `json:"key"`
	Type         string     `json:"type"`
	Size         int        `json:"size"`
	Encoding     string     `json:"encoding"`
	ElementCount int        `json:"element_count"`
	Expiration   *time.Time `json:"expiration,omitempty"`
	Bucket       *int       `json:"bucket,omitempty"`
	IdleTime     *uint64    `json:"idle_time,omitempty"`
}

func baseObjectOf(o model.RedisObject) *model.BaseObject {
	switch v := o.(type) {
	case *model.StringObject:
		return v.BaseObject
	case *model.ListObject:
		return v.BaseObject
	case *model.HashObject:
		return v.BaseObject
	case *model.SetObject:
		return v.BaseObject
	case *model.ZSetObject:
		return v.BaseObject
	case *model.StreamObject:
		return v.BaseObject
	case *model.ModuleTypeObject:
		return v.BaseObject
	case *model.AuxObject:
		return v.BaseObject
	case *model.DBSizeObject:
		return v.BaseObject
	default:
		return nil
	}
}

func keyInfoFromObject(o model.RedisObject) (KeyInfo, bool) {
	switch o.GetType() {
	case model.AuxType, model.DBSizeType:
		return KeyInfo{}, false
	}
	o.SetBucket()
	base := baseObjectOf(o)
	elemCount := o.GetElemCount()
	var bucket *int
	var idleTime *uint64
	if base != nil {
		if base.RealMember > 0 {
			elemCount = base.RealMember
		}
		bucket = base.Bucket
		idleTime = base.IdleTime
	}
	return KeyInfo{
		DB:           o.GetDBIndex(),
		Key:          o.GetKey(),
		Type:         o.GetType(),
		Size:         o.GetSize(),
		Encoding:     o.GetEncoding(),
		ElementCount: elemCount,
		Expiration:   o.GetExpiration(),
		Bucket:       bucket,
		IdleTime:     idleTime,
	}, true
}

// Keys reads an RDB file and writes one JSON object per key (metadata only, no values).
// The invoker owns output; Keys won't close it.
func Keys(rdbFilename string, output *os.File, options ...interface{}) error {
	if rdbFilename == "" {
		return errors.New("src file path is required")
	}
	rdbFile, err := os.Open(rdbFilename)
	if err != nil {
		return fmt.Errorf("open rdb %s failed, %v", rdbFilename, err)
	}
	defer func() {
		_ = rdbFile.Close()
	}()

	var dec decoder = core.NewDecoder(rdbFile).WithSpecialOpCode().WithSpecialType("ReJSON-RL",
		func(h core.ModuleTypeHandler, encVersion int) (interface{}, error) {
			reJson, err := h.ReadReJson()
			if err != nil {
				return nil, err
			}
			return reJson, nil
		})
	if dec, err = wrapDecoder(dec, options...); err != nil {
		return err
	}

	return dec.Parse(func(object model.RedisObject) bool {
		info, ok := keyInfoFromObject(object)
		if !ok {
			return true
		}
		data, err := jsonEncoder.Marshal(info)
		if err != nil {
			fmt.Printf("json marshal failed: %v\n", err)
			return true
		}
		data = append(data, '\n')
		if _, err = output.Write(data); err != nil {
			fmt.Printf("write failed: %v\n", err)
			return false
		}
		return true
	})
}
