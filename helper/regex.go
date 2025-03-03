package helper

import (
	"fmt"
	"regexp"
	"time"

	"git.woa.com/cyckercai/rdb/model"
)

type decoder interface {
	Parse(cb func(object model.RedisObject) bool) error
	SetMaxLoadMember(int)
}

type regexDecoder struct {
	reg *regexp.Regexp
	dec decoder
}

func (d *regexDecoder) Parse(cb func(object model.RedisObject) bool) error {
	return d.dec.Parse(func(object model.RedisObject) bool {
		if d.reg.MatchString(object.GetKey()) {
			return cb(object)
		}
		return true
	})
}

func (d *regexDecoder) SetMaxLoadMember(maxMember int) {
	d.dec.SetMaxLoadMember(maxMember)
}

// regexWrapper returns
func regexWrapper(d decoder, expr string) (*regexDecoder, error) {
	reg, err := regexp.Compile(expr)
	if err != nil {
		return nil, fmt.Errorf("illegal regex expression: %v", expr)
	}
	return &regexDecoder{
		dec: d,
		reg: reg,
	}, nil
}

// RegexOption enable regex filters
type RegexOption *string

// WithRegexOption creates a WithRegexOption from regex expression
func WithRegexOption(expr string) RegexOption {
	return &expr
}

// MaxLoadMemberOption enable regex filters
type MaxLoadMemberOption *int

// WithMaxLoadMemberOption creates a WithRegexOption from regex expression
func WithMaxLoadMemberOption(maxMember int) MaxLoadMemberOption {
	return &maxMember
}

// noExpiredDecoder filter all expired keys
type noExpiredDecoder struct {
	dec decoder
}

func (d *noExpiredDecoder) Parse(cb func(object model.RedisObject) bool) error {
	now := time.Now()
	return d.dec.Parse(func(object model.RedisObject) bool {
		expiration := object.GetExpiration()
		if expiration == nil || expiration.After(now) {
			return cb(object)
		}
		return true
	})
}

func (d *noExpiredDecoder) SetMaxLoadMember(maxMember int) {
	d.dec.SetMaxLoadMember(maxMember)
}

// NoExpiredOption tells decoder to filter all expired keys
type NoExpiredOption bool

// WithNoExpiredOption tells decoder to filter all expired keys
func WithNoExpiredOption() NoExpiredOption {
	return NoExpiredOption(true)
}

func wrapDecoder(dec decoder, options ...interface{}) (decoder, error) {
	var regexOpt RegexOption
	var noExpiredOpt NoExpiredOption
	var maxLoadMemberOpt MaxLoadMemberOption
	for _, opt := range options {
		switch o := opt.(type) {
		case RegexOption:
			regexOpt = o
		case NoExpiredOption:
			noExpiredOpt = o
		case MaxLoadMemberOption:
			maxLoadMemberOpt = o
		}
	}
	if regexOpt != nil {
		var err error
		dec, err = regexWrapper(dec, *regexOpt)
		if err != nil {
			return nil, err
		}
	}
	if noExpiredOpt {
		dec = &noExpiredDecoder{
			dec: dec,
		}
	}
	if maxLoadMemberOpt != nil && *maxLoadMemberOpt > 0 {
		dec.SetMaxLoadMember(*maxLoadMemberOpt)
	}
	return dec, nil
}
