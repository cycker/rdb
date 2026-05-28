//go:build cgo

package bucket

/*
#include <stdio.h>
#include <ctype.h>
#include <stdint.h>
#include <string.h>
#include <stdlib.h>

static uint64_t FNV_64_INIT = UINT64_C(0xcbf29ce484222325);
static uint64_t FNV_64_PRIME = UINT64_C(0x100000001b3);

// hash_fnv1a_64_inrdb: 同一个go.work里，不能有相同的cgo函数. 所以加个rdb后缀.
uint32_t hash_fnv1a_64_rdb(const char *key, size_t key_length)
{
    uint32_t hash = (uint32_t) FNV_64_INIT;
    size_t x;

    for (x = 0; x < key_length; x++) {
        uint32_t val = (uint32_t)key[x];
        hash ^= val;
        hash *= (uint32_t) FNV_64_PRIME;
    }

    return hash;
}
*/
import "C"
import "unsafe"

const Total = 420000

// GetBucket 获得 key的bucket 未考虑hashtag
func GetBucket(keyStr string) uint32 {
	key := []byte(keyStr)
	//fmt.Printf("%s len %d %d\n", *key, nKeyLen, )
	if len(key) == 0 {
		return uint32(C.hash_fnv1a_64_rdb(nil, C.size_t(0)) % Total) // 69733
	}
	return uint32(C.hash_fnv1a_64_rdb((*C.char)(unsafe.Pointer(&key[0])), C.size_t(len(key))) % Total)
}
