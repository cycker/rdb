package bucket

import "testing"

func TestBucket(t *testing.T) {
	t.Log("TestBucket")
	bucket := GetBucket("")
	t.Logf("bucket: %d", bucket)
}
