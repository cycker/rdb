package helper

import (
	"bufio"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bytedance/sonic"
)

func TestKeys(t *testing.T) {
	err := os.MkdirAll("tmp", os.ModePerm)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = os.RemoveAll("tmp")
	}()

	outPath := filepath.Join("tmp", "keys.jsonl")
	out, err := os.Create(outPath)
	if err != nil {
		t.Fatal(err)
	}
	err = Keys("../cases/memory.rdb", out)
	_ = out.Close()
	if err != nil {
		t.Fatalf("Keys failed: %v", err)
	}

	f, err := os.Open(outPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = f.Close()
	}()

	scanner := bufio.NewScanner(f)
	count := 0
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			continue
		}
		count++
		var info KeyInfo
		if err := sonic.UnmarshalString(line, &info); err != nil {
			t.Fatalf("invalid json line %q: %v", line, err)
		}
		if info.Key == "" {
			t.Fatalf("empty key in line %q", line)
		}
		if info.Type == "" {
			t.Fatalf("empty type in line %q", line)
		}
		if strings.Contains(line, `"value":`) {
			t.Fatalf("line contains value payload: %q", line)
		}
		if strings.Contains(line, `"values":`) {
			t.Fatalf("line contains values payload: %q", line)
		}
		if strings.Contains(line, `"members":`) {
			t.Fatalf("line contains members payload: %q", line)
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan failed: %v", err)
	}
	if count != 7 {
		t.Fatalf("expected 7 keys, got %d", count)
	}
}

func TestKeys_EmptySrc(t *testing.T) {
	err := Keys("", os.Stdout)
	if err == nil || err.Error() != "src file path is required" {
		t.Errorf("expected src required error, got %v", err)
	}
}

func TestKeys_Regex(t *testing.T) {
	err := os.MkdirAll("tmp", os.ModePerm)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = os.RemoveAll("tmp")
	}()

	outPath := filepath.Join("tmp", "keys_regex.jsonl")
	out, err := os.Create(outPath)
	if err != nil {
		t.Fatal(err)
	}
	err = Keys("../cases/memory.rdb", out, WithRegexOption("^list$"))
	_ = out.Close()
	if err != nil {
		t.Fatalf("Keys with regex failed: %v", err)
	}

	content, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(content)), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected 1 key matching ^list$, got %d", len(lines))
	}
}
