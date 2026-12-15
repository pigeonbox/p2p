package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSplitCSVList(t *testing.T) {
	got := splitCSVList(" node_modules, .git ,, *.tmp ")
	want := []string{"node_modules", ".git", "*.tmp"}
	if len(got) != len(want) {
		t.Fatalf("got %v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v want %v", got, want)
		}
	}
	if got := splitCSVList(" , "); len(got) != 0 {
		t.Fatalf("空列表应得 nil/空, got %v", got)
	}
}

func TestSpoolStdinReader(t *testing.T) {
	const payload = "hello 管道\nline2"
	path, cleanup, err := spoolStdinReader(strings.NewReader(payload), "note.txt")
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Base(path) != "note.txt" {
		t.Fatalf("文件名 = %q, want note.txt", filepath.Base(path))
	}
	b, err := os.ReadFile(path)
	if err != nil || string(b) != payload {
		t.Fatalf("内容 = %q err=%v", b, err)
	}
	dir := filepath.Dir(path)
	cleanup()
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("cleanup 应删除临时目录 %s", dir)
	}

	// 缺省文件名 stdin.bin
	p2, c2, err := spoolStdinReader(strings.NewReader("x"), "")
	if err != nil {
		t.Fatal(err)
	}
	defer c2()
	if filepath.Base(p2) != "stdin.bin" {
		t.Fatalf("缺省名 = %q, want stdin.bin", filepath.Base(p2))
	}

	for _, bad := range []string{"../x", "a/b", `a\b`, "..", "."} {
		if _, _, err := spoolStdinReader(strings.NewReader(""), bad); err == nil {
			t.Fatalf("非法 --name %q 应被拒", bad)
		}
	}
}
