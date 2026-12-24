package file_system_storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/storage-lock/go-storage"
)

// TestLockIdPathTraversalRejected 守着一个真实存在的缺陷：
// 这个后端把 lockId 直接拼进目录名与 flock 文件名，此前不校验任何内容，
// lockId="../../escape" 会把锁目录建到 workspace 之外两级，flock 载体文件
// 落在父目录（/tmp/001/escapeflock.lock）。调用方若把用户输入当 lockId
// （业务上很常见），等于任意路径写入。
func TestLockIdPathTraversalRejected(t *testing.T) {
	ws := t.TempDir()
	s := NewFileSystemStorage(ws)
	if err := s.Init(context.Background()); err != nil {
		t.Fatal(err)
	}

	bad := []string{"../../escape", "../escape", "a/b", `a\b`, "..", ".", "", "x/../../../y"}
	for _, lockId := range bad {
		info := &storage.LockInformation{LockId: lockId, OwnerId: "o", Version: 1, LockCount: 1}
		if err := s.CreateWithVersion(context.Background(), lockId, 1, info); err == nil {
			t.Fatalf("lockId=%q 应被拒绝，实际创建成功", lockId)
		} else if !errors.Is(err, ErrInvalidLockId) && !errors.Is(err, ErrEmptyLockId) {
			t.Fatalf("lockId=%q 应返回 ErrInvalidLockId/ErrEmptyLockId，got %v", lockId, err)
		}
		if _, err := s.Get(context.Background(), lockId); err == nil {
			t.Fatalf("lockId=%q 的 Get 也应被拒绝", lockId)
		}
	}
	// workspace 之外不能出现任何残留文件（修复前的缺陷正是把 flocks 目录写到上级）
	parent := filepath.Dir(ws)
	entries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatal(err)
	}
	wsName := filepath.Base(ws)
	for _, e := range entries {
		if e.Name() != wsName {
			t.Fatalf("workspace 的父目录里不应出现新文件，发现 %q", e.Name())
		}
	}
}

// TestNormalLockIdStillWorks 确认校验没有误伤正常 lockId。
func TestNormalLockIdStillWorks(t *testing.T) {
	ws := t.TempDir()
	s := NewFileSystemStorage(ws)
	if err := s.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, lockId := range []string{"order-1", "a.b.c", "用户_123", "x:y", "a b", "0ff"} {
		info := &storage.LockInformation{LockId: lockId, OwnerId: "o", Version: 1, LockCount: 1}
		if err := s.CreateWithVersion(context.Background(), lockId, 1, info); err != nil {
			t.Fatalf("正常 lockId=%q 应被接受，got %v", lockId, err)
		}
		if _, err := s.Get(context.Background(), lockId); err != nil {
			t.Fatalf("正常 lockId=%q 的 Get 失败: %v", lockId, err)
		}
	}
}

// TestCheckLockId 直接覆盖校验函数本身。
func TestCheckLockId(t *testing.T) {
	if err := CheckLockId(""); !errors.Is(err, ErrEmptyLockId) {
		t.Fatalf("空 lockId 应返回 ErrEmptyLockId，got %v", err)
	}
	cases := []string{"..", ".", "a/b", "../b", "a\\b", "a\x00b", "/abs", "/"}
	for _, c := range cases {
		if err := CheckLockId(c); !errors.Is(err, ErrInvalidLockId) {
			t.Fatalf("lockId=%q 应返回 ErrInvalidLockId，got %v", c, err)
		}
	}
	for _, c := range []string{"a", "a-b", "a_b", "a.b", "a:b", "中文", "a b c"} {
		if err := CheckLockId(c); err != nil {
			t.Fatalf("lockId=%q 应通过校验，got %v", c, err)
		}
	}
}
