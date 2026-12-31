package file_system_storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// Health 是 v0.4.0 新接线的能力（P1-4）：文件系统的"连通性" = 工作目录可读写。
func TestFileSystemStorage_Health(t *testing.T) {
	workspace := t.TempDir()
	s := NewFileSystemStorage(workspace)
	if err := s.Init(context.Background()); err != nil {
		t.Fatalf("Init 失败: %v", err)
	}
	if err := s.Health(context.Background()); err != nil {
		t.Fatalf("可读写目录 Health 应返回 nil，实际 %v", err)
	}
	// 探针文件必须被清干净，不能污染 workspace（否则 List 可能把残留当锁目录）。
	entries, err := os.ReadDir(workspace)
	if err != nil {
		t.Fatalf("读 workspace 失败: %v", err)
	}
	for _, e := range entries {
		if e.Name() != FlocksDirectoryName {
			t.Fatalf("Health 不应在 workspace 留下文件，发现 %s", e.Name())
		}
	}
}

func TestFileSystemStorage_Health_WorkspaceMissing(t *testing.T) {
	workspace := filepath.Join(t.TempDir(), "not-exist")
	s := NewFileSystemStorage(workspace)
	if err := s.Health(context.Background()); err == nil {
		t.Fatal("workspace 不存在时 Health 应返回错误（介质不可用）")
	}
}

func TestFileSystemStorage_Health_WorkspaceIsFile(t *testing.T) {
	parent := t.TempDir()
	notDir := filepath.Join(parent, "file")
	if err := os.WriteFile(notDir, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	s := NewFileSystemStorage(notDir)
	if err := s.Health(context.Background()); err == nil {
		t.Fatal("workspace 是普通文件时 Health 应返回错误")
	}
}

func TestFileSystemStorage_Health_EmptyWorkspace(t *testing.T) {
	s := NewFileSystemStorage("")
	if err := s.Health(context.Background()); err == nil {
		t.Fatal("workspace 为空字符串时 Health 应返回错误")
	}
}

func TestFileSystemStorage_Health_ContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s := NewFileSystemStorage(t.TempDir())
	if err := s.Health(ctx); err == nil {
		t.Fatal("ctx 已取消时 Health 应返回错误")
	}
}
