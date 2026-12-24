package file_system_storage

import "errors"

// 文件系统专用的哨兵错误。放在独立文件里以免与实现文件里的其它声明混在一起。
var (
	// ErrEmptyLockId lockId 为空。空 Id 会得到目录名 "storage-lock-.lock"，
	// 既与其他锁无法区分，也会让 List 的合法性判定（ExtractLockId 返回 ""）失效。
	ErrEmptyLockId = errors.New("filesystem storage: lock id is empty")

	// ErrInvalidLockId lockId 含路径分隔符、".."、NUL 或会让路径逃出 workspace 的片段。
	// 这个后端直接把 lockId 拼进路径，不做校验就是任意路径写入。
	ErrInvalidLockId = errors.New("filesystem storage: lock id must not contain path separators or '..'")
)
