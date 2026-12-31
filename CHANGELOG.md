# Changelog

## v0.1.3
_发布日期：2027-01-01_

- ci: workflow 改用 `go-version-file` 读取 go.mod 的 Go 版本，不再写死 1.23/1.25
- feat: 实现可选接口 `storage.HealthCheckable`（`Health(ctx) error`）：对 workspace 做一次
  stat + 临时文件建删探针（立刻删除、不留残留），验证目录可读写。

## v0.1.2
_发布日期：2026-12-30_

- build: 依赖对齐到 go-storage v0.2.0 / go-storage-lock v0.3.8

## v0.0.3
_发布日期：2026-10-24_

- build: require published go-events v0.0.5

## v0.0.2
_发布日期：2026-10-12_

- build: 去掉最后一批本地 replace，改为已发布版本

## v0.0.1
_发布日期：2026-10-12_

- build: 依赖改为已发布版本，移除本地 replace

## v0.1.1
_发布日期：2026-12-30_

### 修复

- lockId 路径穿越（可写到 workspace 之外）

### 测试

- 临时探针 zz_* 转正为正式回归测试
- 修复多进程计数器脚手架的截断-读竞态

