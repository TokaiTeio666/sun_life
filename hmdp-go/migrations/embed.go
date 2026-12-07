// Package migrations 数据库结构迁移（goose，SQL 文件嵌入二进制）。
//
// 规则：
//   - 文件名 0000N_描述.sql，版本号递增，合并后不再修改已有文件；
//   - 每个文件写 -- +goose Up 与 -- +goose Down，Down 必须能把 Up 撤销干净（基线除外）；
//   - 迁移由一次性的 migrate 容器在业务服务启动前执行，业务服务自身不迁移（多副本并发迁移有风险）。
package migrations

import "embed"

// FS 结构迁移。
//
//go:embed *.sql
var FS embed.FS

// Seed 演示数据，只在空库上导入。
//
//go:embed seed/demo.sql
var Seed string
