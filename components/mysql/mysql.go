// Package mysql 封装 database/sql + go-sql-driver/mysql，实现 container.Component（spec §4.2、§6）。
package mysql

import (
	"database/sql"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/kkk/gameserver/framework/container"
)

// MySQL mysql 组件。
type MySQL struct {
	DSN             string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration

	db *sql.DB
}

// New 创建 mysql 组件（尚未连接）。
func New(dsn string) *MySQL {
	return &MySQL{
		DSN:             dsn,
		MaxOpenConns:    16,
		MaxIdleConns:    8,
		ConnMaxLifetime: time.Hour,
	}
}

// Name 组件名。
func (m *MySQL) Name() string { return "mysql" }

// OnInit 读取配置（连接参数经 New/字段传入）。
func (m *MySQL) OnInit(_ *container.Context) error { return nil }

// OnStart 打开连接池并 Ping 校验。
func (m *MySQL) OnStart(_ *container.Context) error {
	db, err := sql.Open("mysql", m.DSN)
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(m.MaxOpenConns)
	db.SetMaxIdleConns(m.MaxIdleConns)
	db.SetConnMaxLifetime(m.ConnMaxLifetime)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return err
	}
	m.db = db
	return nil
}

// OnStop 关闭连接池。
func (m *MySQL) OnStop(_ *container.Context) error {
	if m.db != nil {
		return m.db.Close()
	}
	return nil
}

// DB 返回底层连接池。
func (m *MySQL) DB() *sql.DB { return m.db }
