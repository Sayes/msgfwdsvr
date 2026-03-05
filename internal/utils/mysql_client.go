package utils

import (
	"database/sql"
	"fmt"

	"cegustock.com/msgfwdsvr/internal/model"
	"github.com/jmoiron/sqlx"
)

// ConnectDB 连接MySQL数据库
func ConnectDB(dsn string) (*sqlx.DB, error) {
	db, err := sqlx.Connect("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("连接数据库失败: %w", err)
	}
	db.SetMaxOpenConns(10) // 设置最大打开连接数
	db.SetMaxIdleConns(5)  // 设置最大空闲连接数
	return db, nil
}

func GetTradingDate(db *sqlx.DB, d string) (model.TradingDate, error) {
	var td model.TradingDate
	err := db.Get(&td, "SELECT * FROM stock_trading_date WHERE calendar_date=?", d)

	if err != nil {
		if err == sql.ErrNoRows {
			return td, fmt.Errorf("not found")
		}
		return td, fmt.Errorf("failed to get date")
	}
	return td, nil
}
