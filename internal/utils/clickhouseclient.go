package utils

import (
	"context"
	"fmt"
	"sync"
	"time"

	"cegustock.com/msgfwdsvr/configs"
	"github.com/ClickHouse/clickhouse-go/v2"
)

// NewClickHouseClient 创建ClickHouse客户端
func NewClickHouseClient(cfg *configs.ClickHouseCfg) (*clickhouse.Conn, error) {
	opts := clickhouse.Options{}
	opts.MaxOpenConns = cfg.MaxOpenConns
	opts.MaxIdleConns = cfg.MaxIdleConns
	opts.Addr = []string{fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)}
	opts.Auth.Database = cfg.Database
	opts.Auth.Username = cfg.Username
	opts.Auth.Password = cfg.Password
	opts.DialTimeout = cfg.DialTimeout
	opts.Settings = cfg.Settings

	conn, err := clickhouse.Open(&opts)
	if err != nil {
		return nil, fmt.Errorf("创建ClickHouse连接失败: %w", err)
	}

	// 设置超时时间
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := clickhouse.Conn.Ping(conn, ctx); err != nil {
		clickhouse.Conn.Close(conn)
		return nil, fmt.Errorf("ClickHouse连接测试失败: %w", err)
	}

	return &conn, nil
}

// ClickHouseConnPool ClickHouse连接池
type ClickHouseConnPool struct {
	pool chan *clickhouse.Conn
	mu   sync.Mutex
}

// NewClickHouseConnPool 创建连接池
func NewClickHouseConnPool(cfg *configs.ClickHouseCfg, size int) (*ClickHouseConnPool, error) {
	opts := clickhouse.Options{}
	opts.MaxOpenConns = cfg.MaxOpenConns
	opts.MaxIdleConns = cfg.MaxIdleConns
	opts.Addr = []string{fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)}
	opts.Auth.Database = cfg.Database
	opts.Auth.Username = cfg.Username
	opts.Auth.Password = cfg.Password
	opts.DialTimeout = cfg.DialTimeout
	opts.Settings = cfg.Settings
	pool := make(chan *clickhouse.Conn, size)
	for i := 0; i < size; i++ {
		conn, err := clickhouse.Open(&opts)
		if err != nil {
			return nil, err
		}
		pool <- &conn
	}
	return &ClickHouseConnPool{
		pool: pool,
	}, nil
}

// Get 从连接池获取连接
func (p *ClickHouseConnPool) Get() *clickhouse.Conn {
	return <-p.pool
}

// Put 将连接放回连接池
func (p *ClickHouseConnPool) Put(conn *clickhouse.Conn) {
	p.pool <- conn
}

// Close 关闭所有连接
func (p *ClickHouseConnPool) Close() {
	close(p.pool)
	for conn := range p.pool {
		clickhouse.Conn.Close(*conn)
	}
}
