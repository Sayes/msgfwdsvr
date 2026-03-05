package utils

import (
	"context"
	"fmt"
	"strings"
	"time"

	"cegustock.com/msgfwdsvr/configs"
	"github.com/redis/go-redis/v9"
)

func NewRedisClusterClient(cfg *configs.RedisClusterCfg) (*redis.ClusterClient, error) {
	opts := &redis.ClusterOptions{
		Addrs:        strings.Split(cfg.Addrs, ","),
		Username:     cfg.Username,
		Password:     cfg.Password,
		PoolSize:     cfg.PoolSize,
		ReadTimeout:  time.Duration(cfg.ReadTimeout) * time.Second,
		WriteTimeout: time.Duration(cfg.WriteTimeout) * time.Second,
		DialTimeout:  time.Duration(cfg.DailTimeout) * time.Second,
		MinIdleConns: 50,
	}
	rdb := redis.NewClusterClient(opts)
	if _, err := rdb.Ping(context.Background()).Result(); err != nil {
		return nil, fmt.Errorf("无法连接Redis集群")
	}
	return rdb, nil
}

func NewRedisSingleClient(cfg *configs.RedisClusterCfg) (*redis.Client, error) {
	opts := &redis.Options{
		Addr:         cfg.AddrSingle,
		Username:     cfg.Username,
		Password:     cfg.Password,
		PoolSize:     cfg.PoolSize,
		ReadTimeout:  time.Duration(cfg.ReadTimeout) * time.Second,
		WriteTimeout: time.Duration(cfg.WriteTimeout) * time.Second,
		DialTimeout:  time.Duration(cfg.DailTimeout) * time.Second,
	}
	rdb := redis.NewClient(opts)

	return rdb, nil
}
