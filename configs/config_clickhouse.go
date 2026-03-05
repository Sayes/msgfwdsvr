package configs

import "time"

type ClickHouseCfg struct {
	Host         string         `json:"host"`
	Port         int            `json:"port"`
	Username     string         `json:"username"`
	Password     string         `json:"password"`
	Database     string         `json:"database"`
	DialTimeout  time.Duration  `json:"dial_timeout"`
	MaxOpenConns int            `json:"max_open_conns"`
	MaxIdleConns int            `json:"max_idle_conns"`
	Settings     map[string]any `json:"settings"`
}
