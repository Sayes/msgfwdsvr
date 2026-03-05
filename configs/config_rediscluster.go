package configs

type RedisClusterCfg struct {
	AddrSingle   string `json:"addr_single"`
	Addrs        string `json:"addrs"`
	Username     string `json:"username"`
	Password     string `json:"password"`
	PoolSize     int    `json:"poolsize"`
	WriteTimeout int    `json:"write_timeout"`
	ReadTimeout  int    `json:"read_timeout"`
	DailTimeout  int    `json:"dail_timeout"`
}
