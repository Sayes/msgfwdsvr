package configs

type MySqlCfg struct {
	Host           string `json:"host"`
	Port           int    `json:"port"`
	Username       string `json:"username"`
	Password       string `json:"password"`
	Database       string `json:"database"`
	QueryCodeSql   string `json:"query_code"`
	QueryData01Sql string `json:"query_data01"`
	QueryData02Sql string `json:"query_data02"`
	QueryIndexSql  string `json:"query_index"`
}
