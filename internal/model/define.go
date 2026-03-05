package model

const (
	MQTT_MSG_TYPE_STOCK = 1
	MQTT_MSG_TYPE_DAPAN = 2
	MQTT_MSG_TYPE_INDEX = 3

	SECTION_SH_A   = 1
	SECTION_SZ_A   = 2
	SECTION_SZ_ZXB = 3
	SECTION_SZ_CYB = 4
	SECTION_SH_KCB = 5
)

// mysql table: stock_trading_date
type TradingDate struct {
	CalendarDate string `db:"calendar_date"`
	IsTradingDay int64  `db:"is_trading_day"`
}

// mysql table: stock_majforce_real
type StockMajforceReal struct {
	StockCode       string  `db:"stock_code"`
	BuyCnt_10w      int64   `db:"buycnt_10w"`
	BuyAmount_10w   float64 `db:"buyamount_10w"`
	SellCnt_10w     int64   `db:"sellcnt_10w"`
	SellAmount_10w  float64 `db:"sellamount_10w"`
	MajDiff_10w     float64 `db:"majdiff_10w"`
	MajDiff5D_10w   float64 `db:"majdiff5d_10w"`
	BuyCnt_20w      int64   `db:"buycnt_20w"`
	BuyAmount_20w   float64 `db:"buyamount_20w"`
	SellCnt_20w     int64   `db:"sellcnt_20w"`
	SellAmount_20w  float64 `db:"sellamount_20w"`
	MajDiff_20w     float64 `db:"majdiff_20w"`
	MajDiff5D_20w   float64 `db:"majdiff5d_20w"`
	BuyCnt_30w      int64   `db:"buycnt_30w"`
	BuyAmount_30w   float64 `db:"buyamount_30w"`
	SellCnt_30w     int64   `db:"sellcnt_30w"`
	SellAmount_30w  float64 `db:"sellamount_30w"`
	MajDiff_30w     float64 `db:"majdiff_30w"`
	MajDiff5D_30w   float64 `db:"majdiff5d_30w"`
	BuyCnt_50w      int64   `db:"buycnt_50w"`
	BuyAmount_50w   float64 `db:"buyamount_50w"`
	SellCnt_50w     int64   `db:"sellcnt_50w"`
	SellAmount_50w  float64 `db:"sellamount_50w"`
	MajDiff_50w     float64 `db:"majdiff_50w"`
	MajDiff5D_50w   float64 `db:"majdiff5d_50w"`
	BuyCnt          int64   `db:"buycnt"`
	BuyAmount       float64 `db:"buyamount"`
	SellCnt         int64   `db:"sellcnt"`
	SellAmount      float64 `db:"sellamount"`
	MajDiff         float64 `db:"majdiff"`
	MajDiff5D       float64 `db:"majdiff5d"`
	TotalBuyAmount  float64 `db:"totalbuyamount"`
	TotalSellAmount float64 `db:"totalsellamount"`
}

// mysql table: stock_market_real
type StockMarketReal struct {
	Code       string  `db:"code"`
	Name       string  `db:"name"`
	Amount     int64   `db:"amount"`
	AmountChg  float64 `db:"amount_pctchg"`
	PctChg     float64 `db:"pctchg"`
	PctChg_5d  float64 `db:"pctchg_5d"`
	UpPercent  float64 `db:"uppercent"`
	UpLimitCnt int64   `db:"up_limit_cnt"`
	Tr         float64 `db:"tr"`
	Mc         float64 `db:"mc"`
}

type CkBarDaily struct {
	Code   string  `ch:"code"`
	Close  int64   `ch:"c"`
	AvgP   float64 `ch:"avgp"`
	Volume int64   `ch:"v"`
}

type CkIndexBarMin struct {
	Code string `ch:"code"`
	D    string `ch:"d"`
	T    string `ch:"t"`
	V    int64  `ch:"v"`
	A    int64  `ch:"a"`
}

type CkIndustryMin struct {
	IndustryCode string `ch:"industry_code"`
	D            string `ch:"d"`
	T            string `ch:"t"`
	V            int64  `ch:"v"`
	A            int64  `ch:"a"`
}

type CkCategoryMin struct {
	CategoryCode string `ch:"category_code"`
	D            string `ch:"d"`
	T            string `ch:"t"`
	V            int64  `ch:"v"`
	A            int64  `ch:"a"`
}

type CkBarDaily_detial struct {
	Code     string `ch:"code"`
	Time     string `ch:"t"`
	Open     int64  `ch:"o"`
	High     int64  `ch:"h"`
	Low      int64  `ch:"l"`
	Close    int64  `ch:"c"`
	Volume   int64  `ch:"v"`
	Amount   int64  `ch:"a"`
	PreClose int64  `ch:"pc"`
}

type CkTickReal_detial struct {
	Code      string `ck:"code"`
	Date      string `ck:"d"`
	Time      string `ck:"t"`
	Volume    int64  `ch:"v"`
	Price     int64  `ch:"p"`
	Buyorsell int64  `ch:"ts"`
}

type StockInfo_Code struct {
	Code string
}

type StockInfoSimple struct {
	Code      string
	Cs        float64
	Cs_Z      float64
	PreClose  float64
	PrePctChg float64
	PreIovr   float64
	PreBsor   float64
	PreVr     float64
	PreTr     float64
	IsTh      int64
	Tos       int64
}

// for query config_mysql.go, QueryData02Sql string `json:"query_data02"`
type StockStatisticReal_Data02 struct {
	Code         string
	IsTh         int64
	Tos          int64
	UpDay        int64
	DownDay      int64
	UpLimitDay   int64
	DownLimitDay int64
}

type IndexInfoSimple struct {
	Code string
}

type UpDownLimitCode struct {
	Code        string
	UpDownLimit int
}

type StockCategory struct {
	Code         string `db:"stock_code"`
	CategoryCode string `db:"category_code"`
	CategoryName string
}

type StockIndustry struct {
	Code         string `db:"stock_code"`
	IndustryCode string `db:"industry_code"`
	IndustryName string
}

// mysql table: stock_statistic_real
type Ssjy_All_MAIRUI struct {
	Dm                 string  `db:"dm"                     ch:"dm"                   json:"dm"`       // 代码
	P                  float64 `db:"p"                      ch:"p"                    json:"p"`        // 最新价
	O                  float64 `db:"o"                      ch:"o"                    json:"o"`        // 开盘价
	H                  float64 `db:"h"                      ch:"h"                    json:"h"`        // 最高价
	L                  float64 `db:"l"                      ch:"l"                    json:"l"`        // 最低价
	Pc                 float64 `db:"pc"                     ch:"pc"                   json:"yc"`       // 前收盘价
	Cje                int     `db:"cje"                    ch:"a"                    json:"cje"`      // 成交总额
	V                  int     `db:"v"                      ch:"v"                    json:"v"`        // 成交总量
	Pv                 int     `db:"pv"                     ch:"pv"                   json:"pv"`       // 原始成交总量
	Ud                 float64 `db:"ud"                     ch:"ud"                   json:"ud"`       // 涨跌额
	PctChg             float64 `db:"pct_chg"                ch:"pct_chg"              json:"pc"`       // 涨跌幅
	Zf                 float64 `db:"zf"                     ch:"zf"                   json:"zf"`       // 振幅
	Pe                 float64 `db:"pe"                     ch:"pe"                   json:"pe"`       // 市盈率
	Tr                 float64 `db:"tr"                     ch:"tr"                   json:"tr"`       // 换手率
	Tr_z               float64 `db:"tr_z"                   ch:"tr_z"`                                 // 实际换手率
	PbRatio            float64 `db:"pb_ratio"               ch:"pb_ratio"             json:"pb_ratio"` // 市净率
	Tv                 int     `db:"tv"                     ch:"tv"                   json:"tv"`       // 成交量
	T                  string  `db:"t"                      ch:"t"                    json:"t"`        // 更新时间
	IsUp               int     `db:"is_up"                  ch:"is_up"`
	IsDown             int     `db:"is_down"                ch:"is_down"`
	IsUpLimit          int     `db:"is_up_limit"            ch:"is_up_limit"`
	IsDownLimit        int     `db:"is_down_limit"          ch:"is_down_limit"`
	IsEqual            int     `db:"is_equal"               ch:"is_equal"`
	Up_0_2             int     `db:"up_0_2"                 ch:"up_0_2"`
	Up_2_5             int     `db:"up_2_5"                 ch:"up_2_5"`
	Up_5_8             int     `db:"up_5_8"                 ch:"up_5_8"`
	Up_8_10            int     `db:"up_8_10"                ch:"up_8_10"`
	Up_10_15           int     `db:"up_10_15"               ch:"up_10_15"`
	Up_15_above        int     `db:"up_15_above"            ch:"up_15_above"`
	Down_0_2           int     `db:"down_0_2"               ch:"down_0_2"`
	Down_2_5           int     `db:"down_2_5"               ch:"down_2_5"`
	Down_5_8           int     `db:"down_5_8"               ch:"down_5_8"`
	Down_8_10          int     `db:"down_8_10"              ch:"down_8_10"`
	Down_10_15         int     `db:"down_10_15"             ch:"down_10_15"`
	Down_15_below      int     `db:"down_15_below"          ch:"down_15_below"`
	PctchgUpDay        int     `db:"pctchg_up_day"          ch:"pctchg_up_day"`
	PctchgDownDay      int     `db:"pctchg_down_day"        ch:"pctchg_down_day"`
	PctchgUpLimitDay   int     `db:"pctchg_uplimit_day"     ch:"pctchg_uplimit_day"`
	PctchgDownLimitDay int     `db:"pctchg_downlimit_day"   ch:"pctchg_downlimit_day"`
}

type Ztgc_MAIRUI struct {
	Dm  string  `json:"dm"`  // 股票代码
	Mc  string  `json:"mc"`  // 股票名称
	Zf  float64 `json:"zf"`  // 涨跌幅
	P   float64 `json:"p"`   // 当前价格
	Cje int64   `json:"cje"` // 成交金额（单位：元）
	Lt  float64 `json:"lt"`  // 流通市值（单位：元）
	Zsz float64 `json:"zsz"` // 总市值（单位：元）
	Hs  float64 `json:"hs"`  // 换手率
	Zj  int64   `json:"zj"`  // 资金流入（单位：元）
	Fbt string  `json:"fbt"` // 分笔时间
	Lbt string  `json:"lbt"` // 连板天数
	Zbc int     `json:"zbc"` // 涨停次数
	Tj  string  `json:"tj"`  // 题材
	Lbc int     `json:"lbc"` // 连板次数（可能与 Lbt 有重叠）
	Hy  string  `json:"hy"`  // 行业
}

type StockList_MAIRUI struct {
	Dm  string `json:"dm"`  // 股票代码
	Mc  string `json:"mc"`  // 股票名称
	Jys string `json:"jys"` // 交易所
}

type StockLatest_MAIRUI struct {
	T  string  `json:"t"`
	O  float64 `json:"o"`
	H  float64 `json:"h"`
	L  float64 `json:"l"`
	C  float64 `json:"c"`
	V  float64 `json:"v"`
	A  float64 `json:"a"`
	Pc float64 `json:"pc"`
	Sf int64   `json:"sf"`
}
