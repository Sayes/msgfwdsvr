package utils

import (
	"database/sql"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"

	"cegustock.com/msgfwdsvr/configs"
	"cegustock.com/msgfwdsvr/internal/model"
	_ "github.com/go-sql-driver/mysql"
)

var (
	LICENCE_STR = "440DE8A2-D5B4-4172-AC96-B76F27C5327C"
)

func GetStockListFromCsv(filePath string) ([]string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("打开文件失败: %w", err)
	}
	defer file.Close()

	csvReader := csv.NewReader(file)
	csvReader.FieldsPerRecord = -1 // 允许每行字段数不一致（根据需求调整）

	var stockList []string
	skipHeader := true // 跳过标题行

	for {
		record, err := csvReader.Read()
		if err != nil {
			if err == io.EOF {
				break // 读取结束
			}
			return nil, fmt.Errorf("读取行失败: %w", err)
		}

		// 跳过标题行
		if skipHeader {
			skipHeader = false
			continue
		}

		// 提取第一列数据并加上交易所SZ/SH为前缀
		if len(record) >= 1 {
			code := fmt.Sprintf("%0*s", 6, record[0])
			_, suff := GetSection(code)
			if suff != "" {
				stockList = append(stockList, suff+code)
			}
		}
	}

	if len(stockList) == 0 {
		return nil, errors.New("CSV 文件无有效数据")
	}
	return stockList, nil
}

func GetStockListFromMySql(cfg *configs.MySqlCfg) ([]model.StockInfo_Code, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local", cfg.Username, cfg.Password, cfg.Host, cfg.Port, cfg.Database)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("数据库连接失败: %w", err)
	}
	defer db.Close() // 确保连接关闭（即使发生错误）

	// 执行SQL查询
	rows, err := db.Query(cfg.QueryCodeSql)
	if err != nil {
		return nil, fmt.Errorf("查询失败: %w", err)
	}
	defer rows.Close() // 确保结果集关闭（避免资源泄漏）

	// 3. 遍历结果集，扫描股票代码到切片
	var stockInfos []model.StockInfo_Code
	for rows.Next() {
		var info model.StockInfo_Code
		var code string
		if err := rows.Scan(&code); err != nil { // 将当前行的stock_code扫描到code变量
			return nil, fmt.Errorf("扫描行失败: %w", err)
		}
		info.Code = code
		stockInfos = append(stockInfos, info) // 添加到结果切片
	}

	// 4. 检查遍历过程中是否有隐藏错误（如网络中断）
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("遍历结果集失败: %w", err)
	}

	return stockInfos, nil // 返回有效股票代码列表
}

func GetStockListWithData01FromMySql(cfg *configs.MySqlCfg) ([]model.StockInfoSimple, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local", cfg.Username, cfg.Password, cfg.Host, cfg.Port, cfg.Database)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("数据库连接失败: %w", err)
	}
	defer db.Close() // 确保连接关闭（即使发生错误）

	// 执行SQL查询
	rows, err := db.Query(cfg.QueryData01Sql)
	if err != nil {
		return nil, fmt.Errorf("查询失败: %w", err)
	}
	defer rows.Close() // 确保结果集关闭（避免资源泄漏）

	// 3. 遍历结果集，扫描股票代码到切片
	var stockInfos []model.StockInfoSimple
	for rows.Next() {
		var info model.StockInfoSimple
		var code string
		var cs sql.NullFloat64
		var cs_z sql.NullFloat64
		var pctchg sql.NullFloat64
		var close sql.NullFloat64
		var iovr sql.NullFloat64
		var bsor sql.NullFloat64
		var vr sql.NullFloat64
		var tr sql.NullFloat64
		var is_th sql.NullInt64
		var tos sql.NullFloat64
		if err := rows.Scan(&code, &cs, &cs_z, &close, &pctchg, &iovr, &bsor, &vr, &tr, &is_th, &tos); err != nil { // 将当前行的stock_code扫描到code变量
			return nil, fmt.Errorf("扫描行失败: %w", err)
		}
		info.Code = code
		if cs.Valid {
			info.Cs = cs.Float64 * 10000.0 * 10000.0 // 流通股本，原始数据单位:亿
		}
		if cs_z.Valid {
			info.Cs_Z = cs_z.Float64 * 10000.0 * 10000.0 // 流通股本Z，原始数据单位:亿
		}
		if close.Valid {
			info.PreClose = close.Float64
		}
		if pctchg.Valid {
			info.PrePctChg = pctchg.Float64
		}
		if iovr.Valid {
			info.PreIovr = iovr.Float64
		}
		if bsor.Valid {
			info.PreBsor = bsor.Float64
		}
		if vr.Valid {
			info.PreVr = vr.Float64
		}
		if tr.Valid {
			info.PreTr = tr.Float64
		}
		if is_th.Valid {
			info.IsTh = is_th.Int64
		}
		if tos.Valid {
			info.Tos = int64(tos.Float64 * 10000.0 * 10000.0) // 总股本, 单位：股
		}
		stockInfos = append(stockInfos, info) // 添加到结果切片
	}

	// 4. 检查遍历过程中是否有隐藏错误（如网络中断）
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("遍历结果集失败: %w", err)
	}

	return stockInfos, nil // 返回有效股票代码列表
}

func GetStockListWithData02FromMySql(cfg *configs.MySqlCfg) ([]model.StockStatisticReal_Data02, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local", cfg.Username, cfg.Password, cfg.Host, cfg.Port, cfg.Database)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("数据库连接失败: %w", err)
	}
	defer db.Close() // 确保连接关闭（即使发生错误）

	// 执行SQL查询
	rows, err := db.Query(cfg.QueryData02Sql)
	if err != nil {
		return nil, fmt.Errorf("查询失败: %w", err)
	}
	defer rows.Close() // 确保结果集关闭（避免资源泄漏）

	// 3. 遍历结果集，扫描股票代码到切片
	var stockInfos []model.StockStatisticReal_Data02
	for rows.Next() {
		var info model.StockStatisticReal_Data02
		var code string
		var is_th sql.NullInt64
		var tos sql.NullFloat64
		var up_day sql.NullInt64
		var down_day sql.NullInt64
		var uplimit_day sql.NullInt64
		var downlimit_day sql.NullInt64
		if err := rows.Scan(&code, &is_th, &tos, &up_day, &down_day, &uplimit_day, &downlimit_day); err != nil { // 将当前行的stock_code扫描到code变量
			return nil, fmt.Errorf("扫描行失败: %w", err)
		}
		info.Code = code
		if is_th.Valid {
			info.IsTh = is_th.Int64
		}
		if tos.Valid {
			info.Tos = int64(tos.Float64 * 10000.0 * 10000.0) // 总股本, 单位：股
		}
		if up_day.Valid {
			info.UpDay = up_day.Int64
		}
		if down_day.Valid {
			info.DownDay = down_day.Int64
		}
		if uplimit_day.Valid {
			info.UpLimitDay = uplimit_day.Int64
		}
		if downlimit_day.Valid {
			info.DownLimitDay = downlimit_day.Int64
		}
		stockInfos = append(stockInfos, info) // 添加到结果切片
	}

	// 4. 检查遍历过程中是否有隐藏错误（如网络中断）
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("遍历结果集失败: %w", err)
	}

	return stockInfos, nil // 返回有效股票代码列表
}

func GetIndexListFromMySql(cfg *configs.MySqlCfg) ([]model.IndexInfoSimple, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local", cfg.Username, cfg.Password, cfg.Host, cfg.Port, cfg.Database)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("数据库连接失败: %w", err)
	}
	defer db.Close() // 确保连接关闭（即使发生错误）

	// 执行SQL查询
	rows, err := db.Query(cfg.QueryIndexSql)
	if err != nil {
		return nil, fmt.Errorf("查询失败: %w", err)
	}
	defer rows.Close() // 确保结果集关闭（避免资源泄漏）

	// 3. 遍历结果集，扫描股票代码到切片
	var indexInfos []model.IndexInfoSimple
	for rows.Next() {
		var info model.IndexInfoSimple
		var code string
		if err := rows.Scan(&code); err != nil { // 将当前行的stock_code扫描到code变量
			return nil, fmt.Errorf("扫描行失败: %w", err)
		}
		info.Code = code
		indexInfos = append(indexInfos, info) // 添加到结果切片
	}

	// 4. 检查遍历过程中是否有隐藏错误（如网络中断）
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("遍历结果集失败: %w", err)
	}

	return indexInfos, nil // 返回有效股票代码列表
}

func GetStockCategoryList(cfg *configs.MySqlCfg) ([]model.StockCategory, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local", cfg.Username, cfg.Password, cfg.Host, cfg.Port, cfg.Database)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("数据库连接失败: %w", err)
	}
	defer db.Close() // 确保连接关闭（即使发生错误）

	// 执行SQL查询
	rows, err := db.Query("SELECT sc.stock_code, sc.category_code, SUBSTRING_INDEX(ci.`name`,'-',-1) category_name FROM cegu_stockpicking.stock_category sc INNER JOIN cegu_stockpicking.category_info ci WHERE ci.`code`=sc.category_code;")
	if err != nil {
		return nil, fmt.Errorf("查询失败: %w", err)
	}
	defer rows.Close() // 确保结果集关闭（避免资源泄漏）

	var result []model.StockCategory
	var code string
	var category_code string
	var category_name string
	for rows.Next() {
		var tmp model.StockCategory
		if err := rows.Scan(&code, &category_code, &category_name); err != nil {
			return nil, fmt.Errorf("扫描行失败: %w", err)
		}
		tmp.Code = code
		tmp.CategoryCode = category_code
		tmp.CategoryName = category_name
		result = append(result, tmp)
	}
	return result, nil
}

func GetStockIndustryList(cfg *configs.MySqlCfg) ([]model.StockIndustry, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local", cfg.Username, cfg.Password, cfg.Host, cfg.Port, cfg.Database)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("数据库连接失败: %w", err)
	}
	defer db.Close() // 确保连接关闭（即使发生错误）

	// 执行SQL查询
	rows, err := db.Query("SELECT si.stock_code, si.industry_code, SUBSTRING_INDEX(ii.`name`,'-',-1) industry_name FROM cegu_stockpicking.stock_industry si INNER JOIN cegu_stockpicking.industry_info ii WHERE ii.`code`=si.industry_code;")
	if err != nil {
		return nil, fmt.Errorf("查询失败: %w", err)
	}
	defer rows.Close() // 确保结果集关闭（避免资源泄漏）

	var result []model.StockIndustry
	var code string
	var industry_code string
	var industry_name string
	for rows.Next() {
		var tmp model.StockIndustry
		if err := rows.Scan(&code, &industry_code, &industry_name); err != nil {
			return nil, fmt.Errorf("扫描行失败: %w", err)
		}
		tmp.Code = code
		tmp.IndustryCode = industry_code
		tmp.IndustryName = industry_name
		result = append(result, tmp)
	}
	return result, nil
}

func GetIndustryCodeList(cfg *configs.MySqlCfg) ([]string, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local", cfg.Username, cfg.Password, cfg.Host, cfg.Port, cfg.Database)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("数据库连接失败: %w", err)
	}
	defer db.Close() // 确保连接关闭（即使发生错误）

	// 执行SQL查询
	rows, err := db.Query("SELECT code FROM cegu_stockpicking.industry_info")
	if err != nil {
		return nil, fmt.Errorf("查询失败: %w", err)
	}
	defer rows.Close() // 确保结果集关闭（避免资源泄漏）

	var result []string
	var code string
	for rows.Next() {
		if err := rows.Scan(&code); err != nil {
			return nil, fmt.Errorf("扫描行失败: %w", err)
		}
		result = append(result, code)
	}
	return result, nil
}

func GetCategoryCodeList(cfg *configs.MySqlCfg) ([]string, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local", cfg.Username, cfg.Password, cfg.Host, cfg.Port, cfg.Database)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("数据库连接失败: %w", err)
	}
	defer db.Close() // 确保连接关闭（即使发生错误）

	// 执行SQL查询
	rows, err := db.Query("SELECT code FROM cegu_stockpicking.category_info")
	if err != nil {
		return nil, fmt.Errorf("查询失败: %w", err)
	}
	defer rows.Close() // 确保结果集关闭（避免资源泄漏）

	var result []string
	var code string
	for rows.Next() {
		if err := rows.Scan(&code); err != nil {
			return nil, fmt.Errorf("扫描行失败: %w", err)
		}
		result = append(result, code)
	}
	return result, nil
}

// func GetStockListAllFromMySql(cfg *configs.MySqlCfg) ([]model.StockInfo, error) {
// 	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local", cfg.Username, cfg.Password, cfg.Host, cfg.Port, cfg.Database)
// 	db, err := sql.Open("mysql", dsn)
// 	if err != nil {
// 		return nil, fmt.Errorf("数据库连接失败: %w", err)
// 	}
// 	defer db.Close() // 确保连接关闭（即使发生错误）
//
// 	// 2. 执行SQL查询（查询state=1的股票代码）
// 	// rows, err := db.Query("SELECT stock_code FROM cegu_stockpicking.position UNION SELECT stock_code FROM cegu_stockpicking.selection_result")
// 	rows, err := db.Query(cfg.QueryCodeSql)
// 	if err != nil {
// 		return nil, fmt.Errorf("查询失败: %w", err)
// 	}
// 	defer rows.Close() // 确保结果集关闭（避免资源泄漏）
//
// 	// 3. 遍历结果集，扫描股票代码到切片
// 	var stockInfos []model.StockInfo
// 	for rows.Next() {
// 		var info model.StockInfo
// 		var code string
// 		if err := rows.Scan(&code); err != nil { // 将当前行的stock_code扫描到code变量
// 			return nil, fmt.Errorf("扫描行失败: %w", err)
// 		}
// 		info.Code = code
// 		stockInfos = append(stockInfos, info) // 添加到结果切片
// 	}
//
// 	// 4. 检查遍历过程中是否有隐藏错误（如网络中断）
// 	if err := rows.Err(); err != nil {
// 		return nil, fmt.Errorf("遍历结果集失败: %w", err)
// 	}
//
// 	return stockInfos, nil // 返回有效股票代码列表
// }
