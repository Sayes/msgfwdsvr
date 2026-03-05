package utils

import (
	"cegustock.com/msgfwdsvr/internal/model"
)

func GetSection(stock_code string) (int, string) {
	if !(len(stock_code) == 6 || len(stock_code) == 9) {
		// 港股
		return -1, ""
	}
	if stock_code[:2] == "60" {
		return model.SECTION_SH_A, "SH"
	}
	if stock_code[:3] == "000" || stock_code[:3] == "001" {
		return model.SECTION_SZ_A, "SZ"
	}
	if stock_code[:3] == "002" || stock_code[:3] == "003" {
		return model.SECTION_SZ_ZXB, "SZ"
	}
	if stock_code[:3] == "300" || stock_code[:3] == "301" || stock_code[:3] == "302" {
		return model.SECTION_SZ_CYB, "SZ"
	}
	if stock_code[:2] == "68" {
		return model.SECTION_SH_KCB, "SH"
	}
	return -1, ""
}

func GetIndexSuff(code string) string {
	suff := ""
	if len(code) != 6 {
	}
	if code[:3] == "000" {
		suff = "SH"
	}
	if code[:3] == "399" {
		suff = "SZ"
	}
	return suff
}
