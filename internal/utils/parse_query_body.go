package utils

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"

	"cegustock.com/msgfwdsvr/internal/model"
)

func ParseQueryBody_Ssjy_All_MAIRUI(ctx context.Context, body []byte) ([]model.Ssjy_All_MAIRUI, error) {
	var data []model.Ssjy_All_MAIRUI
	if err := json.Unmarshal(body, &data); err != nil {
		log.Printf("解析JSON失败:%s, %v", string(body), err)
		if strings.HasPrefix(string(body), "429：请求超过证书限流") {
			err = fmt.Errorf("429")
		}
		return nil, err
	}
	return data, nil
}

func ParseQueryBody_Ztgc_MAIRUI(ctx context.Context, body []byte) ([]model.Ztgc_MAIRUI, error) {
	var data []model.Ztgc_MAIRUI
	if err := json.Unmarshal(body, &data); err != nil {
		log.Printf("解析JSON失败:%s, %v", string(body), err)
		if strings.HasPrefix(string(body), "429：请求超过证书限流") {
			err = fmt.Errorf("429")
		}
		return nil, err
	}
	return data, nil
}

func ParseQueryBody_StockList_MAIRUI(ctx context.Context, body []byte) ([]model.StockList_MAIRUI, error) {
	var data []model.StockList_MAIRUI
	if err := json.Unmarshal(body, &data); err != nil {
		log.Printf("解析JSON失败:%s, %v", string(body), err)
		if strings.HasPrefix(string(body), "429：请求超过证书限流") {
			err = fmt.Errorf("429")
		}
		return nil, err
	}
	return data, nil
}

func ParseQueryBody_StockLatest_MAIRUI(ctx context.Context, body []byte) (model.StockLatest_MAIRUI, error) {
	var data []model.StockLatest_MAIRUI
	if err := json.Unmarshal(body, &data); err != nil {
		log.Printf("解析JSON失败:%s, %v", string(body), err)
		if strings.HasPrefix(string(body), "429：请求超过证书限流") {
			err = fmt.Errorf("429")
		}
		return model.StockLatest_MAIRUI{}, err
	}
	return data[0], nil
}
