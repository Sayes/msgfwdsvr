package utils

import "time"

func IsTimeInRangeWithLocation(startHour, startMinute, endHour, endMinute int) bool {
	loc, _ := time.LoadLocation("Asia/Shanghai")
	now := time.Now().In(loc)

	// 创建时间段开始和结束的时间对象
	startTime := time.Date(0, 1, 1, startHour, startMinute, 0, 0, loc)
	endTime := time.Date(0, 1, 1, endHour, endMinute, 0, 0, loc)

	// 创建当前时间的时间对象
	currentTime := time.Date(0, 1, 1, now.Hour(), now.Minute(), now.Second(), now.Nanosecond(), loc)

	return !currentTime.Before(startTime) && !currentTime.After(endTime)
}

func IsInTradingTime() bool {
	now := time.Now()     // 获取本地时间（可替换为指定时区）
	loc := now.Location() // 获取当前时区

	// 构造目标时间段的「时间对象」（同一天，仅时间部分）
	mon_start := time.Date(now.Year(), now.Month(), now.Day(), 9, 30, 0, 0, loc)
	mon_end := time.Date(now.Year(), now.Month(), now.Day(), 11, 30, 0, 0, loc)

	noon_start := time.Date(now.Year(), now.Month(), now.Day(), 13, 00, 0, 0, loc)
	noon_end := time.Date(now.Year(), now.Month(), now.Day(), 15, 00, 0, 0, loc)

	// 截断当前时间到分钟（去掉秒和纳秒）
	current := now.Truncate(time.Minute)

	// 判断是否在 [start, end] 区间内（包含端点）
	return (!current.Before(mon_start) && !current.After(mon_end)) || (!current.Before(noon_start) && !current.After(noon_end))
}
