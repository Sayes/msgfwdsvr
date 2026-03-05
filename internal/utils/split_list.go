package utils

func SplitList(list []string, n int) [][]string {
	total := len(list)
	partSize := total / n
	var parts [][]string

	for i := 0; i < n; i++ {
		start := i * partSize
		end := start + partSize
		if i == n-1 {
			end = total
		}
		if start >= total {
			break
		}
		parts = append(parts, list[start:end])
	}
	return parts
}
