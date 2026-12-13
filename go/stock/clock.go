package stock

import "time"

var epoch = time.Now()

func nanotime() int64 {
	return int64(time.Since(epoch)) + 1
}

func sleepNs(d int64) {
	time.Sleep(time.Duration(d))
}

func nowUnixMs() int64 {
	return time.Now().UnixMilli()
}

func unixNanoNow() int64 {
	return time.Now().UnixNano()
}
