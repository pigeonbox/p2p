package main

// diskFreeBytes Windows 桩实现：拿不到剩余空间时不限制（与旧行为一致）。
func diskFreeBytes(string) (int64, error) {
	return 0, nil
}
