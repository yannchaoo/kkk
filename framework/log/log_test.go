package log

import "testing"

func TestSetupZap(t *testing.T) {
	defer Reset()
	if err := SetupZap(ZapConfig{Production: false, Level: "debug"}); err != nil {
		t.Fatalf("setup zap: %v", err)
	}
	// 各等级写入不应 panic。
	Info.Printf("info message")
	Warn.Printf("warn message")
	Error.Printf("error message")
	_ = Sync()
	Reset()
}

func TestResetRestoresDefault(t *testing.T) {
	defer Reset()
	if err := SetupZap(ZapConfig{Production: true}); err != nil {
		t.Fatal(err)
	}
	Reset()
	// Reset 后仍可正常写（标准库后端）。
	Info.Printf("after reset")
}
