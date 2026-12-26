package migration

import "testing"

func TestWaitingForLock(t *testing.T) {
	for state, want := range map[string]bool{
		"Waiting for table metadata lock": true,
		"Waiting for backup lock":         true,
		"Waiting for global read lock":    true,
		"Waiting for table flush":         true,
		// 与锁无关，提示去结束其他事务会误导
		"Waiting for semi-sync ACK from replica": false,
		"waiting for handler commit":             false,
		"copy to tmp table":                      false,
		"executing":                              false,
	} {
		if got := waitingForLock(state); got != want {
			t.Errorf("waitingForLock(%q) = %v", state, got)
		}
	}
}
