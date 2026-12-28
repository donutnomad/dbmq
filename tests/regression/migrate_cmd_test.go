//go:build integration

package regression

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// output 收集子进程的输出，可以在它运行时读取
type output struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.Write(p)
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.String()
}

// migrateCmd 编译迁移程序，返回对 db 运行它的命令
func migrateCmd(t *testing.T, db *gorm.DB) func(args ...string) (*exec.Cmd, *output) {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "dbmq-migrate")
	out, err := exec.Command("go", "build", "-o", bin, "../../cmd/dbmq-migrate").CombinedOutput()
	require.NoError(t, err, string(out))
	cfg, err := mysqldriver.ParseDSN(os.Getenv(envMySQLDSN))
	require.NoError(t, err)
	require.NoError(t, db.Raw("SELECT DATABASE()").Scan(&cfg.DBName).Error)
	return func(args ...string) (*exec.Cmd, *output) {
		cmd, out := exec.Command(bin, args...), new(output)
		cmd.Dir = filepath.Dir(bin) // 进度文件写在当前目录
		cmd.Env = append(os.Environ(), "DBMQ_MYSQL_DSN="+cfg.FormatDSN())
		cmd.Stdout, cmd.Stderr = out, out
		return cmd, out
	}
}

// 选项写在操作之后时，不得忽略它而直接开始迁移。
func TestMigrateCmd_Arguments(t *testing.T) {
	t.Parallel()
	db := newLegacyDB(t, 3, 1)
	command := migrateCmd(t, db)
	for _, args := range [][]string{{}, {"up", "--help"}, {"up", "-force"}, {"down", "--dry-run"}, {"up", "down"}, {"UP"}} {
		cmd, out := command(args...)
		require.Error(t, cmd.Run(), "%q", args)
		require.Contains(t, out.String(), "用法", "%q", args)
		require.True(t, tableExists(t, db, "mq_consumer_group_consumption_progress"), "%q 不得修改表结构", args)
	}
	cmd, out := command("-force", "up")
	require.NoError(t, cmd.Run(), out)
	require.False(t, tableExists(t, db, "mq_consumer_group_consumption_progress"))
}

// 被未结束的事务挡住时须有提示；此时中断（Ctrl-C、终端断开）后立即退出，重新执行即可完成。
func TestMigrateCmd_BlockedAndInterrupted(t *testing.T) {
	t.Parallel()
	db := newLegacyDB(t, 3, 1)
	command := migrateCmd(t, db)
	for _, step := range []struct {
		action string
		signal os.Signal
	}{{"up", syscall.SIGHUP}, {"down", os.Interrupt}} {
		blocker := db.Begin()
		defer blocker.Rollback() // 否则断言失败时，删除临时库会一直等待它
		require.NoError(t, blocker.Exec("SELECT * FROM mq_messages LIMIT 1").Error)

		cmd, out := command("-force", step.action)
		require.NoError(t, cmd.Start())
		exited := make(chan error, 1)
		go func() { exited <- cmd.Wait() }()
		waiting := assert.Eventually(t, func() bool { return strings.Contains(out.String(), "正在等待锁") }, 20*time.Second, 50*time.Millisecond)
		require.NoError(t, cmd.Process.Signal(step.signal))
		select {
		case err := <-exited:
			require.Error(t, err)
			require.Contains(t, out.String(), "已中断，请重新执行 "+step.action)
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
			t.Fatalf("中断后没有退出: %s", out)
		}
		require.True(t, waiting, out)
		require.NoError(t, blocker.Rollback().Error)

		cmd, out = command("-force", step.action)
		require.NoError(t, cmd.Run(), out)
		require.Equal(t, step.action == "up", tableExists(t, db, "mq_consumer_group_progress"))
	}
}

// 带参数的语句由预处理语句执行，它执行很久时也须有输出。
func TestMigrateCmd_ReportsPreparedStatement(t *testing.T) {
	t.Parallel()
	db := newLegacyDB(t, 300, 1)
	command := migrateCmd(t, db)
	cmd, out := command("-force", "up")
	require.NoError(t, cmd.Run(), out)
	// 读取每行消息体约需 0.1 秒，使回滚前的检查执行很久
	require.NoError(t, db.Exec("ALTER TABLE mq_messages DROP COLUMN payload, ADD COLUMN payload LONGBLOB AS (IF(LENGTH(SHA2(REPEAT(topic, 30000000), 512)) = 0, '1', '2')) VIRTUAL").Error)
	cmd, out = command("-force", "down")
	require.NoError(t, cmd.Start())
	reported := assert.Eventually(t, func() bool { return strings.Contains(out.String(), "仍在执行") }, 15*time.Second, 50*time.Millisecond)
	require.NoError(t, cmd.Process.Signal(os.Interrupt))
	require.Error(t, cmd.Wait())
	require.True(t, reported, out)
	require.Contains(t, out.String(), "已中断")
}

// 终端断开时，nohup dbmq-migrate up | tee log 中的 tee 会退出，之后的输出无处可写，迁移仍须执行完。
func TestMigrateCmd_OutputClosed(t *testing.T) {
	t.Parallel()
	db := newLegacyDB(t, 3, 1)
	command := migrateCmd(t, db)
	blocker := db.Begin()
	defer blocker.Rollback()
	require.NoError(t, blocker.Exec("SELECT * FROM mq_messages LIMIT 1").Error)
	cmd, _ := command("-force", "up")
	r, w, err := os.Pipe()
	require.NoError(t, err)
	cmd.Stdout, cmd.Stderr = w, w
	require.NoError(t, cmd.Start())
	require.NoError(t, w.Close())
	require.NoError(t, r.Close())
	time.Sleep(7 * time.Second) // 期间至少报告一次正在等待锁
	require.NoError(t, blocker.Rollback().Error)
	require.NoError(t, cmd.Wait())
	require.True(t, tableExists(t, db, "mq_consumer_group_progress"))
}

// 重建消息表时须输出百分比与预计剩余时间，并写入进度文件。
func TestMigrateCmd_Progress(t *testing.T) {
	t.Parallel()
	db := newLegacyDB(t, 100, 1)
	require.NoError(t, db.Exec("UPDATE mq_messages SET message_key = 'k'").Error)
	// 复制每行约需 0.1 秒
	require.NoError(t, db.Exec("ALTER TABLE mq_messages ADD COLUMN slow INT AS (LENGTH(SHA2(REPEAT(message_key, 30000000), 512))) STORED").Error)
	cmd, out := migrateCmd(t, db)("-force", "-log", "progress.log", "up")
	require.NoError(t, cmd.Run(), out)
	require.Regexp(t, `重建消息表" .*进度=\d+\.\d% 已处理行数=\d+ 总行数=100 .*预计还需=\d+s`, out.String())
	file, err := os.ReadFile(filepath.Join(cmd.Dir, "progress.log"))
	require.NoError(t, err)
	require.Equal(t, out.String(), string(file))
}

// 进度文件无法写入时，须在修改数据库之前报错。
func TestMigrateCmd_LogNotWritable(t *testing.T) {
	t.Parallel()
	db := newLegacyDB(t, 3, 1)
	cmd, out := migrateCmd(t, db)("-force", "-log", "no-such-dir/progress.log", "up")
	require.Error(t, cmd.Run())
	require.Contains(t, out.String(), "无法写入进度文件")
	require.True(t, tableExists(t, db, "mq_consumer_group_consumption_progress"))
}
