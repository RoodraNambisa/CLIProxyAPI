package logging

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementdiag"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	log "github.com/sirupsen/logrus"
	"gopkg.in/natefinch/lumberjack.v2"
)

var (
	setupOnce      sync.Once
	writerMu       sync.Mutex
	logWriter      *lumberjack.Logger
	ginInfoWriter  *io.PipeWriter
	ginErrorWriter *io.PipeWriter
)

// LogFormatter defines a custom log format for logrus.
// This formatter adds timestamp, level, request ID, and source location to each log entry.
// Format: [2025-12-23 20:14:04] [debug] [manager.go:524] | a1b2c3d4 | Use API key sk-9...0RHO for model gpt-5.2
type LogFormatter struct{}

// logFieldOrder defines the display order for common log fields.
var logFieldOrder = []string{"request_id", "provider", "auth_name", "auth_index", "model", "stage", "error_origin", "policy", "code", "status", "upstream_stage", "upstream_code", "upstream_status", "upstream_request_id", "response_type", "content_type", "target_host", "target_path", "cf_ray", "response_text", "response_body", "response_body_truncated", "version", "mode", "budget", "level", "original_mode", "original_value", "min", "max", "clamped_to", "error"}

// Format renders a single log entry with custom formatting.
func (m *LogFormatter) Format(entry *log.Entry) ([]byte, error) {
	buffer := entry.Buffer
	if buffer == nil {
		buffer = &bytes.Buffer{}
	}
	timestamp := entry.Time
	message := strings.TrimRight(entry.Message, "\r\n")
	reqID, _ := entry.Data["request_id"].(string)
	if reqID == "" {
		reqID = "--------"
	}
	// Keep the short level labels padded to five columns.
	var level string
	switch entry.Level {
	case log.InfoLevel:
		level = "info "
	case log.WarnLevel:
		level = "warn "
	default:
		level = entry.Level.String()
	}

	// Custom fields may reference the output buffer, so finish formatting
	// before changing it. Longer fields and headers grow beyond the scratch space.
	var fieldBuf [192]byte
	fields := appendLogFields(fieldBuf[:0], entry)
	var headerBuf [96]byte
	header := append(headerBuf[:0], '[')
	header = timestamp.AppendFormat(header, time.DateTime)
	header = append(header, "] ["...)
	header = append(header, reqID...)
	header = append(header, "] ["...)
	header = append(header, level...)
	header = append(header, "] "...)
	if entry.Caller != nil {
		header = append(header, '[')
		header = append(header, filepath.Base(entry.Caller.File)...)
		header = append(header, ':')
		header = strconv.AppendInt(header, int64(entry.Caller.Line), 10)
		header = append(header, "] "...)
	}
	// Reserve only the final line length. Keep any unread caller prefix.
	if size := len(header) + len(message) + len(fields) + 1; size > buffer.Available() {
		buffer.Grow(size)
	}
	buffer.Write(header)
	buffer.WriteString(message)
	buffer.Write(fields)
	buffer.WriteByte('\n')
	return buffer.Bytes(), nil
}

func appendLogFieldName(dst []byte, key string) []byte {
	dst = append(dst, ' ')
	dst = append(dst, key...)
	return append(dst, '=')
}

// appendLogFields emits only allowlisted fields in their configured order.
func appendLogFields(dst []byte, entry *log.Entry) []byte {
	if len(entry.Data) == 0 {
		return dst
	}
	for _, key := range logFieldOrder {
		v, ok := entry.Data[key]
		if !ok {
			continue
		}
		switch key {
		case "response_body", "response_text":
			// Only explicit safe fallbacks may enter file/console logs.
			value, safe := v.(managementdiag.ManagementOnlyValue)
			if !safe || value.String() == "<management-only-diagnostic>" {
				continue
			}
			preview, truncated := managementdiag.ProcessResponseBody(value.String(), managementdiag.DetailLevelFull, 2048)
			dst = strconv.AppendQuote(appendLogFieldName(dst, key), preview)
			if truncated {
				dst = append(dst, " log_preview_truncated=true"...)
			}
		case "target_path", "target_host", "content_type", "cf_ray":
			value, _ := managementdiag.ProcessText(fmt.Sprint(v), managementdiag.DetailLevelSafe, 256)
			dst = strconv.AppendQuote(appendLogFieldName(dst, key), value)
		case "auth_name", "request_id", "upstream_request_id":
			value, isString := v.(string)
			if !isString {
				value = fmt.Sprint(v)
			}
			if value != "" && value != "--------" {
				dst = strconv.AppendQuote(appendLogFieldName(dst, key), value)
			}
		default:
			dst = appendLogFieldName(dst, key)
			switch value := v.(type) {
			case string:
				dst = append(dst, value...)
			case int:
				dst = strconv.AppendInt(dst, int64(value), 10)
			default:
				dst = fmt.Appendf(dst, "%v", value)
			}
		}
	}
	return dst
}

// SetupBaseLogger configures the shared logrus instance and Gin writers.
// It is safe to call multiple times; initialization happens only once.
func SetupBaseLogger() {
	setupOnce.Do(func() {
		log.SetOutput(os.Stdout)
		log.SetReportCaller(true)
		log.SetFormatter(&LogFormatter{})
		log.AddHook(globalLiveLogBroker)

		ginInfoWriter = log.StandardLogger().Writer()
		gin.DefaultWriter = ginInfoWriter
		ginErrorWriter = log.StandardLogger().WriterLevel(log.ErrorLevel)
		gin.DefaultErrorWriter = ginErrorWriter
		gin.DebugPrintFunc = func(format string, values ...interface{}) {
			format = strings.TrimRight(format, "\r\n")
			log.StandardLogger().Infof(format, values...)
		}

		log.RegisterExitHandler(closeLogOutputs)
	})
}

// isDirWritable checks if the specified directory exists and is writable by attempting to create and remove a test file.
func isDirWritable(dir string) bool {
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return false
	}

	testFile := filepath.Join(dir, ".perm_test")
	f, err := os.Create(testFile)
	if err != nil {
		return false
	}

	defer func() {
		_ = f.Close()
		_ = os.Remove(testFile)
	}()
	return true
}

// ResolveLogDirectory determines the directory used for application logs.
func ResolveLogDirectory(cfg *config.Config) string {
	logDir := "logs"
	if base := util.WritablePath(); base != "" {
		return filepath.Join(base, "logs")
	}
	if cfg == nil {
		return logDir
	}
	if !isDirWritable(logDir) {
		authDir, err := util.ResolveAuthDir(cfg.AuthDir)
		if err != nil {
			log.Warnf("Failed to resolve auth-dir %q for log directory: %v", cfg.AuthDir, err)
		}
		if authDir != "" {
			logDir = filepath.Join(authDir, "logs")
		}
	}
	return logDir
}

// ConfigureLogOutput switches the global log destination between rotating files and stdout.
// A background cleaner applies configured age and total-size retention to log files.
func ConfigureLogOutput(cfg *config.Config) error {
	SetupBaseLogger()
	if cfg == nil {
		return fmt.Errorf("logging: configuration unavailable")
	}

	writerMu.Lock()
	defer writerMu.Unlock()

	logDir := ResolveLogDirectory(cfg)

	protectedPath := ""
	if cfg.LoggingToFile {
		if err := os.MkdirAll(logDir, 0o755); err != nil {
			return fmt.Errorf("logging: failed to create log directory: %w", err)
		}
		if logWriter != nil {
			_ = logWriter.Close()
		}
		protectedPath = filepath.Join(logDir, "main.log")
		logWriter = &lumberjack.Logger{
			Filename:   protectedPath,
			MaxSize:    10,
			MaxBackups: 0,
			MaxAge:     0,
			Compress:   false,
		}
		log.SetOutput(logWriter)
	} else {
		if logWriter != nil {
			_ = logWriter.Close()
			logWriter = nil
		}
		log.SetOutput(os.Stdout)
	}

	configureLogDirCleanerLocked(logDir, cfg.LogsMaxTotalSizeMB, cfg.LogsRetentionDays, protectedPath)
	ConfigureManagementDiagnostics(
		cfg.RemoteManagement.LiveLogs.Enabled,
		cfg.RemoteManagement.Diagnostics.ResolvedDetailLevel(),
	)
	return nil
}

func closeLogOutputs() {
	writerMu.Lock()
	defer writerMu.Unlock()

	stopLogDirCleanerLocked()

	if logWriter != nil {
		_ = logWriter.Close()
		logWriter = nil
	}
	if ginInfoWriter != nil {
		_ = ginInfoWriter.Close()
		ginInfoWriter = nil
	}
	if ginErrorWriter != nil {
		_ = ginErrorWriter.Close()
		ginErrorWriter = nil
	}
}
