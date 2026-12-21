package logging

import (
	"io"
	"path/filepath"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	log "github.com/sirupsen/logrus"
	"gopkg.in/natefinch/lumberjack.v2"
)

// ServiceLogs owns HTTP access logs and live subscriptions for one embedded
// server. Process log entries cannot be attributed to a service reliably.
type ServiceLogs struct {
	dir    string
	logger *log.Logger
	broker *LiveLogBroker
	mu     sync.Mutex
	output *lumberjack.Logger
	closed bool
}

func NewServiceLogs(dir string, cfg *config.Config) (*ServiceLogs, error) {
	s := &ServiceLogs{dir: dir, logger: log.New(), broker: newLiveLogBroker()}
	s.logger.SetOutput(io.Discard)
	s.logger.SetFormatter(&LogFormatter{})
	s.logger.AddHook(s.broker)
	commit, err := s.Prepare(cfg)
	if err != nil {
		return nil, err
	}
	commit()
	return s, nil
}

func (s *ServiceLogs) Directory() string      { return s.dir }
func (s *ServiceLogs) Broker() *LiveLogBroker { return s.broker }

func (s *ServiceLogs) Middleware() (gin.HandlerFunc, gin.HandlerFunc) {
	return ginLogger(s.logger), ginRecovery(s.logger)
}

// Prepare checks the target without changing a writer, log level or
// subscription. The reload transaction calls the returned function on commit.
func (s *ServiceLogs) Prepare(cfg *config.Config) (func(), error) {
	if err := prepareLogDirectory(cfg, s.dir); err != nil {
		return nil, err
	}
	enabled, detail := cfg.RemoteManagement.LiveLogs.Enabled, cfg.RemoteManagement.Diagnostics.ResolvedDetailLevel()
	file, debug := cfg.LoggingToFile, cfg.Debug
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.closed {
			return
		}
		if debug {
			s.logger.SetLevel(log.DebugLevel)
		} else {
			s.logger.SetLevel(log.InfoLevel)
		}
		s.broker.SetConfiguration(enabled, detail)
		if file && s.output == nil {
			s.output = newMainLogWriter(filepath.Join(s.dir, MainLogName))
			s.logger.SetOutput(s.output)
		}
		if !file {
			s.closeWriterLocked()
		}
	}, nil
}

func (s *ServiceLogs) closeWriterLocked() {
	if s.output != nil {
		s.logger.SetOutput(io.Discard)
		_ = s.output.Close()
		s.output = nil
	}
}

func (s *ServiceLogs) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.broker.SetEnabled(false)
	s.closeWriterLocked()
}
