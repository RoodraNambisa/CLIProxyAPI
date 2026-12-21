package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	log "github.com/sirupsen/logrus"
)

const cooldownDir = ".cli-proxy-api/cooldowns"
const maxCooldownBytes = 1 << 20

// Only the recovery data is durable. No credential fields, diagnostic bodies,
// headers, manual disables or lifecycle decisions belong in the sidecar.
type savedCooldown struct {
	Until             time.Time `json:"until"`
	Status            int       `json:"status,omitempty"`
	Quota             bool      `json:"quota,omitempty"`
	Backoff           int       `json:"backoff,omitempty"`
	Strikes           int       `json:"strikes,omitempty"`
	Image             bool      `json:"image,omitempty"`
	Fixed             bool      `json:"fixed,omitempty"`
	TemporaryCapacity bool      `json:"temporary_capacity,omitempty"`
}
type cooldownStatus struct {
	Version  int                      `json:"version"`
	Identity string                   `json:"identity"`
	Auth     *savedCooldown           `json:"auth,omitempty"`
	Models   map[string]savedCooldown `json:"models,omitempty"`
}

// Index once at startup. Clean credentials need neither a stat per credential
// on startup nor a filesystem operation after successful requests.
type cooldownFiles struct {
	dir   string
	known sync.Map
	locks [64]sync.Mutex
}

func (m *Manager) configureCooldownFiles(cfg *config.Config) {
	if !cfg.SaveCooldownStatus || strings.TrimSpace(cfg.AuthDir) == "" {
		m.cooldowns.Store(nil)
		return
	}
	dir := filepath.Clean(cfg.AuthDir)
	if active := m.cooldowns.Load(); active != nil && active.dir == dir {
		return
	}
	files := &cooldownFiles{dir: dir}
	if root, err := os.OpenRoot(dir); err == nil {
		entries, errRead := fs.ReadDir(root.FS(), cooldownDir)
		if errRead != nil && !errors.Is(errRead, fs.ErrNotExist) {
			log.Warn("could not index cooldown files")
		}
		for _, entry := range entries {
			if entry.Type().IsRegular() && strings.HasSuffix(entry.Name(), ".cds") {
				files.known.Store(entry.Name(), [32]byte{})
			}
		}
		if errClose := root.Close(); errClose != nil {
			log.Warn("could not close cooldown directory")
		}
	}
	m.cooldowns.Store(files)
	// On a hot enable the live state takes precedence over any old files.
	m.mu.RLock()
	ids := make([]string, 0, m.credentials.count())
	for id := range m.credentials.all {
		ids = append(ids, id)
	}
	m.mu.RUnlock()
	for _, id := range ids {
		m.syncCooldownStatus(id)
	}
}

func cooldownName(id string) string {
	hash := sha256.Sum256([]byte(id))
	return hex.EncodeToString(hash[:]) + ".cds"
}

func cooldownIdentity(a *Auth) string {
	subject := fillOrderIdentity(a)
	if subject == "" {
		subject = strings.Join([]string{metadataStringValue(a.Metadata, "account_id"), metadataStringValue(a.Metadata, "email"), a.Attributes["api_key"]}, "\x00")
		if subject == "\x00\x00" {
			subject = authSourceHash(a)
		}
	}
	sum := sha256.Sum256([]byte(strings.Join([]string{a.ID, a.Provider, a.Attributes["base_url"], subject}, "\x00")))
	return hex.EncodeToString(sum[:])
}

func (rules cooldownRulesSnapshot) snapshotCooldown(a *Auth, now time.Time) cooldownStatus {
	var record cooldownStatus
	if a == nil || a.Disabled || a.Status == StatusDisabled || rules.disabledFor(a) {
		return record
	}
	capture := func(deadline time.Time, err *Error, quota QuotaState, fixed bool) savedCooldown {
		return savedCooldown{
			Until: deadline.UTC(), Fixed: fixed, Status: statusCodeFromResult(err),
			Quota: quota.Exceeded, Backoff: quota.BackoffLevel, Strikes: quota.StrikeCount,
			Image:             quota.Reason == "chatgpt_web_image_quota",
			TemporaryCapacity: err != nil && temporaryCapacityCode(err.Code),
		}
	}
	if hasActiveAuthWideCooldown(a, now) {
		value := capture(a.NextRetryAfter, a.LastError, a.Quota, a.fixedCooldown)
		record.Auth = &value
	}
	for model, state := range a.ModelStates {
		if state == nil || state.Status == StatusDisabled || !state.Unavailable || !state.NextRetryAfter.After(now) {
			continue
		}
		if record.Models == nil {
			record.Models = make(map[string]savedCooldown)
		}
		record.Models[model] = capture(state.NextRetryAfter, state.LastError, state.Quota, state.fixedCooldown)
	}
	if record.Auth != nil || len(record.Models) > 0 {
		record.Version = 1
		record.Identity = cooldownIdentity(a)
	}
	return record
}

func (m *Manager) syncCooldownStatus(id string) {
	files := m.cooldowns.Load()
	if files == nil {
		return
	}
	name := cooldownName(id)
	// Async results, manual clears and replacements use different mutation
	// locks. Read the latest installed state only after serializing the writer.
	lock := &files.locks[int(name[0])%len(files.locks)]
	lock.Lock()
	defer lock.Unlock()
	if m.cooldowns.Load() != files {
		return
	}
	m.mu.RLock()
	record := m.requestCooldownRules().snapshotCooldown(m.credentials.get(id), time.Now())
	m.mu.RUnlock()
	if err := files.write(name, record); err != nil {
		log.Warn("could not persist local cooldown")
	}
}

func (files *cooldownFiles) write(name string, record cooldownStatus) error {
	previous, exists := files.known.Load(name)
	var data []byte
	var digest [32]byte
	if record.Version == 0 {
		if !exists {
			return nil
		}
	} else {
		var err error
		data, err = json.Marshal(record)
		if err != nil {
			return err
		}
		if len(data) > maxCooldownBytes {
			return errors.New("cooldown record too large")
		}
		digest = sha256.Sum256(data)
		if exists && previous == digest {
			return nil
		}
	}
	root, err := os.OpenRoot(files.dir)
	if err != nil {
		return err
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.Warn("could not close cooldown directory")
		}
	}()
	path := filepath.Join(cooldownDir, name)
	if record.Version == 0 {
		if errRemove := root.Remove(path); errRemove != nil && !errors.Is(errRemove, fs.ErrNotExist) {
			return errRemove
		}
		files.known.Delete(name)
		return nil
	}
	if errDir := root.MkdirAll(cooldownDir, 0700); errDir != nil {
		return errDir
	}
	temp := path + "." + rand.Text() + ".tmp"
	file, errOpen := root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if errOpen != nil {
		return errOpen
	}
	_, errWrite := file.Write(data)
	if errWrite = errors.Join(errWrite, file.Close()); errWrite == nil {
		errWrite = root.Rename(temp, path)
	}
	if errWrite != nil {
		_ = root.Remove(temp)
		return errWrite
	}
	files.known.Store(name, digest)
	return nil
}

func (m *Manager) restoreCooldownStatus(a *Auth) {
	files := m.cooldowns.Load()
	if files == nil || a == nil {
		return
	}
	name := cooldownName(a.ID)
	if _, ok := files.known.Load(name); !ok {
		return
	}
	root, err := os.OpenRoot(files.dir)
	if err != nil {
		return
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.Warn("could not close cooldown directory")
		}
	}()
	file, errOpen := root.Open(filepath.Join(cooldownDir, name))
	if errOpen != nil {
		return
	}
	data, errRead := io.ReadAll(io.LimitReader(file, maxCooldownBytes+1))
	if errRead = errors.Join(errRead, file.Close()); errRead != nil {
		return
	}
	var record cooldownStatus
	rules := m.requestCooldownRules()
	if len(data) <= maxCooldownBytes && json.Unmarshal(data, &record) == nil && record.Version == 1 && record.Identity == cooldownIdentity(a) && !a.Disabled && a.Status != StatusDisabled && !rules.disabledFor(a) && a.LifecycleSelectable() {
		rules.applySavedCooldown(a, record, time.Now())
	}
	files.known.Store(name, sha256.Sum256(data))
	if errWrite := files.write(name, rules.snapshotCooldown(a, time.Now())); errWrite != nil {
		log.Warn("could not prune local cooldown")
	}
}

func (rules cooldownRulesSnapshot) applySavedCooldown(a *Auth, record cooldownStatus, now time.Time) {
	restore := func(saved savedCooldown) *ModelState {
		if !saved.Until.After(now) || saved.Backoff < 0 || saved.Backoff > 63 || saved.Strikes < 0 {
			return nil
		}
		err := &Error{HTTPStatus: saved.Status, Message: "restored cooldown"}
		if saved.TemporaryCapacity {
			err.Code = transientRateLimitErrorCode
		}
		if !saved.Fixed && rules.cooldownSkippedForStatus(saved.Status) {
			if _, fixed := rules.fixedErrorCooldownForResult(err); !fixed {
				return nil
			}
		}
		state := &ModelState{Unavailable: true, Status: StatusError, LastError: err, NextRetryAfter: saved.Until, fixedCooldown: saved.Fixed, UpdatedAt: now}
		if saved.Quota {
			state.Quota = QuotaState{Exceeded: true, Reason: "quota", NextRecoverAt: saved.Until, BackoffLevel: saved.Backoff, StrikeCount: saved.Strikes}
			if saved.Image {
				state.Quota.Reason = "chatgpt_web_image_quota"
			}
		}
		return state
	}
	changed := false
	for model, saved := range record.Models {
		key := canonicalModelKey(model)
		if key == "" {
			continue
		}
		if prior := a.ModelStates[key]; prior != nil && (prior.Status == StatusDisabled || prior.NextRetryAfter.After(saved.Until)) {
			continue
		}
		if state := restore(saved); state != nil {
			*ensureModelState(a, key) = *state
			changed = true
		}
	}
	if record.Auth != nil && (!hasActiveAuthWideCooldown(a, now) || a.NextRetryAfter.Before(record.Auth.Until)) {
		if state := restore(*record.Auth); state != nil {
			a.Unavailable = true
			a.CooldownScope = cooldownScopeAuth
			a.fixedCooldown = state.fixedCooldown
			a.LastError = state.LastError
			a.NextRetryAfter = state.NextRetryAfter
			a.Quota = state.Quota
			changed = true
		}
	}
	if changed {
		updateAggregatedAvailability(a, now)
		a.Status = StatusError
	}
}
