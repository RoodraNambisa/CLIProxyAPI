package sentinel

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

const (
	sentinelSDKVersion    = "20260219f9f6"
	sentinelSDKURL        = "https://sentinel.openai.com/sentinel/" + sentinelSDKVersion + "/sdk.js"
	sentinelSDKSHA256     = "4f8ef8d5870894fd0101fc40ff45ea13c0f8e25c71c2ba28e5df5baf98babbb5"
	sentinelErrorPrefix   = "wQ8Lk5FbGpA2NcR9dShT6gYjU7VxZ4D"
	defaultPoWMaxAttempts = 500_000
)

type Generator struct {
	locale             *browserprofile.Locale
	timezone           browserprofile.Timezone
	deviceID           string
	persona            browserprofile.Persona
	browserEnvironment browserprofile.EnvironmentIdentity
	sid                string
	random             io.Reader
	now                func() time.Time
	maxAttempts        int
}

func NewGenerator(deviceID string, persona browserprofile.Persona, reader io.Reader, now func() time.Time) (*Generator, error) {
	return NewGeneratorWithEnvironment(deviceID, persona, browserprofile.EnvironmentIdentity{}, reader, now)
}

// NewGeneratorWithEnvironment creates a proof generator bound to one
// immutable transport Persona and one stable browser environment.
func NewGeneratorWithEnvironment(deviceID string, persona browserprofile.Persona, browserEnvironment browserprofile.EnvironmentIdentity, reader io.Reader, now func() time.Time) (*Generator, error) {
	if strings.TrimSpace(deviceID) == "" {
		return nil, fmt.Errorf("sentinel device ID is empty")
	}
	deviceID = strings.TrimSpace(deviceID)
	persona = browserprofile.CanonicalPersona(persona)
	if _, ok := browserprofile.Slot(persona, browserEnvironment); !ok {
		browserEnvironment = browserprofile.IdentityForSeed(persona, deviceID)
	}
	if now == nil {
		now = time.Now
	}
	sid, err := browserprofile.GenerateDeviceID(reader)
	if err != nil {
		return nil, fmt.Errorf("generate sentinel session ID: %w", err)
	}
	return &Generator{
		deviceID:           deviceID,
		persona:            persona,
		browserEnvironment: browserEnvironment,
		sid:                sid,
		random:             randomReader(reader),
		now:                now,
		maxAttempts:        defaultPoWMaxAttempts,
	}, nil
}

func (generator *Generator) GenerateRequirementsToken() (string, error) {
	configuration, err := generator.configuration()
	if err != nil {
		return "", err
	}
	configuration[3] = 1
	randomValue, err := generator.randomFloat64()
	if err != nil {
		return "", err
	}
	configuration[9] = math.RoundToEven(5 + randomValue*45)
	payload, err := base64JSON(configuration)
	if err != nil {
		return "", err
	}
	return "gAAAAAC" + payload, nil
}

func (generator *Generator) GenerateProof(seed, difficulty string) (string, error) {
	return generator.GenerateProofContext(context.Background(), seed, difficulty)
}

func (generator *Generator) GenerateProofContext(ctx context.Context, seed, difficulty string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	startedAt := generator.now()
	configuration, err := generator.configuration()
	if err != nil {
		return "", err
	}
	difficulty = strings.TrimSpace(difficulty)
	if difficulty == "" {
		difficulty = "0"
	}
	for attempt := 0; attempt < generator.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		configuration[3] = attempt
		configuration[9] = math.RoundToEven(float64(generator.now().Sub(startedAt).Microseconds()) / 1000)
		payload, err := base64JSON(configuration)
		if err != nil {
			return "", err
		}
		hash := fnv1a32(seed + payload)
		prefixLength := len(difficulty)
		if prefixLength > len(hash) {
			prefixLength = len(hash)
		}
		if hash[:prefixLength] <= difficulty {
			return "gAAAAAB" + payload + "~S", nil
		}
	}
	failure, err := base64JSON("None")
	if err != nil {
		return "", err
	}
	return "gAAAAAB" + sentinelErrorPrefix + failure, nil
}

func (generator *Generator) configuration() ([]any, error) {
	profile := resolveSentinelBrowserProfile(ConversationTurnstileEnvironment{
		Persona:            generator.persona,
		BrowserEnvironment: generator.browserEnvironment,
		DeviceID:           generator.deviceID,
	})
	perfRandom, err := generator.randomFloat64()
	if err != nil {
		return nil, err
	}
	perfNow := 1000 + perfRandom*49_000
	firstRandom, err := generator.randomFloat64()
	if err != nil {
		return nil, err
	}
	secondRandom, err := generator.randomFloat64()
	if err != nil {
		return nil, err
	}
	prototypeProbe, err := randomChoice(generator.random, []string{
		"vendorSub-undefined", "plugins-undefined", "mimeTypes-undefined", "hardwareConcurrency-undefined",
	})
	if err != nil {
		return nil, err
	}
	documentProbe, err := randomChoice(generator.random, []string{
		"location", "implementation", "URL", "documentURI", "compatMode",
	})
	if err != nil {
		return nil, err
	}
	windowProbe, err := randomChoice(generator.random, []string{
		"Object", "Function", "Array", "Number", "parseFloat", "undefined",
	})
	if err != nil {
		return nil, err
	}
	randomHardware, err := randomChoice(generator.random, []int{4, 8, 12, 16})
	if err != nil {
		return nil, err
	}
	hardware := profile.hardwareConcurrency
	if hardware <= 0 {
		hardware = randomHardware
	}
	now := generator.now()
	zone, errZone := generator.timezone.Normalized()
	if errZone != nil {
		return nil, errZone
	}
	lang := generator.persona.Language
	if generator.locale != nil {
		lang = generator.locale.Language
	}
	return []any{
		fmt.Sprintf("%dx%d", profile.screenWidth, profile.screenHeight),
		zone.DateString(now),
		uint64(profile.jsHeapSizeLimit),
		firstRandom,
		generator.persona.UserAgent,
		sentinelSDKURL,
		nil,
		nil,
		lang,
		secondRandom,
		prototypeProbe,
		documentProbe,
		windowProbe,
		perfNow,
		generator.sid,
		"",
		hardware,
		float64(now.UnixMilli()) - perfNow,
	}, nil
}

func (generator *Generator) randomFloat64() (float64, error) {
	var value [8]byte
	if _, err := io.ReadFull(generator.random, value[:]); err != nil {
		return 0, fmt.Errorf("read sentinel random value: %w", err)
	}
	return float64(binary.BigEndian.Uint64(value[:])>>11) / float64(uint64(1)<<53), nil
}

func randomChoice[T any](reader io.Reader, values []T) (T, error) {
	var zero T
	if len(values) == 0 {
		return zero, fmt.Errorf("sentinel random choice has no values")
	}
	var value [8]byte
	if _, err := io.ReadFull(reader, value[:]); err != nil {
		return zero, fmt.Errorf("read sentinel random choice: %w", err)
	}
	return values[binary.BigEndian.Uint64(value[:])%uint64(len(values))], nil
}

func base64JSON(value any) (string, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("encode sentinel payload: %w", err)
	}
	return base64.StdEncoding.EncodeToString(payload), nil
}

func fnv1a32(value string) string {
	hash := uint32(2_166_136_261)
	for _, character := range value {
		if character > 0xffff {
			high, low := utf16.EncodeRune(character)
			hash ^= uint32(high)
			hash *= 16_777_619
			character = low
		}
		hash ^= uint32(character)
		hash *= 16_777_619
	}
	hash ^= hash >> 16
	hash *= 2_246_822_507
	hash ^= hash >> 13
	hash *= 3_266_489_909
	hash ^= hash >> 16
	return fmt.Sprintf("%08x", hash)
}

func randomReader(source io.Reader) io.Reader {
	if source == nil {
		return rand.Reader
	}
	return source
}
