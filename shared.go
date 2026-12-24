package metrics

import (
	"errors"
	"fmt"
	"maps"
	"net"
	"net/url"
	"strconv"
	"strings"
)

const defaultMaxSeries = 1000

// Shared holds the settings for counters and histograms that several apps add up in one Redis.
type Shared struct {
	// URL is the address of an unencrypted Redis, like redis://user:password@localhost:6379/0. A user
	// name without a password logs in as the default user.
	URL string
	// Prefix is the text that every Redis key starts with. Empty means "metrics:".
	Prefix string
	// Namespace is put before the name of every shared metric with an underscore. It is separate
	// from Config.Namespace. An empty one leaves names as they are.
	Namespace string
	// DefaultLabels are name and value pairs that every shared metric gets. Their order is part of
	// the definition the apps share.
	DefaultLabels [][2]string
	// MaxSeries is how many series each metric may have in Redis. Zero means 1000, and a negative
	// number means no limit.
	MaxSeries int
	// MaxSeriesFor holds other limits for single metrics, by their name without the namespace. Zero
	// or a negative number means no limit.
	MaxSeriesFor map[string]int
}

type store struct {
	address   address
	prefix    string
	namespace string
	defaults  [][2]string
	limit     int
	limits    map[string]int
}

func newStore(settings *Shared) (*store, error) {
	if settings.Namespace != "" && !isMetricName(settings.Namespace) {
		return nil, fmt.Errorf("invalid shared namespace [%s]", settings.Namespace)
	}
	defaults, err := cleanDefaultLabels("shared default label", settings.DefaultLabels)
	if err != nil {
		return nil, err
	}
	address, err := parseAddress(settings.URL)
	if err != nil {
		return nil, err
	}
	s := &store{
		address:   address,
		prefix:    settings.Prefix,
		namespace: settings.Namespace,
		defaults:  defaults,
		limit:     settings.MaxSeries,
		limits:    maps.Clone(settings.MaxSeriesFor),
	}
	if s.prefix == "" {
		s.prefix = "metrics:"
	}
	if s.limit == 0 {
		s.limit = defaultMaxSeries
	}
	return s, nil
}

func (s *store) maxSeries(key string) int {
	limit, ok := s.limits[key]
	if !ok {
		limit = s.limit
	}
	return max(limit, 0)
}

type address struct {
	host     string
	username string
	password string
	database int
}

func parseAddress(text string) (address, error) {
	invalid := errors.New("the Redis address is not valid")
	parsed, err := url.Parse(text)
	if err != nil {
		return address{}, invalid
	}
	switch parsed.Scheme {
	case "redis", "valkey":
	case "rediss", "valkeys":
		return address{}, errors.New("encrypted Redis connections (rediss://) are not supported")
	default:
		return address{}, invalid
	}

	port := uint64(6379)
	if parsed.Port() != "" {
		port, err = strconv.ParseUint(parsed.Port(), 10, 16)
	}
	if err != nil || port == 0 || parsed.Hostname() == "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return address{}, invalid
	}
	database := uint64(0)
	if path := strings.TrimPrefix(parsed.Path, "/"); path != "" {
		if database, err = strconv.ParseUint(path, 10, 31); err != nil {
			return address{}, invalid
		}
	}
	password, _ := parsed.User.Password()
	return address{
		host:     net.JoinHostPort(parsed.Hostname(), strconv.FormatUint(port, 10)),
		username: parsed.User.Username(),
		password: password,
		database: int(database),
	}, nil
}

type sharedMetric struct {
	name    string
	keys    [4]string
	meta    string
	limit   int
	buckets []string
}

func newSharedMetric(d *definition, prefix string, limit int) *sharedMetric {
	labels := append([]string{}, d.labels...)
	for _, label := range d.defaults {
		labels = append(labels, label[0])
	}
	help := strings.NewReplacer(`\`, `\\`, "\n", `\n`).Replace(replaceInvalid(d.help, len(d.help)))
	meta := fmt.Sprintf(`{"name":%s,"help":%s,"type":"%s","labelNames":%s`,
		jsonString(d.name), jsonString(help), d.kind, jsonStrings(labels))

	var bounds []string
	if d.kind == kindHistogram {
		for _, bound := range d.buckets {
			bounds = append(bounds, number(bound))
		}
		meta += fmt.Sprintf(`,"buckets":[%s]`, strings.Join(bounds, ","))
		bounds = append(bounds, `"+Inf"`)
	}
	for i, bound := range bounds {
		bounds[i] = fmt.Sprintf(`{"b":%s,"labelValues":`, bound)
	}

	tag := hashTag(prefix)
	return &sharedMetric{
		name: d.name,
		keys: [4]string{
			fmt.Sprintf("%s:%s:%s", tag, d.kind, d.name),
			fmt.Sprintf("%s%s_METRIC_KEYS", tag, d.kind),
			fmt.Sprintf("%sseries:%s", tag, d.name),
			tag + "layout",
		},
		meta:    meta + "}",
		limit:   limit,
		buckets: bounds,
	}
}

func hashTag(prefix string) string {
	name := strings.NewReplacer("{", "", "}", "").Replace(prefix)
	if name == "" {
		name = "metrics"
	}
	return "{" + name + "}"
}
