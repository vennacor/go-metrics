package metrics

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

type kind string

const (
	kindCounter   kind = "counter"
	kindGauge     kind = "gauge"
	kindHistogram kind = "histogram"
)

type definition struct {
	kind     kind
	key      string
	name     string
	help     string
	labels   []string
	defaults [][2]string
	buckets  []float64
}

func newDefinition(
	kind kind, namespace, key, help string, labels []string, defaults [][2]string, buckets []float64,
) (*definition, error) {
	name := key
	if namespace != "" {
		name = namespace + "_" + key
	}
	if !isMetricName(key) || !isMetricName(name) {
		return nil, fmt.Errorf("invalid metric name [%s]", key)
	}

	hasDefault := func(label string) bool {
		return slices.ContainsFunc(defaults, func(pair [2]string) bool { return pair[0] == label })
	}
	for i, label := range labels {
		if !isLabelName(label) {
			return nil, fmt.Errorf("metric [%s]: invalid label name [%s]", key, label)
		}
		if slices.Contains(labels[:i], label) {
			return nil, fmt.Errorf("metric [%s]: label [%s] is listed twice", key, label)
		}
		if hasDefault(label) {
			return nil, fmt.Errorf("metric [%s]: label [%s] is also a default label", key, label)
		}
	}

	if kind == kindHistogram {
		if slices.Contains(labels, "le") || hasDefault("le") {
			return nil, fmt.Errorf("histogram [%s] cannot use the label [le]", key)
		}
		if !areBuckets(buckets) {
			return nil, fmt.Errorf("histogram [%s]: buckets must be finite and ascending", key)
		}
	}

	return &definition{
		kind:     kind,
		key:      key,
		name:     name,
		help:     help,
		labels:   slices.Clone(labels),
		defaults: defaults,
		buckets:  slices.Clone(buckets),
	}, nil
}

func (d *definition) matches(other *definition) bool {
	return d.kind == other.kind && slices.Equal(d.labels, other.labels) && slices.Equal(d.buckets, other.buckets)
}

func (d *definition) check(labels []string, value float64) error {
	if len(labels) != len(d.labels) {
		takes := "no labels"
		switch names := strings.Join(d.labels, ", "); len(d.labels) {
		case 0:
		case 1:
			takes = fmt.Sprintf("1 label (%s)", names)
		default:
			takes = fmt.Sprintf("%d labels (%s)", len(d.labels), names)
		}
		return fmt.Errorf("metric [%s] takes %s, got %d", d.key, takes, len(labels))
	}
	if !isFinite(value) {
		return fmt.Errorf("metric [%s] only takes finite numbers", d.key)
	}
	if d.kind == kindCounter && value < 0 {
		return fmt.Errorf("counter [%s] cannot go down", d.key)
	}
	return nil
}

func isMetricName(name string) bool {
	for i, char := range []byte(name) {
		letter := char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char == '_' || char == ':'
		if !letter && (i == 0 || char < '0' || char > '9') {
			return false
		}
	}
	return name != ""
}

func isLabelName(name string) bool {
	return isMetricName(name) && !strings.Contains(name, ":") && !strings.HasPrefix(name, "__")
}

func cleanDefaultLabels(what string, labels [][2]string) ([][2]string, error) {
	labels = slices.Clone(labels)
	for i, label := range labels {
		if !isLabelName(label[0]) {
			return nil, fmt.Errorf("invalid %s name [%s]", what, label[0])
		}
		for _, other := range labels[:i] {
			if other[0] == label[0] {
				return nil, fmt.Errorf("%s [%s] is set twice", what, label[0])
			}
		}
		labels[i][1] = clean(label[1])
	}
	return labels, nil
}

func areBuckets(buckets []float64) bool {
	for i, bound := range buckets {
		if !isFinite(bound) || i > 0 && bound <= buckets[i-1] {
			return false
		}
	}
	return len(buckets) > 0
}

func isFinite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}
