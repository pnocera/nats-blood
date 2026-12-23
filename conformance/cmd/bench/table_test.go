package main

import (
	"strings"
	"testing"
)

func TestMarkdown(t *testing.T) {
	*markdown = true
	defer func() { *markdown = false }()
	list := servers{{name: "Go"}, {name: "Blood"}}
	sample := func(a, b []float64) map[string][]float64 { return map[string][]float64{"Go": a, "Blood": b} }
	cases := []*benchCase{
		{name: "1:1", size: 4096, samples: map[string]map[string][]float64{rate: sample([]float64{1360, 924, 1095}, []float64{1782, 2493, 1285})}},
		{name: "1 caller", callers: 1, size: 16, samples: map[string]map[string][]float64{
			requests: sample([]float64{2000}, []float64{3000}), p50: sample([]float64{400}, []float64{300}),
			p99: sample([]float64{0}, []float64{1}), longest: sample([]float64{1234567, 1}, []float64{1, 1}),
		}},
	}
	var sb strings.Builder
	print(&sb, list, cases)
	for _, want := range []string{
		"### Throughput\n",
		"| Case | Payload | Go | Blood | Blood / Go |\n|---|---|---|---|---|\n| 1:1 | 4 KiB | 1,095 (924–1,360) | 1,782 (1,285–2,493) | ×1.63 |\n",
		"### Request/reply\n",
		"| 1 caller | 16 B | 2,000 | 3,000 | ×1.50 |\n",
		"| Case | Payload | p50 Go | p50 Blood | p50 Blood / Go | p99 Go |",
		"| 1 caller | 16 B | 400 | 300 | ×0.75 | 0 | 1 | – | 617,284 (1–1,234,567) | 1 (1–1) | ×0.00 |\n",
	} {
		if !strings.Contains(sb.String(), want) {
			t.Errorf("missing: %q\nin:\n%s", want, &sb)
		}
	}
}
