package main

import (
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode/utf8"
)

// print writes the tables of PERFORMANCE.md: as Markdown, or aligned for a terminal.
func print(w io.Writer, list servers, cases []*benchCase) {
	having := func(metric string) (some []*benchCase) {
		for _, c := range cases {
			if c.samples[metric] != nil {
				some = append(some, c)
			}
		}
		return some
	}
	rates := func(title, text, metric string) {
		if some := having(metric); len(some) > 0 {
			section(w, title, text)
			table(w, list, some, metric)
		}
	}
	rates("Throughput", "Thousands of messages delivered per second, or published for \"publish only\".", rate)
	rates("Request/reply", "Requests per second.", requests)
	rates("Publishing without waiting", "Thousands of messages stored and acknowledged per second. One publisher has up to 1,000 of them on the way.", asyncRate)
	rates("Consuming", "Thousands of messages read per second by one pull consumer, from a stream filled before.", consumeRate)
	rates("Publishing one by one", "Messages per second. Each publisher waits for the acknowledgement before its next message.", oneByOne)
	if some := having(p50); len(some) > 0 {
		section(w, "", "Latency in microseconds. The maximum depends on a single message per round and varies a lot.")
		table(w, list, some, p50, p99, longest)
	}
	for _, c := range cases {
		for _, n := range c.notes {
			fmt.Fprintf(w, "\n%s, %s, %s", c.name, c.payload(), n)
		}
	}
	fmt.Fprintln(w)
}

func section(w io.Writer, title, text string) {
	if title != "" && *markdown {
		title = "### " + title
	}
	if title != "" {
		title = "\n" + title + "\n"
	}
	fmt.Fprintf(w, "%s\n%s\n\n", title, text)
}

func table(w io.Writer, list servers, cases []*benchCase, metrics ...string) {
	rows := [][]string{{"Case", "Payload"}}
	for _, m := range metrics {
		label := ""
		if len(metrics) > 1 {
			label = m + " "
		}
		for _, s := range list {
			rows[0] = append(rows[0], label+s.name)
		}
		for _, s := range list[1:] {
			rows[0] = append(rows[0], label+s.name+" / "+list[0].name)
		}
	}
	for _, c := range cases {
		row := []string{c.name, c.payload()}
		for _, m := range metrics {
			for _, s := range list {
				row = append(row, cell(c.samples[m][s.name]))
			}
			first := median(c.samples[m][list[0].name])
			for _, s := range list[1:] {
				row = append(row, ratio(median(c.samples[m][s.name]), first))
			}
		}
		rows = append(rows, row)
	}
	if *markdown {
		for i, row := range rows {
			fmt.Fprintf(w, "| %s |\n", strings.Join(row, " | "))
			if i == 0 {
				fmt.Fprintf(w, "|%s\n", strings.Repeat("---|", len(row)))
			}
		}
		return
	}
	for _, row := range rows {
		for i, text := range row {
			width := 0
			for _, r := range rows {
				width = max(width, utf8.RuneCountInString(r[i]))
			}
			fmt.Fprint(w, text, strings.Repeat(" ", width-utf8.RuneCountInString(text)+2))
		}
		fmt.Fprintln(w)
	}
}

func median(v []float64) float64 {
	v = slices.Sorted(slices.Values(v))
	n := len(v)
	return (v[(n-1)/2] + v[n/2]) / 2
}

// cell is the median, then the extremes when there are several rounds.
func cell(v []float64) string {
	if len(v) == 1 {
		return number(v[0])
	}
	return fmt.Sprintf("%s (%s–%s)", number(median(v)), number(slices.Min(v)), number(slices.Max(v)))
}

func ratio(a, b float64) string {
	if b == 0 {
		return "–"
	}
	return fmt.Sprintf("×%.2f", a/b)
}

func number(f float64) string {
	s := fmt.Sprintf("%.0f", f)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}
