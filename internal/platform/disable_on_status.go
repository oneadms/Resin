package platform

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// MaxDisableOnStatusCodes bounds the size of a platform's
// disable_on_status_codes list to keep validation and matching cheap.
const MaxDisableOnStatusCodes = 32

// Valid HTTP status-code range for the disable_on_status_codes rule.
const (
	minDisableOnStatusCode = 100
	maxDisableOnStatusCode = 599
)

// NormalizeDisableOnStatusCodes validates and normalizes a raw
// disable_on_status_codes list.
//
// Each entry must be an integer HTTP status code. Duplicates are removed,
// the result is sorted ascending, and an empty input yields a nil slice
// (rule disabled).
func NormalizeDisableOnStatusCodes(raw []string) ([]int, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if len(raw) > MaxDisableOnStatusCodes {
		return nil, fmt.Errorf(
			"disable_on_status_codes: at most %d codes are allowed",
			MaxDisableOnStatusCodes,
		)
	}
	seen := make(map[int]struct{}, len(raw))
	out := make([]int, 0, len(raw))
	for i, item := range raw {
		text := strings.TrimSpace(item)
		if text == "" {
			continue
		}
		code, err := strconv.Atoi(text)
		if err != nil {
			return nil, fmt.Errorf("disable_on_status_codes[%d]: must be an integer HTTP status code", i)
		}
		if code < minDisableOnStatusCode || code > maxDisableOnStatusCode {
			return nil, fmt.Errorf(
				"disable_on_status_codes[%d]: must be between %d and %d",
				i, minDisableOnStatusCode, maxDisableOnStatusCode,
			)
		}
		if _, dup := seen[code]; dup {
			continue
		}
		seen[code] = struct{}{}
		out = append(out, code)
	}
	slices.Sort(out)
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// NormalizeDisableOnStatusCodesFromInts normalizes an already-typed list.
// It applies the same dedup/sort rules and rejects out-of-range codes.
func NormalizeDisableOnStatusCodesFromInts(raw []int) ([]int, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	items := make([]string, len(raw))
	for i, code := range raw {
		items[i] = strconv.Itoa(code)
	}
	return NormalizeDisableOnStatusCodes(items)
}

// DisableOnStatusCodesMatches reports whether a status code is configured as
// a disable trigger for the platform.
func DisableOnStatusCodesMatches(codes []int, statusCode int) bool {
	return slices.Contains(codes, statusCode)
}

// NormalizeDisableOnStatusCodesCopy returns a normalized copy of codes with
// no shared backing array, so callers cannot mutate each other's slices.
// An empty result is returned as an empty (non-nil) slice for JSON encoding
// as [] instead of null.
func NormalizeDisableOnStatusCodesCopy(codes []int) []int {
	out := make([]int, 0, len(codes))
	seen := make(map[int]struct{}, len(codes))
	for _, code := range codes {
		if _, dup := seen[code]; dup {
			continue
		}
		seen[code] = struct{}{}
		out = append(out, code)
	}
	slices.Sort(out)
	return out
}

// ParseDisableOnStatusCodesJSON decodes a JSON array of integer status codes
// from a PATCH body. It rejects non-arrays and non-integer elements (e.g.
// "403" or 403.5) so malformed input never silently changes the rule.
func ParseDisableOnStatusCodesJSON(raw any) ([]int, error) {
	arr, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("disable_on_status_codes: must be an array of integer HTTP status codes")
	}
	items := make([]string, len(arr))
	for i, item := range arr {
		code, ok := item.(float64)
		if !ok || code != float64(int64(code)) {
			return nil, fmt.Errorf("disable_on_status_codes[%d]: must be an integer HTTP status code", i)
		}
		items[i] = strconv.FormatInt(int64(code), 10)
	}
	return NormalizeDisableOnStatusCodes(items)
}
