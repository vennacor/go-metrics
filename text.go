package metrics

import (
	"strings"
	"unicode/utf8"
)

const longestValue = 200

func clean(value string) string {
	if len(value) <= longestValue && utf8.ValidString(value) {
		return value
	}
	var text strings.Builder
	for count := 0; count < longestValue && value != ""; count++ {
		char, size := utf8.DecodeRuneInString(value)
		if char == utf8.RuneError && size == 1 {
			for size < len(value) && !utf8.FullRuneInString(value[:size+1]) {
				size++
			}
			char = '?'
		}
		text.WriteRune(char)
		value = value[size:]
	}
	return text.String()
}
