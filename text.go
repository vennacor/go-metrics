package metrics

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

const longestValue = 200

func clean(value string) string {
	return replaceInvalid(value, longestValue)
}

func replaceInvalid(value string, longest int) string {
	if len(value) <= longest && utf8.ValidString(value) {
		return value
	}
	var text strings.Builder
	for count := 0; count < longest && value != ""; count++ {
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

func number(value float64) string {
	if value == 0 {
		return "0"
	}
	mantissa, power, _ := strings.Cut(strconv.FormatFloat(value, 'e', -1, 64), "e")
	exponent, _ := strconv.Atoi(power)
	if exponent >= -4 && exponent <= 16 {
		return strconv.FormatFloat(value, 'f', -1, 64)
	}
	if !strings.Contains(mantissa, ".") {
		mantissa += ".0"
	}
	return fmt.Sprintf("%se%+d", mantissa, exponent)
}

func jsonString(text string) string {
	var out strings.Builder
	out.WriteByte('"')
	for _, char := range text {
		switch char {
		case '"', '\\', '/':
			out.WriteByte('\\')
			out.WriteRune(char)
		case '\b':
			out.WriteString(`\b`)
		case '\t':
			out.WriteString(`\t`)
		case '\n':
			out.WriteString(`\n`)
		case '\f':
			out.WriteString(`\f`)
		case '\r':
			out.WriteString(`\r`)
		default:
			if char >= ' ' && char < utf8.RuneSelf {
				out.WriteRune(char)
				continue
			}
			for _, unit := range utf16.AppendRune(nil, char) {
				fmt.Fprintf(&out, `\u%04x`, unit)
			}
		}
	}
	out.WriteByte('"')
	return out.String()
}

func jsonStrings(texts []string) string {
	parts := make([]string, len(texts))
	for i, text := range texts {
		parts[i] = jsonString(text)
	}
	return "[" + strings.Join(parts, ",") + "]"
}
