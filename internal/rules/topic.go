package rules

import (
	"fmt"
	"strings"
)

func validTopicFilter(filter string) error {
	if filter == "" {
		return fmt.Errorf("topic is empty")
	}
	parts := strings.Split(filter, "/")
	for i, part := range parts {
		if part == "#" {
			if i != len(parts)-1 {
				return fmt.Errorf("topic # must be the last level")
			}
			continue
		}
		if strings.Contains(part, "#") {
			return fmt.Errorf("topic # must be its own level")
		}
		if part == "+" {
			continue
		}
		if strings.Contains(part, "+") {
			return fmt.Errorf("topic + must be its own level")
		}
	}
	return nil
}

func validTopicName(topic string) error {
	if topic == "" {
		return fmt.Errorf("topic is empty")
	}
	if strings.ContainsAny(topic, "+#") {
		return fmt.Errorf("inject topic must not contain a wildcard")
	}
	return nil
}

// matchTopic applies an MQTT filter. # matches the rest of the topic, including
// an empty remainder. + matches exactly one level.
func matchTopic(filter, topic string) bool {
	f := strings.Split(filter, "/")
	t := strings.Split(topic, "/")
	fi, ti := 0, 0
	for fi < len(f) {
		if f[fi] == "#" {
			return fi == len(f)-1
		}
		if ti >= len(t) {
			return false
		}
		if f[fi] != "+" && f[fi] != t[ti] {
			return false
		}
		fi++
		ti++
	}
	return ti == len(t)
}
