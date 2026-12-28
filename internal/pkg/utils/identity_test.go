package utils

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetMachineID(t *testing.T) {
	t.Run("returns hostname:mac format", func(t *testing.T) {
		machineID := GetMachineID()

		// Should contain at least one colon (between hostname and MAC)
		assert.Contains(t, machineID, ":")

		// Should have format hostname:mac where mac is either "unknown" or contains colons
		parts := strings.SplitN(machineID, ":", 2)
		require.Len(t, parts, 2, "machineID should have at least one colon")

		hostname := parts[0]
		mac := parts[1]

		// Hostname should not be empty
		assert.NotEmpty(t, hostname, "hostname should not be empty")

		// MAC should be either "unknown" or a valid MAC address format (aa:bb:cc:dd:ee:ff)
		if mac != "unknown" {
			// MAC address format: aa:bb:cc:dd:ee:ff (contains 5 colons)
			colonCount := strings.Count(mac, ":")
			assert.Equal(t, 5, colonCount, "MAC address should contain 5 colons")
		}
	})
}

func TestGenerateConsumerID_WithClientID(t *testing.T) {
	t.Run("uses provided clientID directly", func(t *testing.T) {
		clientID := "my-custom-consumer-id"
		consumerID := GenerateConsumerID(clientID)

		assert.Equal(t, clientID, consumerID)
	})

	t.Run("preserves complex clientID", func(t *testing.T) {
		clientID := "app-server-01:consumer:partition-0"
		consumerID := GenerateConsumerID(clientID)

		assert.Equal(t, clientID, consumerID)
	})
}

func TestGenerateConsumerID_WithoutClientID(t *testing.T) {
	t.Run("generates hostname:mac:uuid format", func(t *testing.T) {
		consumerID := GenerateConsumerID("")

		// Should contain multiple colons (hostname + MAC + UUID)
		colonCount := strings.Count(consumerID, ":")
		// hostname:MAC(5 colons):UUID = at least 7 colons, or hostname:unknown:UUID = 2 colons
		assert.GreaterOrEqual(t, colonCount, 2, "consumerID should have at least 2 colons")

		// Should contain the machine ID as prefix
		machineID := GetMachineID()
		assert.True(t, strings.HasPrefix(consumerID, machineID+":"),
			"consumerID should start with machineID prefix")
	})

	t.Run("generates unique IDs on each call", func(t *testing.T) {
		id1 := GenerateConsumerID("")
		id2 := GenerateConsumerID("")
		id3 := GenerateConsumerID("")

		assert.NotEqual(t, id1, id2, "generated IDs should be unique")
		assert.NotEqual(t, id2, id3, "generated IDs should be unique")
		assert.NotEqual(t, id1, id3, "generated IDs should be unique")
	})

	t.Run("contains valid UUID at the end", func(t *testing.T) {
		consumerID := GenerateConsumerID("")

		// Extract the UUID part (last 36 characters for standard UUID format)
		// UUID format: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx (36 chars)
		if len(consumerID) >= 36 {
			uuidPart := consumerID[len(consumerID)-36:]
			// UUID should contain 4 hyphens
			hyphenCount := strings.Count(uuidPart, "-")
			assert.Equal(t, 4, hyphenCount, "UUID should contain 4 hyphens")
		}
	})
}
