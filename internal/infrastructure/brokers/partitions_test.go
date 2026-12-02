package brokers

import "testing"

func TestPartitionRouting(t *testing.T) {
	for _, test := range []struct {
		count    int
		deviceID int64
		want     string
	}{
		{1, 42, "iot.readings"},
		{2, 41, "iot.readings.p2.0"},
		{2, 42, "iot.readings.p2.1"},
		{2, 43, "iot.readings.p2.0"},
		{4, 42, "iot.readings.p4.1"},
	} {
		partitions, err := NewPartitions(test.count)
		if err != nil {
			t.Fatal(err)
		}
		if got := partitions.queueFor(test.deviceID); got != test.want {
			t.Errorf("%d partitions, device %d: queue %q, want %q", test.count, test.deviceID, got, test.want)
		}
	}
}
