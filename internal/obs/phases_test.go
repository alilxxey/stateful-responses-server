package obs

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestCountItemWrittenIncrementsByType(t *testing.T) {
	before := testutil.ToFloat64(ItemsWrittenTotal.WithLabelValues("message"))

	CountItemWritten("message")

	after := testutil.ToFloat64(ItemsWrittenTotal.WithLabelValues("message"))
	if after != before+1 {
		t.Fatalf("ItemsWrittenTotal{type=message} = %v, want %v", after, before+1)
	}
}

func TestCountItemWrittenKeepsTypesSeparate(t *testing.T) {
	before := testutil.ToFloat64(ItemsWrittenTotal.WithLabelValues("function_call"))

	CountItemWritten("reasoning")

	after := testutil.ToFloat64(ItemsWrittenTotal.WithLabelValues("function_call"))
	if after != before {
		t.Fatalf("ItemsWrittenTotal{type=function_call} = %v, want unchanged at %v after counting a different type", after, before)
	}
}
