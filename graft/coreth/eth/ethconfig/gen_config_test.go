package ethconfig

import (
	"reflect"
	"testing"
)

func TestConfigTOMLParallelTxnStateTypeRoundTrip(t *testing.T) {
	cfg := Config{
		ParallelExecutionWorkers: 3,
		ParallelExecutionType:    "sequential-validate",
		ParallelTxnStateType:     "base",
	}

	encoded, err := cfg.MarshalTOML()
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}

	encodedValue := reflect.ValueOf(encoded).Elem()
	if got := encodedValue.FieldByName("ParallelTxnStateType").String(); got != cfg.ParallelTxnStateType {
		t.Fatalf("marshal missing txn state type: got %q want %q", got, cfg.ParallelTxnStateType)
	}

	var decoded Config
	err = decoded.UnmarshalTOML(func(v interface{}) error {
		dst := reflect.ValueOf(v).Elem()

		workers := cfg.ParallelExecutionWorkers
		executionType := cfg.ParallelExecutionType
		txnStateType := cfg.ParallelTxnStateType

		dst.FieldByName("ParallelExecutionWorkers").Set(reflect.ValueOf(&workers))
		dst.FieldByName("ParallelExecutionType").Set(reflect.ValueOf(&executionType))
		dst.FieldByName("ParallelTxnStateType").Set(reflect.ValueOf(&txnStateType))
		return nil
	})
	if err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}

	if decoded.ParallelExecutionWorkers != cfg.ParallelExecutionWorkers {
		t.Fatalf("workers mismatch: got %d want %d", decoded.ParallelExecutionWorkers, cfg.ParallelExecutionWorkers)
	}
	if decoded.ParallelExecutionType != cfg.ParallelExecutionType {
		t.Fatalf("execution type mismatch: got %q want %q", decoded.ParallelExecutionType, cfg.ParallelExecutionType)
	}
	if decoded.ParallelTxnStateType != cfg.ParallelTxnStateType {
		t.Fatalf("txn state type mismatch: got %q want %q", decoded.ParallelTxnStateType, cfg.ParallelTxnStateType)
	}
}
