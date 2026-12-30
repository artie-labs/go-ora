package go_ora

import (
	"bytes"
	"testing"

	"github.com/artie-labs/go-ora/v2/configurations"
	"github.com/artie-labs/go-ora/v2/network"
)

func TestDecodePrefetchedLob(t *testing.T) {
	temporary := []byte{0, 0, 0, 0, 0, 0, 0, 1}
	decode := func(t *testing.T, size int, locator []byte) (interface{}, [][]byte) {
		t.Helper()
		// The LOB's locator length, its size, its chunk size, its first bytes and its locator.
		input := []byte{1, byte(len(locator)), 2, byte(size >> 8), byte(size), 1, 1, 2, '{', '}', byte(len(locator))}
		input = append(input, locator...)
		conn := &Connection{session: network.NewSessionWithInputBufferForDebug(input)}
		conn.connOption = &configurations.ConnectionConfig{}
		conn.connOption.Lob = configurations.INLINE
		col := &ParameterInfo{DataType: OCIBlobLocator, IsJson: true}
		var temporaryLobs [][]byte
		if err := col.decodeColumnValue(conn, &temporaryLobs, false); err != nil {
			t.Fatal(err)
		}
		return col.oPrimValue, temporaryLobs
	}

	{
		// Oracle sent all of it.
		value, temporaryLobs := decode(t, lobPrefetchSize, temporary)
		if data, ok := value.([]byte); !ok || string(data) != "{}" {
			t.Fatalf("got %#v", value)
		}
		if len(temporaryLobs) != 0 {
			t.Fatalf("got temporary LOBs %v", temporaryLobs)
		}
	}
	{
		// Oracle sent only the start, so the rest is read with the locator, which is freed afterwards if it's temporary.
		value, temporaryLobs := decode(t, lobPrefetchSize+1, temporary)
		if lob, ok := value.(Lob); !ok || !bytes.Equal(lob.sourceLocator, temporary) {
			t.Fatalf("got %#v", value)
		}
		if len(temporaryLobs) != 1 || !bytes.Equal(temporaryLobs[0], temporary) {
			t.Fatalf("got temporary LOBs %v", temporaryLobs)
		}
	}
	{
		// A permanent LOB isn't freed.
		value, temporaryLobs := decode(t, lobPrefetchSize+1, make([]byte, 8))
		if _, ok := value.(Lob); !ok {
			t.Fatalf("got %#v", value)
		}
		if len(temporaryLobs) != 0 {
			t.Fatalf("got temporary LOBs %v", temporaryLobs)
		}
	}
}
