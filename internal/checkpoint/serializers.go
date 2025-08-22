package checkpoint

import (
	"bytes"
	"compress/gzip"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"io"

	"github.com/riandyhasan/gwarp/internal/constants"
)

type BinarySerializer struct {
	useCompression bool
}

func NewBinarySerializer(useCompression bool) *BinarySerializer {
	return &BinarySerializer{
		useCompression: useCompression,
	}
}

func (s *BinarySerializer) Serialize(checkpoint *Checkpoint) ([]byte, error) {
	if checkpoint == nil {
		return nil, fmt.Errorf(ErrorCheckpointRequired)
	}

	var buf bytes.Buffer
	var writer io.Writer = &buf

	if s.useCompression {
		gzipWriter := gzip.NewWriter(&buf)
		writer = gzipWriter
		defer gzipWriter.Close()
	}

	encoder := gob.NewEncoder(writer)
	if err := encoder.Encode(checkpoint); err != nil {
		return nil, fmt.Errorf("failed to encode checkpoint: %w", err)
	}

	if s.useCompression {
		if gzipWriter, ok := writer.(*gzip.Writer); ok {
			if err := gzipWriter.Close(); err != nil {
				return nil, fmt.Errorf("failed to close gzip writer: %w", err)
			}
		}
	}

	return buf.Bytes(), nil
}

func (s *BinarySerializer) Deserialize(data []byte) (*Checkpoint, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty data provided")
	}

	var reader io.Reader = bytes.NewReader(data)

	if s.useCompression {
		gzipReader, err := gzip.NewReader(reader)
		if err != nil {
			return nil, fmt.Errorf("failed to create gzip reader: %w", err)
		}
		defer gzipReader.Close()
		reader = gzipReader
	}

	decoder := gob.NewDecoder(reader)
	var checkpoint Checkpoint
	if err := decoder.Decode(&checkpoint); err != nil {
		return nil, fmt.Errorf("failed to decode checkpoint: %w", err)
	}

	return &checkpoint, nil
}

func (s *BinarySerializer) GetFormat() SerializationFormat {
	if s.useCompression {
		return SerializationFormat("binary_compressed")
	}
	return SerializationFormatBinary
}

type GobSerializer struct{}

func NewGobSerializer() *GobSerializer {
	return &GobSerializer{}
}

func (s *GobSerializer) Serialize(checkpoint *Checkpoint) ([]byte, error) {
	if checkpoint == nil {
		return nil, fmt.Errorf(ErrorCheckpointRequired)
	}

	var buf bytes.Buffer
	encoder := gob.NewEncoder(&buf)

	if err := encoder.Encode(checkpoint); err != nil {
		return nil, fmt.Errorf("failed to encode checkpoint with gob: %w", err)
	}

	return buf.Bytes(), nil
}

func (s *GobSerializer) Deserialize(data []byte) (*Checkpoint, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty data provided")
	}

	reader := bytes.NewReader(data)
	decoder := gob.NewDecoder(reader)

	var checkpoint Checkpoint
	if err := decoder.Decode(&checkpoint); err != nil {
		return nil, fmt.Errorf("failed to decode checkpoint with gob: %w", err)
	}

	return &checkpoint, nil
}

func (s *GobSerializer) GetFormat() SerializationFormat {
	return SerializationFormatGob
}

type CompactJSONSerializer struct{}

func NewCompactJSONSerializer() *CompactJSONSerializer {
	return &CompactJSONSerializer{}
}

func (s *CompactJSONSerializer) Serialize(checkpoint *Checkpoint) ([]byte, error) {
	if checkpoint == nil {
		return nil, fmt.Errorf(ErrorCheckpointRequired)
	}

	return json.Marshal(checkpoint)
}

func (s *CompactJSONSerializer) Deserialize(data []byte) (*Checkpoint, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty data provided")
	}

	var checkpoint Checkpoint
	if err := json.Unmarshal(data, &checkpoint); err != nil {
		return nil, fmt.Errorf("failed to unmarshal checkpoint: %w", err)
	}

	return &checkpoint, nil
}

func (s *CompactJSONSerializer) GetFormat() SerializationFormat {
	return SerializationFormatJSON
}

type SerializerFactory struct{}

func NewSerializerFactory() *SerializerFactory {
	return &SerializerFactory{}
}

func (f *SerializerFactory) CreateSerializer(format SerializationFormat, options map[string]interface{}) (Serializer, error) {
	switch format {
	case SerializationFormatJSON:
		if compact, ok := options[constants.SerializationKeyCompact].(bool); ok && compact {
			return NewCompactJSONSerializer(), nil
		}
		return &JSONCheckpointSerializer{}, nil

	case SerializationFormatBinary:
		useCompression := false
		if compression, ok := options[constants.SerializationKeyCompression].(bool); ok {
			useCompression = compression
		}
		return NewBinarySerializer(useCompression), nil

	case SerializationFormatGob:
		return NewGobSerializer(), nil

	default:
		return nil, fmt.Errorf("unsupported serialization format: %s", format)
	}
}

func (f *SerializerFactory) GetSupportedFormats() []SerializationFormat {
	return []SerializationFormat{
		SerializationFormatJSON,
		SerializationFormatBinary,
		SerializationFormatGob,
	}
}

func (f *SerializerFactory) GetDefaultSerializer() Serializer {
	return &JSONCheckpointSerializer{}
}

func (f *SerializerFactory) CreateSerializerWithDefaults(format SerializationFormat) (Serializer, error) {
	return f.CreateSerializer(format, map[string]interface{}{})
}
