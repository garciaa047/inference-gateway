package main

import (
	"fmt"
	"math"

	ort "github.com/yalue/onnxruntime_go"
)

// model is an ONNX sentence-embedding model with BERT inputs and a
// last_hidden_state output, such as all-MiniLM-L6-v2.
type model struct {
	session *ort.DynamicAdvancedSession
}

// loadModel starts ONNX Runtime from the shared library at libPath and opens
// the model. threads is the number of threads per run; 0 lets ONNX Runtime
// choose.
func loadModel(libPath, modelPath string, threads int) (*model, error) {
	ort.SetSharedLibraryPath(libPath)
	if err := ort.InitializeEnvironment(); err != nil {
		return nil, fmt.Errorf("starting ONNX Runtime from %s: %w", libPath, err)
	}
	opts, err := ort.NewSessionOptions()
	if err != nil {
		ort.DestroyEnvironment()
		return nil, err
	}
	defer opts.Destroy()
	if threads > 0 {
		if err := opts.SetIntraOpNumThreads(threads); err != nil {
			ort.DestroyEnvironment()
			return nil, err
		}
	}
	s, err := ort.NewDynamicAdvancedSession(modelPath,
		[]string{"input_ids", "attention_mask", "token_type_ids"},
		[]string{"last_hidden_state"}, opts)
	if err != nil {
		ort.DestroyEnvironment()
		return nil, fmt.Errorf("loading %s: %w", modelPath, err)
	}
	return &model{session: s}, nil
}

func (m *model) close() {
	m.session.Destroy()
	ort.DestroyEnvironment()
}

// embed runs the token ID sequences as one batch, padded to the longest, and
// returns one mean-pooled, unit-length vector per sequence.
func (m *model) embed(batch [][]int64) ([][]float32, error) {
	n, l := len(batch), 0
	for _, b := range batch {
		l = max(l, len(b))
	}
	ids, mask, types := make([]int64, n*l), make([]int64, n*l), make([]int64, n*l)
	for i, b := range batch {
		copy(ids[i*l:], b)
		for j := range b {
			mask[i*l+j] = 1
		}
	}
	var in []ort.Value
	for _, d := range [][]int64{ids, mask, types} {
		t, err := ort.NewTensor(ort.NewShape(int64(n), int64(l)), d)
		if err != nil {
			return nil, err
		}
		defer t.Destroy()
		in = append(in, t)
	}
	out := []ort.Value{nil}
	if err := m.session.Run(in, out); err != nil {
		return nil, err
	}
	defer out[0].Destroy()
	hidden, ok := out[0].(*ort.Tensor[float32])
	if !ok {
		return nil, fmt.Errorf("unexpected output type %T", out[0])
	}
	h := hidden.GetData()
	dim := len(h) / (n * l)

	res := make([][]float32, n)
	for i, b := range batch {
		// Sum over the real tokens only. Dividing by the count is skipped
		// because the vector is normalized next.
		v := make([]float32, dim)
		for j := range b {
			row := h[(i*l+j)*dim : (i*l+j+1)*dim]
			for k := range v {
				v[k] += row[k]
			}
		}
		var sum float64
		for _, x := range v {
			sum += float64(x) * float64(x)
		}
		if norm := float32(math.Sqrt(sum)); norm > 0 {
			for k := range v {
				v[k] /= norm
			}
		}
		res[i] = v
	}
	return res, nil
}
