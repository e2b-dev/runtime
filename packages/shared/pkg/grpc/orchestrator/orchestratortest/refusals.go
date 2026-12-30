// Package orchestratortest holds answers of a node that the tests of both sides
// of its API compare with. They are compiled in: a file read from another module
// is no input of Go's test cache, which would replay a pass after it changed.
package orchestratortest

import (
	_ "embed"
	"encoding/json"
	"fmt"

	_ "google.golang.org/genproto/googleapis/rpc/errdetails" // the type of the details in the recorded answers
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

//go:embed start_grow_refusals.json
var startGrowRefusals []byte

// StartGrowRefusals are the answers of a node to a start whose disk it cannot
// grow while another node may.
func StartGrowRefusals() (map[string]*spb.Status, error) {
	var recorded map[string]json.RawMessage
	if err := json.Unmarshal(startGrowRefusals, &recorded); err != nil {
		return nil, err
	}
	refusals := make(map[string]*spb.Status, len(recorded))
	for name, raw := range recorded {
		refusals[name] = &spb.Status{}
		if err := protojson.Unmarshal(raw, refusals[name]); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
	}

	return refusals, nil
}
