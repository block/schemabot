package apitypes

import (
	"fmt"
	"time"
)

// Progress display-metadata keys under which an engine reports how long a
// stopped schema change can wait and still resume from where it stopped.
const (
	ResumeWindowMetadataKey = "resume_window"
	ResumeByMetadataKey     = "resume_by"
)

// ResumeWindowState says whether a stopped schema change can still resume from
// where it stopped.
type ResumeWindowState string

const (
	// ResumeWindowOpen means it can resume until ResumeBy.
	ResumeWindowOpen ResumeWindowState = "open"
	// ResumeWindowOpenAtMost means it can resume now, and ResumeBy is the
	// latest it can: the target can close the window sooner.
	ResumeWindowOpenAtMost ResumeWindowState = "open_at_most"
	// ResumeWindowClosed means starting it again begins the work over.
	ResumeWindowClosed ResumeWindowState = "closed"
)

// ResumeWindow is how long a stopped schema change can wait and still resume
// from where it stopped, as its engine read it when the stop took effect.
// ResumeBy is zero when State is closed.
type ResumeWindow struct {
	State    ResumeWindowState
	ResumeBy time.Time
}

// Metadata returns the window as progress display metadata.
func (w ResumeWindow) Metadata() map[string]string {
	md := map[string]string{ResumeWindowMetadataKey: string(w.State)}
	if !w.ResumeBy.IsZero() {
		md[ResumeByMetadataKey] = w.ResumeBy.UTC().Format(time.RFC3339)
	}
	return md
}

// ParseResumeWindow decodes the resume window carried in progress display
// metadata. It returns the zero value with a nil error when the engine
// reported none, and an error when the reported window is malformed, so a
// renderer can log it and show nothing rather than a wrong deadline.
func ParseResumeWindow(metadata map[string]string) (ResumeWindow, error) {
	raw := metadata[ResumeWindowMetadataKey]
	if raw == "" {
		return ResumeWindow{}, nil
	}
	w := ResumeWindow{State: ResumeWindowState(raw)}
	switch w.State {
	case ResumeWindowClosed:
		return w, nil
	case ResumeWindowOpen, ResumeWindowOpenAtMost:
	default:
		return ResumeWindow{}, fmt.Errorf("progress metadata %s %q is not a known state", ResumeWindowMetadataKey, raw)
	}
	resumeBy, err := time.Parse(time.RFC3339, metadata[ResumeByMetadataKey])
	if err != nil {
		return ResumeWindow{}, fmt.Errorf("progress metadata %s %q is not an RFC 3339 time: %w", ResumeByMetadataKey, metadata[ResumeByMetadataKey], err)
	}
	w.ResumeBy = resumeBy
	return w, nil
}
