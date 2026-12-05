package model

// ProgressSnapshot is a presentation projection stored in meta, not task authority.
type ProgressSnapshot struct {
	UpdatedAt int64  `json:"updated_at"`
	Title     string `json:"title"`
	Summary   string `json:"summary"`
	State     string `json:"state"`
	Silent    bool   `json:"silent"`
}
